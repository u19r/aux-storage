//! Retention changes through complete provider operations and a controlled
//! clock.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use queue_provider::{Queue, QueueArn, ReceiptHandle, SendMessageRequest, queue_message_for_send};
use storage_types::{DurationSeconds, MessagingIdentity};

use super::test_support::TestStore;

async fn create(
    store: &TestStore,
    label: &str,
    retention: u32,
    mut attributes: HashMap<String, String>,
) -> String {
    let name = format!("{label}_{}", uuid::Uuid::new_v4().simple());
    attributes.insert("MessageRetentionPeriod".to_owned(), retention.to_string());
    store
        .queue_operations
        .create_queue(Queue {
            queue_url: format!("http://localhost/000000000000/{name}"),
            queue_name: name,
            attributes,
            created_at: store.now(),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url
}

async fn send(store: &TestStore, url: &str, body: &str, delay: u32) {
    store
        .queue_operations
        .send_message(queue_message_for_send(
            SendMessageRequest {
                queue_url: url.to_owned(),
                message_body: body.to_owned(),
                delay_seconds: Some(i64::from(delay)),
                ..Default::default()
            },
            store.now(),
        ))
        .await
        .unwrap();
}

async fn set_retention(store: &TestStore, url: &str, seconds: u32) {
    store
        .queue_operations
        .set_queue_attributes(
            url,
            HashMap::from([("MessageRetentionPeriod".to_owned(), seconds.to_string())]),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn given_resident_messages_when_retention_shortens_then_visible_delayed_and_inflight_expire_without_resurrection()
 {
    let store = TestStore::new().await;
    let url = create(&store, "retention_resident", 600, HashMap::new()).await;
    send(&store, &url, "inflight", 0).await;
    let claimed = store
        .queue_operations
        .receive_messages(&url, 1, Some(300.into()), None)
        .await
        .unwrap();
    let receipt = ReceiptHandle::from(claimed.messages[0].receipt_handle.as_str());
    send(&store, &url, "visible", 0).await;
    send(&store, &url, "delayed", 300).await;
    store.advance_time(Duration::from_millis(59_999));
    set_retention(&store, &url, 60).await;
    let (_, counts) = store
        .queue_operations
        .get_queue_with_message_counts(&url)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (counts.visible, counts.not_visible, counts.delayed),
        (1, 1, 1)
    );
    store.advance_time(Duration::from_millis(1));
    // Increasing at the exact old deadline preserves all expirations already
    // reached.
    set_retention(&store, &url, 600).await;
    let (_, counts) = store
        .queue_operations
        .get_queue_with_message_counts(&url)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (counts.visible, counts.not_visible, counts.delayed),
        (0, 0, 0)
    );
    assert!(
        store
            .queue_operations
            .change_message_visibility(&url, receipt, 30.into())
            .await
            .is_err()
    );
    assert!(
        store
            .queue_operations
            .receive_messages(&url, 10, Some(0.into()), None)
            .await
            .unwrap()
            .messages
            .is_empty()
    );
    send(&store, &url, "new-resident", 0).await;
    let received = store
        .queue_operations
        .receive_messages(&url, 10, Some(0.into()), None)
        .await
        .unwrap();
    assert_eq!(
        received
            .messages
            .iter()
            .map(|message| message.body.as_str())
            .collect::<Vec<_>>(),
        ["new-resident"]
    );
    store.finish().await;
}

#[tokio::test]
async fn given_destination_policy_changes_before_transfer_when_old_message_arrives_then_past_changes_do_not_expire_it()
 {
    let store = TestStore::new().await;
    let target = create(&store, "retention_target", 600, HashMap::new()).await;
    let target_arn = QueueArn::of(
        &MessagingIdentity::default(),
        target.rsplit('/').next().unwrap(),
    )
    .to_string();
    let source = create(
        &store,
        "retention_source",
        600,
        HashMap::from([(
            "RedrivePolicy".to_owned(),
            format!("{{\"deadLetterTargetArn\":\"{target_arn}\",\"maxReceiveCount\":1}}"),
        )]),
    )
    .await;
    send(&store, &source, "later-arrival", 0).await;
    send(&store, &target, "old-resident", 0).await;
    assert_eq!(
        store
            .queue_operations
            .receive_messages(&source, 1, Some(0.into()), None)
            .await
            .unwrap()
            .messages
            .len(),
        1
    );
    store.advance_time(Duration::from_secs(61));
    set_retention(&store, &target, 60).await;
    set_retention(&store, &target, 600).await;
    assert!(
        store
            .queue_operations
            .receive_messages(&source, 1, Some(0.into()), None)
            .await
            .unwrap()
            .messages
            .is_empty()
    );
    store.advance_time(Duration::from_secs(1));
    set_retention(&store, &target, 700).await;
    let moved = store
        .queue_operations
        .receive_messages(&target, 10, Some(0.into()), None)
        .await
        .unwrap();
    assert_eq!(
        moved
            .messages
            .iter()
            .map(|message| message.body.as_str())
            .collect::<Vec<_>>(),
        ["later-arrival"]
    );
    // A subsequent shortening is part of the new residence and does expire it.
    set_retention(&store, &target, 60).await;
    assert!(
        store
            .queue_operations
            .receive_messages(&target, 10, Some(0.into()), None)
            .await
            .unwrap()
            .messages
            .is_empty()
    );
    store.finish().await;
}

#[tokio::test]
async fn given_expired_queue_head_when_policy_changes_then_bounded_claims_reach_the_live_tail() {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let url = create(&store, "retention_deep", 600, HashMap::new()).await;
    for index in 0..2048 {
        send(&store, &url, &format!("expired-{index}"), 0).await;
    }
    store.advance_time(Duration::from_secs(61));
    census.reset();
    let change_started = Instant::now();
    set_retention(&store, &url, 60).await;
    set_retention(&store, &url, 600).await;
    let change_elapsed = change_started.elapsed();
    let change_calls = census.snapshot();
    assert!(
        change_calls.rows_read < 64,
        "policy changes scanned messages: {change_calls}"
    );
    assert!(
        change_calls.rows_written < 64,
        "policy changes rewrote messages: {change_calls}"
    );
    send(&store, &url, "live-tail", 0).await;
    let started = Instant::now();
    let mut claims = 0;
    loop {
        claims += 1;
        let received = store
            .queue_operations
            .receive_messages(&url, 10, Some(DurationSeconds::from(30)), None)
            .await
            .unwrap();
        if !received.messages.is_empty() {
            assert_eq!(received.messages.len(), 1);
            assert_eq!(received.messages[0].body, "live-tail");
            break;
        }
        assert!(claims <= 220, "expired heads starved a live message");
    }
    eprintln!(
        "retention-deep provider={} expired=2048 policy_changes_us={} claims={} claim_total_us={} \
         policy_native={}",
        TestStore::selected_backend(),
        change_elapsed.as_micros(),
        claims,
        started.elapsed().as_micros(),
        change_calls
    );
    store.finish().await;
}

#[tokio::test]
async fn given_large_expired_message_when_claimed_then_body_is_not_read_and_ordinary_claim_cost_is_preserved()
 {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let url = create(&store, "retention_body", 600, HashMap::new()).await;
    let body = storage_types::storage_serde::incompressible_body(256 * 1024, 83);
    send(&store, &url, &body, 0).await;
    census.reset();
    let started = Instant::now();
    let ordinary = store
        .queue_operations
        .receive_messages(&url, 1, Some(0.into()), None)
        .await
        .unwrap();
    let ordinary_elapsed = started.elapsed();
    assert!(ordinary.messages[0].body == body, "ordinary body changed");
    let ordinary_calls = census.snapshot();
    let ordinary_body_bytes = census.queue_body_bytes();
    let ordinary_returned = census.returned_data();
    let ordinary_chunks = census.chunk_key_reads();
    store.advance_time(Duration::from_secs(61));
    set_retention(&store, &url, 60).await;
    set_retention(&store, &url, 600).await;
    census.reset();
    let started = Instant::now();
    let expired = store
        .queue_operations
        .receive_messages(&url, 1, Some(0.into()), None)
        .await
        .unwrap();
    let expired_elapsed = started.elapsed();
    assert!(expired.messages.is_empty());
    let expired_calls = census.snapshot();
    let expired_body_bytes = census.queue_body_bytes();
    let expired_returned = census.returned_data();
    assert_eq!(expired_body_bytes, 0);
    assert_eq!(census.chunk_key_reads(), 0);
    assert!(expired_returned.1 < 64 * 1024);
    if matches!(
        TestStore::selected_backend().as_str(),
        "sqlite" | "turso" | "postgres"
    ) {
        assert!(ordinary_body_bytes > 128 * 1024);
    }
    eprintln!(
        "retention-body provider={} ordinary_us={} expired_us={} ordinary_body_bytes={} \
         expired_body_bytes={} ordinary_returned={:?} expired_returned={:?} ordinary_chunks={} \
         ordinary_native={} expired_native={}",
        TestStore::selected_backend(),
        ordinary_elapsed.as_micros(),
        expired_elapsed.as_micros(),
        ordinary_body_bytes,
        expired_body_bytes,
        ordinary_returned,
        expired_returned,
        ordinary_chunks,
        ordinary_calls,
        expired_calls
    );
    store.finish().await;
}

async fn finish_count_scan(
    store: &TestStore,
    mut cursor: Option<queue_provider::QueueCountCheckpoint>,
    page: std::num::NonZeroU32,
    bound: std::num::NonZeroU32,
) {
    loop {
        cursor = (store.queue_count_refresh)(cursor, page, bound)
            .await
            .unwrap();
        if cursor.is_none() {
            return;
        }
    }
}

#[tokio::test]
async fn given_saturated_queue_counts_when_cleanup_resumes_then_all_three_regions_converge() {
    use std::num::NonZeroU32;
    let store = TestStore::new_durable().await;
    let url = create(&store, "count_refresh", 600, HashMap::new()).await;
    for _ in 0..4 {
        send(&store, &url, "leased", 0).await;
    }
    assert_eq!(
        store
            .queue_operations
            .receive_messages(&url, 4, Some(120.into()), None)
            .await
            .unwrap()
            .messages
            .len(),
        4
    );
    for _ in 0..5 {
        send(&store, &url, "visible", 0).await;
    }
    for _ in 0..6 {
        send(&store, &url, "delayed", 180).await;
    }
    let cap = NonZeroU32::new(3).unwrap();
    let page = NonZeroU32::new(2).unwrap();
    let initial = (store.bounded_queue_counts)(url.clone(), cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (initial.visible, initial.not_visible + initial.delayed),
        (3, 3)
    );
    let first = (store.queue_count_refresh)(None, page, cap)
        .await
        .unwrap()
        .expect("unfinished observation");
    let saved = storage_types::storage_serde::to_bytes(&first).unwrap();
    let legacy = storage_types::storage_serde::to_bytes(&first.cursor).unwrap();
    let store = store.reopen().await;
    finish_count_scan(
        &store,
        Some(storage_types::storage_serde::from_bytes(&legacy).unwrap()),
        page,
        cap,
    )
    .await;
    let skipped = (store.bounded_queue_counts)(url.clone(), cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        skipped.visible, 3,
        "an old checkpoint cannot publish a partial observation"
    );
    finish_count_scan(
        &store,
        Some(storage_types::storage_serde::from_bytes(&saved).unwrap()),
        page,
        cap,
    )
    .await;
    let counts = (store.bounded_queue_counts)(url.clone(), cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (counts.visible, counts.not_visible, counts.delayed),
        (5, 4, 6)
    );
    store.advance_time(Duration::from_millis(1));
    let interrupted = (store.queue_count_refresh)(None, page, cap).await.unwrap();
    set_retention(&store, &url, 601).await;
    finish_count_scan(&store, interrupted, page, cap).await;
    let after_change = (store.bounded_queue_counts)(url.clone(), cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after_change.visible, 3,
        "a retention change invalidates a partially completed count"
    );
    finish_count_scan(&store, None, page, cap).await;
    assert_eq!(
        (store.bounded_queue_counts)(url.clone(), cap)
            .await
            .unwrap()
            .unwrap()
            .visible,
        5
    );
    store.queue_operations.purge_queue(&url).await.unwrap();
    let empty = (store.bounded_queue_counts)(url, cap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((empty.visible, empty.not_visible, empty.delayed), (0, 0, 0));
    store.finish().await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn given_busy_queue_catalog_and_message_when_cleanup_runs_then_other_queues_progress()
-> anyhow::Result<()> {
    if TestStore::selected_backend() != "postgres" {
        return Ok(());
    }
    use std::num::NonZeroU32;
    let store = TestStore::new_postgres().await;
    let result = async {
        let mut names = Vec::new();
        for label in ["locked_catalog", "locked_state", "free_queue"] {
            let url = create(&store, label, 60, HashMap::new()).await;
            send(&store, &url, "expire", 0).await;
            names.push(url.rsplit('/').next().unwrap().to_owned());
        }
        store.advance_time(Duration::from_secs(61));
        let (mut client, connection) =
            tokio_postgres::connect(&store.postgres_dsn(), tokio_postgres::NoTls).await?;
        let driver = tokio::spawn(connection);
        let tx = client.transaction().await?;
        tx.query_one(
            "SELECT queue_name FROM sys_queue_catalog WHERE queue_name=$1 FOR SHARE",
            &[&names[0]],
        )
        .await?;
        tx.query_one(
            "SELECT message_id FROM sys_queue_messages WHERE incarnation=(SELECT incarnation FROM \
             sys_queue_catalog WHERE queue_name=$1) FOR UPDATE",
            &[&names[1]],
        )
        .await?;
        let page = NonZeroU32::new(100).unwrap();
        let threshold = NonZeroU32::new(10).unwrap();
        let sweep = (store.queue_count_refresh)(None, page, threshold);
        anyhow::ensure!(
            tokio::time::timeout(Duration::from_secs(5), sweep)
                .await??
                .is_none()
        );
        let count_sql = "SELECT COUNT(*) FROM sys_queue_messages WHERE incarnation=(SELECT \
                         incarnation FROM sys_queue_catalog WHERE queue_name=$1)";
        for (name, expected) in names.iter().zip([1_i64, 1, 0]) {
            anyhow::ensure!(tx.query_one(count_sql, &[name]).await?.get::<_, i64>(0) == expected);
        }
        tx.commit().await?;
        anyhow::ensure!(
            (store.queue_count_refresh)(None, page, threshold)
                .await?
                .is_none()
        );
        anyhow::ensure!(
            client
                .query_one("SELECT COUNT(*) FROM sys_queue_messages", &[])
                .await?
                .get::<_, i64>(0)
                == 0
        );
        drop(client);
        driver.await??;
        Ok(())
    }
    .await;
    store.finish().await;
    result
}
