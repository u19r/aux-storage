//! Fair standard queues through the public provider operations.

use std::{
    collections::HashSet,
    time::{Duration, Instant},
};

use queue_provider::{
    MessageResponse, Queue, ReceiptHandle, SendMessageRequest, queue_message_for_send,
};
use storage_types::DurationSeconds;

use super::test_support::TestStore;

async fn create(store: &TestStore, label: &str) -> String {
    let name = format!("fair_{label}_{}", uuid::Uuid::new_v4().simple());
    store
        .queue_operations
        .create_queue(Queue {
            queue_url: format!("http://localhost/123456789012/{name}"),
            queue_name: name,
            created_at: store.now(),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url
}

async fn send(store: &TestStore, url: &str, group: Option<&str>, count: usize, delay: u32) {
    for offset in (0..count).step_by(10) {
        let messages = (offset..(offset + 10).min(count))
            .map(|index| {
                queue_message_for_send(
                    SendMessageRequest {
                        queue_url: url.to_owned(),
                        message_body: format!("{}:{index}", group.unwrap_or("single")),
                        message_group_id: group.map(|group| group.to_owned().try_into().unwrap()),
                        delay_seconds: Some(i64::from(delay)),
                        ..Default::default()
                    },
                    store.now(),
                )
            })
            .collect();
        assert!(
            store
                .queue_operations
                .send_messages(messages)
                .await
                .unwrap()
                .into_iter()
                .all(|result| result.is_ok())
        );
    }
}

async fn receive(
    store: &TestStore,
    url: &str,
    limit: u32,
    visibility: u32,
) -> Vec<MessageResponse> {
    store
        .queue_operations
        .receive_messages(url, limit, Some(DurationSeconds::from(visibility)), None)
        .await
        .unwrap()
        .messages
}

fn group(message: &MessageResponse) -> Option<&str> {
    message
        .attributes
        .as_ref()
        .and_then(|attributes| attributes.get("MessageGroupId"))
        .map(String::as_str)
}

#[tokio::test]
async fn given_noisy_backlog_beyond_candidate_window_when_quiet_work_arrives_then_it_is_delivered_and_noisy_work_keeps_progressing()
 {
    let store = TestStore::new().await;
    let url = create(&store, "deep").await;
    send(&store, &url, Some("noisy"), 1_100, 0).await;
    for _ in 0..3 {
        assert_eq!(receive(&store, &url, 10, 600).await.len(), 10);
    }
    store.advance_time(Duration::from_millis(1));
    // The delayed tenant sorts between the noisy and quiet tenants and
    // fills an entire auxiliary page before the ready rows.
    send(&store, &url, Some("pending"), 20, 300).await;
    send(&store, &url, Some("quiet"), 4, 0).await;
    let first = receive(&store, &url, 10, 600).await;
    assert_eq!(
        first
            .iter()
            .filter(|message| group(message) == Some("quiet"))
            .count(),
        4,
        "one noisy tenant cannot hide quiet messages beyond the old 1024-entry window"
    );
    assert!(
        first.iter().any(|message| group(message) == Some("noisy")),
        "spare capacity keeps serving noisy work"
    );
    let next = receive(&store, &url, 10, 600).await;
    assert_eq!(next.len(), 10);
    assert!(next.iter().all(|message| group(message) == Some("noisy")));
    store.finish().await;
}

#[tokio::test]
async fn given_one_slow_consumer_when_its_processing_share_is_high_then_quiet_work_is_preferred_without_thirty_claims()
 {
    let store = TestStore::new().await;
    let url = create(&store, "slow").await;
    send(&store, &url, Some("slow"), 1_100, 0).await;
    let held = receive(&store, &url, 1, 600).await;
    assert_eq!(held.len(), 1);
    store.advance_time(Duration::from_secs(60));
    send(&store, &url, Some("quiet"), 3, 0).await;
    let messages = receive(&store, &url, 2, 600).await;
    assert_eq!(messages.len(), 2);
    assert!(
        messages
            .iter()
            .all(|message| group(message) == Some("quiet"))
    );
    // Quiet now holds more leases than slow. Its remaining message must still
    // beat slow's older backlog because processing share, not count, is noisy.
    let next = receive(&store, &url, 1, 600).await;
    assert_eq!(next.len(), 1);
    assert_eq!(group(&next[0]), Some("quiet"));
    store.finish().await;
}

#[tokio::test]
async fn given_many_mixed_and_delayed_groups_when_workers_claim_then_each_message_has_one_live_receipt()
 {
    let store = TestStore::new().await;
    let url = create(&store, "mixed").await;
    send(&store, &url, None, 12, 0).await;
    for index in 0..40 {
        send(&store, &url, Some(&format!("tenant{index}")), 2, 0).await;
    }
    send(&store, &url, Some("delayed"), 3, 20).await;
    let mut ids = HashSet::new();
    let mut singles = 0;
    for _ in 0..20 {
        let (first, second) = tokio::join!(
            receive(&store, &url, 10, 600),
            receive(&store, &url, 10, 600)
        );
        for message in first.into_iter().chain(second) {
            assert_ne!(group(&message), Some("delayed"));
            singles += usize::from(group(&message).is_none());
            assert!(ids.insert(message.message_id));
        }
        if ids.len() == 92 {
            break;
        }
    }
    assert_eq!(ids.len(), 92);
    assert_eq!(singles, 12);
    store.advance_time(Duration::from_secs(20));
    let delayed = receive(&store, &url, 10, 600).await;
    assert_eq!(delayed.len(), 3);
    assert!(
        delayed
            .iter()
            .all(|message| group(message) == Some("delayed"))
    );
    store.finish().await;
}

#[tokio::test]
async fn given_grouped_leases_when_released_deleted_expired_and_restarted_then_messages_and_receipts_remain_consistent()
 {
    let mut store = TestStore::new_durable().await;
    let url = create(&store, "lifetime").await;
    send(&store, &url, Some("tenant"), 8, 0).await;
    let first = receive(&store, &url, 4, 30).await;
    store
        .queue_operations
        .delete_message(&url, ReceiptHandle(first[0].receipt_handle.clone()))
        .await
        .unwrap();
    store
        .queue_operations
        .change_message_visibility(
            &url,
            ReceiptHandle(first[1].receipt_handle.clone()),
            0.into(),
        )
        .await
        .unwrap();
    store
        .queue_operations
        .change_message_visibility(
            &url,
            ReceiptHandle(first[2].receipt_handle.clone()),
            60.into(),
        )
        .await
        .unwrap();
    let released = receive(&store, &url, 10, 30).await;
    assert_eq!(released.len(), 5);
    assert!(
        released
            .iter()
            .any(|message| message.message_id == first[1].message_id)
    );
    assert!(
        !released
            .iter()
            .any(|message| message.message_id == first[2].message_id)
    );
    store.advance_time(Duration::from_secs(361));
    store = store.reopen().await;
    let again = receive(&store, &url, 10, 30).await;
    assert_eq!(
        again.len(),
        7,
        "expired leases and idle summary epochs must not lose messages"
    );
    let ids = again
        .iter()
        .map(|message| &message.message_id)
        .collect::<HashSet<_>>();
    assert_eq!(ids.len(), 7);
    assert!(!ids.contains(&first[0].message_id));
    store.queue_operations.purge_queue(&url).await.unwrap();
    send(&store, &url, None, 2, 0).await;
    assert_eq!(
        receive(&store, &url, 10, 30).await.len(),
        2,
        "purge resets fair activation and retires previous deliveries"
    );
    store.finish().await;
}

#[tokio::test]
async fn given_a_busy_group_when_workers_claim_then_expired_receipts_are_counted_once() {
    let store = TestStore::new().await;
    let url = create(&store, "overlap").await;
    send(&store, &url, Some("tenant"), 100, 0).await;
    let mut claimed = HashSet::new();
    for _ in 0..20 {
        let (first, second) =
            tokio::join!(receive(&store, &url, 10, 1), receive(&store, &url, 10, 1));
        for message in first.into_iter().chain(second) {
            assert!(claimed.insert(message.message_id));
        }
        if claimed.len() == 100 {
            break;
        }
    }
    assert_eq!(claimed.len(), 100);
    store.advance_time(Duration::from_secs(2));
    let reclaimed = receive(&store, &url, 10, 600).await;
    assert_eq!(reclaimed.len(), 10);
    for message in reclaimed {
        assert!(claimed.remove(&message.message_id));
    }
    let (_, counts) = store
        .queue_operations
        .get_queue_with_message_counts(&url)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (counts.visible, counts.not_visible, counts.delayed),
        (90, 10, 0)
    );
    store.finish().await;
}

#[tokio::test]
async fn given_grouped_redrive_and_retention_changes_when_messages_leave_then_new_queue_work_remains_deliverable()
 {
    use std::collections::HashMap;
    let store = TestStore::new().await;
    let target = create(&store, "target").await;
    let source = create(&store, "source").await;
    let target_name = queue_provider::queue_name_of(&target);
    store
        .queue_operations
        .set_queue_attributes(
            &source,
            HashMap::from([(
                "RedrivePolicy".to_owned(),
                format!(
                    "{{\"deadLetterTargetArn\":\"arn:aws:sqs:eu-central-1:123456789012:\
                     {target_name}\",\"maxReceiveCount\":1}}"
                ),
            )]),
        )
        .await
        .unwrap();
    send(&store, &source, Some("tenant"), 1, 0).await;
    let first = receive(&store, &source, 1, 1).await;
    assert_eq!(first.len(), 1);
    store.advance_time(Duration::from_secs(2));
    assert!(receive(&store, &source, 1, 30).await.is_empty());
    let moved = receive(&store, &target, 1, 30).await;
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].message_id, first[0].message_id);
    assert_eq!(
        group(&moved[0]),
        Some("tenant"),
        "dead-letter insertion activates the target's fair access paths"
    );
    store
        .queue_operations
        .delete_message(&target, ReceiptHandle(moved[0].receipt_handle.clone()))
        .await
        .unwrap();
    send(&store, &source, Some("tenant"), 2, 0).await;
    store.advance_time(Duration::from_secs(61));
    store
        .queue_operations
        .set_queue_attributes(
            &source,
            HashMap::from([("MessageRetentionPeriod".to_owned(), "60".to_owned())]),
        )
        .await
        .unwrap();
    store
        .queue_operations
        .set_queue_attributes(
            &source,
            HashMap::from([("MessageRetentionPeriod".to_owned(), "600".to_owned())]),
        )
        .await
        .unwrap();
    assert!(
        receive(&store, &source, 10, 30).await.is_empty(),
        "shorten then lengthen cannot resurrect grouped work"
    );
    send(&store, &source, Some("tenant"), 3, 0).await;
    let next = receive(&store, &source, 10, 30).await;
    assert_eq!(next.len(), 3);
    assert!(next.iter().all(|message| group(message) == Some("tenant")));
    store.finish().await;
}

#[tokio::test]
async fn given_same_group_receipts_when_delete_and_claim_overlap_then_surviving_messages_are_preserved()
 {
    let store = TestStore::new().await;
    let url = create(&store, "receipt_race").await;
    send(&store, &url, Some("tenant"), 40, 0).await;
    let held = receive(&store, &url, 10, 30).await;
    let receipts = held
        .iter()
        .map(|message| ReceiptHandle(message.receipt_handle.clone()))
        .collect();
    let (deleted, claimed) = tokio::join!(
        store.queue_operations.delete_messages(&url, receipts),
        receive(&store, &url, 10, 30)
    );
    assert!(deleted.unwrap().into_iter().all(|result| result.is_ok()));
    assert_eq!(claimed.len(), 10);
    let removed = held
        .iter()
        .map(|message| message.message_id.clone())
        .collect::<HashSet<_>>();
    assert!(
        claimed
            .iter()
            .all(|message| !removed.contains(&message.message_id))
    );
    store.advance_time(Duration::from_secs(31));
    let mut remaining = HashSet::new();
    for _ in 0..10 {
        for message in receive(&store, &url, 10, 60).await {
            assert!(!removed.contains(&message.message_id));
            assert!(remaining.insert(message.message_id));
        }
        if remaining.len() == 30 {
            break;
        }
    }
    assert_eq!(remaining.len(), 30);
    store.finish().await;
}

#[tokio::test]
async fn given_ordinary_and_grouped_long_polls_when_sent_or_released_then_commit_wakes_delivery() {
    use std::sync::Arc;

    use queue_provider::ReceiveMessageRequest;
    let store = TestStore::new().await;
    let manager = Arc::new(
        queue::QueueManager::new(Arc::clone(&store.queue_operations))
            .with_receive_probe_interval(Duration::from_secs(60)),
    );
    for tenant in [None, Some("tenant")] {
        let url = create(
            &store,
            if tenant.is_some() {
                "group_wake"
            } else {
                "ordinary_wake"
            },
        )
        .await;
        let mut held_receipt: Option<String> = None;
        for release in [false, true] {
            let waiter_manager = Arc::clone(&manager);
            let request = ReceiveMessageRequest {
                queue_url: url.clone(),
                max_number_of_messages: Some(1),
                visibility_timeout: Some(600),
                wait_time_seconds: Some(10),
                attribute_names: Some(vec!["MessageGroupId".to_owned()]),
                ..Default::default()
            };
            let waiter = tokio::spawn(async move { waiter_manager.receive_message(request).await });
            tokio::time::timeout(Duration::from_secs(10), async {
                while manager.waiting_receives() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("long poll entered waiting state");
            let started = Instant::now();
            if release {
                let held = held_receipt.as_ref().expect("first delivery receipt");
                store
                    .queue_operations
                    .change_message_visibility(&url, ReceiptHandle(held.clone()), 0.into())
                    .await
                    .unwrap();
            } else {
                send(&store, &url, tenant, 1, 0).await;
            }
            let response = tokio::time::timeout(Duration::from_secs(10), waiter)
                .await
                .expect("commit wakes waiter before60-second recovery probe")
                .unwrap()
                .unwrap();
            assert_eq!(response.messages.len(), 1);
            assert_eq!(group(&response.messages[0]), tenant);
            eprintln!(
                "fair wake backend={} grouped={} release={release} elapsed_us={}",
                TestStore::selected_backend(),
                tenant.is_some(),
                started.elapsed().as_micros()
            );
            held_receipt = Some(response.messages[0].receipt_handle.clone());
        }
    }
    drop(manager);
    store.finish().await;
}

#[tokio::test]
async fn given_fdb_maximal_grouped_move_claim_and_expiry_when_committed_then_native_mutations_fit_and_public_messages_survive()
 {
    use std::{collections::HashMap, sync::Arc};

    use super::native_census_test_support::NativeCensus;
    if TestStore::selected_backend() != "foundationdb" {
        return;
    }
    let census = NativeCensus::new();
    let store = TestStore::new_with_census(Arc::clone(&census)).await;
    let source = create(&store, "max_source").await;
    let target = create(&store, "max_target").await;
    send(&store, &source, Some("maintenance"), 8, 0).await;
    // All 18 leases expire before the mixed claim. Place the eight
    // untouched checkpoints after the seven moves and three deliveries.
    let maintenance = receive(&store, &source, 8, 5).await;
    assert_eq!(maintenance.len(), 8);
    let mut bulk_ids = HashSet::new();
    for index in 0..7 {
        let mut bytes =
            storage_types::storage_serde::incompressible_body(1_048_576 - 256, index + 7919)
                .into_bytes();
        for offset in (0..bytes.len()).step_by(47) {
            bytes[offset] = b'"';
        }
        for offset in (0..bytes.len()).step_by(53) {
            bytes[offset] = b'\\';
        }
        let message = queue_message_for_send(
            SendMessageRequest {
                queue_url: source.clone(),
                message_body: String::from_utf8(bytes).unwrap(),
                message_group_id: Some("bulk".to_owned().try_into().unwrap()),
                ..Default::default()
            },
            store.now(),
        );
        bulk_ids.insert(
            store
                .queue_operations
                .send_message(message)
                .await
                .unwrap()
                .to_string(),
        );
    }
    assert_eq!(receive(&store, &source, 7, 0).await.len(), 7);
    assert_eq!(receive(&store, &source, 7, 4).await.len(), 7);
    send(&store, &source, Some("delivery"), 3, 0).await;
    let delivery = receive(&store, &source, 3, 4).await;
    assert_eq!(delivery.len(), 3);
    for (index, message) in maintenance.iter().chain(&delivery).enumerate() {
        let checkpoint = if index % 2 == 0 {
            storage_types::storage_serde::incompressible_body(65_536, index as u64 + 41)
        } else {
            format!(
                "{}{}",
                "\"".repeat(32_766),
                storage_types::storage_serde::incompressible_body(32_770, index as u64 + 41)
            )
        };
        assert_eq!(checkpoint.len(), 65_536);
        if index % 2 == 1 {
            assert_eq!(serde_json::to_string(&checkpoint).unwrap().len(), 98_304);
        }
        store
            .queue_operations
            .update_message_snapshot_checkpoint(
                &source,
                ReceiptHandle(message.receipt_handle.clone()),
                checkpoint,
            )
            .await
            .unwrap();
    }
    let target_name = queue_provider::queue_name_of(&target);
    store
        .queue_operations
        .set_queue_attributes(
            &source,
            HashMap::from([(
                "RedrivePolicy".to_owned(),
                format!(
                    "{{\"deadLetterTargetArn\":\"arn:aws:sqs:eu-central-1:123456789012:\
                     {target_name}\",\"maxReceiveCount\":2}}"
                ),
            )]),
        )
        .await
        .unwrap();
    store.advance_time(Duration::from_secs(6));
    census.reset();
    let outcome = store
        .queue_operations
        .receive_messages(&source, 10, Some(600.into()), None)
        .await;
    let counts = census.snapshot();
    eprintln!(
        "fair FDB mixed max: 7 moves with bodies just below 1 MiB, 3 claims and 8 expired rows \
         left due with 64 KiB checkpoints; {counts}; native_mutation_bytes={}",
        counts.durable.mutation_bytes
    );
    let claimed = outcome.unwrap_or_else(|error| {
        panic!(
            "mixed FDB claim returned classified error after {} native mutation bytes: {error:?}",
            counts.durable.mutation_bytes
        )
    });
    assert_eq!(claimed.messages.len(), 3);
    assert!(
        claimed
            .messages
            .iter()
            .all(|message| group(message) == Some("delivery"))
    );
    assert_eq!(
        counts.commits, 1,
        "max-case receipt describes one native commit"
    );
    assert_eq!(
        counts.rollbacks, 0,
        "no retry may hide a rejected max-case mutation set"
    );
    assert!(counts.durable.mutation_bytes > 7 * 1_048_576);
    assert!(
        counts.durable.mutation_bytes < 10_000_000,
        "full physical mutation budget"
    );
    let moved = receive(&store, &target, 10, 600).await;
    assert_eq!(moved.len(), 7);
    assert_eq!(
        moved
            .iter()
            .map(|message| message.message_id.clone())
            .collect::<HashSet<_>>(),
        bulk_ids
    );
    assert!(
        moved
            .iter()
            .all(|message| group(message) == Some("bulk") && message.body.len() == 1_048_576 - 256)
    );
    let remaining = receive(&store, &source, 10, 600).await;
    assert_eq!(
        remaining.len(),
        8,
        "the first ten claims preserve the other expired messages"
    );
    assert!(
        remaining
            .iter()
            .all(|message| group(message) == Some("maintenance"))
    );
    store.finish().await;
}

#[tokio::test]
#[ignore = "focused 100-incarnation cleanup cost witness"]
async fn given_one_hundred_expired_queue_incarnations_when_one_page_cleans_them_then_grouped_and_ordinary_costs_are_reported()
 {
    use std::{collections::HashMap, num::NonZeroU32};

    use super::native_census_test_support::NativeCensus;
    for (queue_count, grouped, leased) in [
        (100, false, false),
        (100, true, false),
        (1, false, false),
        (1, true, false),
        (100, true, true),
        (1, true, true),
    ] {
        let census = NativeCensus::new();
        let store = TestStore::new_with_census(census.clone()).await;
        let mut urls = Vec::new();
        for index in 0..queue_count {
            let name = format!("fair_cleanup_{index}_{}", uuid::Uuid::new_v4().simple());
            let url = store
                .queue_operations
                .create_queue(Queue {
                    queue_url: format!("http://localhost/123456789012/{name}"),
                    queue_name: name,
                    created_at: store.now(),
                    attributes: HashMap::from([(
                        "MessageRetentionPeriod".to_owned(),
                        "60".to_owned(),
                    )]),
                    ..Default::default()
                })
                .await
                .unwrap()
                .queue_url;
            urls.push(url);
        }
        for index in 0..100 {
            let group = if queue_count == 1 {
                format!("tenant{index}")
            } else {
                "tenant".to_owned()
            };
            send(
                &store,
                &urls[index % queue_count],
                grouped.then_some(group.as_str()),
                1,
                0,
            )
            .await;
        }
        if leased {
            for url in &urls {
                let mut claimed = 0;
                for _ in 0..100 {
                    claimed += receive(&store, url, 10, 600).await.len();
                    if claimed == 100 / queue_count {
                        break;
                    }
                }
                assert_eq!(claimed, 100 / queue_count);
            }
        }
        store.advance_time(Duration::from_secs(61));
        census.reset();
        let started = Instant::now();
        let result = (store.queue_count_refresh)(
            None,
            NonZeroU32::new(100).unwrap(),
            NonZeroU32::new(100_000).unwrap(),
        )
        .await;
        let elapsed = started.elapsed();
        let counts = census.snapshot();
        eprintln!(
            "fair cleanup backend={} grouped={grouped} leased={leased} \
             active_incarnations={queue_count} groups={} states=100 elapsed_us={} \
             per_message_us={} result={} {counts}",
            TestStore::selected_backend(),
            if grouped { 100 } else { 0 },
            elapsed.as_micros(),
            elapsed.as_micros() / 100,
            if result.is_ok() { "ok" } else { "error" }
        );
        if result.is_ok() {
            for url in [urls.first().unwrap(), urls.last().unwrap()] {
                let (_, remaining) = store
                    .queue_operations
                    .get_queue_with_message_counts(url)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    remaining.visible + remaining.delayed + remaining.not_visible,
                    0
                );
            }
        }
        store.finish().await;
        assert!(
            result.unwrap().is_none(),
            "one page visits the complete fixture"
        );
    }
}
