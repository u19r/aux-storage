//! The commit-submission mark of a native write attempt, seen through
//! `put_item` on every provider: before `submit_commit` an expired or lost
//! caller is a known abort; after it the outcome is unknown or committed,
//! never a clean abort and never a replay.

use std::{sync::Arc, time::Duration};

use serde_json::json;
use storage_rewrite_conformance::commit_test_support::{
    CommitMarkProbe, Plan, WAIT_SECONDS, WRITE_BUDGET, probed_store, probed_store_with_write_budget,
};
use storage_types::{AttemptPhase, GetItemRequest, PutItemRequest, TableName};

use super::test_support::TestStore;

async fn fixture() -> (Arc<CommitMarkProbe>, TestStore, TableName) {
    let (probe, store) = probed_store().await;
    let table = store.create_standard_table().await;
    (probe, store, table)
}

fn put_request(table: &TableName) -> PutItemRequest {
    PutItemRequest::try_from(json!({
        "TableName": table.as_ref(),
        "Item": {"pk": {"S": "marked"}, "v": {"S": "value"}}
    }))
    .unwrap()
}

async fn item_exists(store: &TestStore, table: &TableName) -> bool {
    let request = GetItemRequest::try_from(json!({
        "TableName": table.as_ref(), "Key": {"pk": {"S": "marked"}}
    }))
    .unwrap();
    let response = serde_json::to_value(store.operations.get_item(request).await.unwrap()).unwrap();
    response.get("Item").is_some()
}

/// Waits for the detached attempt of a dropped caller to leave its item.
async fn wait_for_item(store: &TestStore, table: &TableName) {
    let give_up = tokio::time::Instant::now() + Duration::from_secs(WAIT_SECONDS);
    while !item_exists(store, table).await {
        assert!(
            tokio::time::Instant::now() < give_up,
            "the detached attempt never committed its item"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[cfg_attr(
    any(feature = "postgres", feature = "foundationdb"),
    ignore = "requires STORAGE_TEST_BACKEND=postgres or foundationdb"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_deadline_passes_before_commit_submission_when_released_then_known_deadline_and_nothing_written()
 {
    let (probe, store) = probed_store_with_write_budget(WRITE_BUDGET).await;
    let table = store.create_standard_table().await;
    probe.arm(Plan::HoldBeforeSubmit);
    let put = store.operations.put_item(put_request(&table));
    let expire = async {
        probe.wait_reached().await;
        tokio::time::sleep(WRITE_BUDGET + Duration::from_millis(500)).await;
        probe.released.notify_one();
    };
    let (result, ()) = tokio::join!(put, expire);
    let error = result.expect_err("an expired attempt must not commit");
    // Postgres races its attempt deadline timer against the whole callback,
    // final COMMIT wave included: the timer stops the held attempt before
    // `submit_commit`, and an unsubmitted write reports the statement phase
    // (`PostgresAttempt::expired_error`). The other providers reach
    // `submit_commit`, which refuses it as a settle deadline.
    let phase = if TestStore::selected_backend() == "postgres" {
        AttemptPhase::Statement
    } else {
        AttemptPhase::Settle
    };
    assert_eq!(
        error.deadline_phase(),
        Some(phase),
        "refused before the submission mark as a known deadline"
    );
    assert!(!error.is_commit_unknown(), "nothing was submitted");
    assert_eq!(probe.marks(), 1, "a known deadline is not replayed");
    assert!(!item_exists(&store, &table).await, "no write is visible");
    store.finish().await;
}

#[cfg_attr(
    any(feature = "postgres", feature = "foundationdb"),
    ignore = "requires STORAGE_TEST_BACKEND=postgres or foundationdb"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_answer_withheld_after_commit_submission_when_put_then_commit_unknown_without_abort_or_replay()
 {
    let (probe, store, table) = fixture().await;
    probe.arm(Plan::FailAfterAcknowledgement);
    let error = store
        .operations
        .put_item(put_request(&table))
        .await
        .expect_err("the withheld answer must surface");
    assert!(error.is_commit_unknown(), "a submitted commit is unknown");
    assert_eq!(error.deadline_phase(), None);
    assert_eq!(probe.marks(), 1, "an unknown outcome is never replayed");
    assert_eq!(probe.aborts(), 0, "a submitted commit is never rolled back");
    assert!(
        item_exists(&store, &table).await,
        "the submitted commit applied"
    );
    store.finish().await;
}

#[cfg_attr(
    any(feature = "postgres", feature = "foundationdb"),
    ignore = "requires STORAGE_TEST_BACKEND=postgres or foundationdb"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_caller_dropped_after_commit_submission_when_released_then_commit_stands_without_abort_or_replay()
 {
    let (probe, store, table) = fixture().await;
    probe.arm(Plan::HoldAfterAcknowledgement);
    let operations = Arc::clone(&store.operations);
    let request = put_request(&table);
    let caller = tokio::spawn(async move { operations.put_item(request).await });
    probe.wait_reached().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    probe.released.notify_one();
    wait_for_item(&store, &table).await;
    assert_eq!(probe.marks(), 1, "a dropped caller does not replay");
    assert_eq!(probe.aborts(), 0, "a submitted commit is never rolled back");
    store.finish().await;
}

#[cfg_attr(
    any(feature = "postgres", feature = "foundationdb"),
    ignore = "requires STORAGE_TEST_BACKEND=postgres or foundationdb"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_caller_dropped_before_commit_submission_when_released_then_detached_attempt_settles_once()
 {
    // The supervisor owns the attempt: dropping the waiter does not abandon
    // it, so the held commit is still submitted once it is released.
    let (probe, store, table) = fixture().await;
    probe.arm(Plan::HoldBeforeSubmit);
    let operations = Arc::clone(&store.operations);
    let request = put_request(&table);
    let caller = tokio::spawn(async move { operations.put_item(request).await });
    probe.wait_reached().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    probe.released.notify_one();
    wait_for_item(&store, &table).await;
    assert_eq!(probe.marks(), 1, "a dropped caller does not replay");
    assert_eq!(probe.aborts(), 0);
    store.finish().await;
}
