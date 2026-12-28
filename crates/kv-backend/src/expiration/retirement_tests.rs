use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};

use serde_json::json;
use storage_provider::{
    DynamoOperations as _, MaintenanceOperations as _, TableReclaimStep,
    maintenance::GsiBuildRequest,
};
use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, ReadProtection, TimestampMillis};

use crate::{
    KvAttempt as _, KvBackend, KvRange, KvStore,
    rocksdb::RocksDbBackend,
    table_key_layout::{TableSubFamily, table_data_family},
};

struct StepClock(AtomicI64);

impl storage_types::Clock for StepClock {
    fn now(&self) -> TimestampMillis {
        TimestampMillis::from_timestamp(self.0.load(Ordering::SeqCst))
    }
}

async fn ttl_index_rows(backend: &RocksDbBackend) -> usize {
    let range = KvRange::forward(
        Vec::new(),
        vec![0xff],
        NonZeroU32::new(1000).unwrap(),
        NonZeroUsize::new(8 << 20).unwrap(),
    );
    let page = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead)
                .start(backend.attempt_deadlines()),
            move |attempt| {
                Box::pin(async move { attempt.native_scan(range, ReadProtection::Snapshot).await })
            },
        )
        .await
        .unwrap();
    assert!(!page.more);
    page.entries
        .iter()
        .filter(|entry| {
            matches!(
                table_data_family(&entry.key),
                Some((_, TableSubFamily::TtlIndex))
            )
        })
        .count()
}

async fn set_ttl(store: &KvStore<RocksDbBackend>, enabled: bool) {
    store
        .update_time_to_live(
            serde_json::from_value(json!({
                "TableName": "retired",
                "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": "expires"}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
}

async fn fill_and_reclaim(store: &KvStore<RocksDbBackend>, clock: &StepClock) {
    let mut filled = false;
    for _ in 0..64 {
        let step = store
            .advance_gsi_build(GsiBuildRequest {
                destination: b"aux-storage:ttl-retirement:gsi:v1"
                    .to_vec()
                    .try_into()
                    .unwrap(),
                job: [9; 16].into(),
                fence: std::num::NonZeroU64::MIN,
                page_limit: storage_backfill::GsiPageLimit::try_from(16usize).unwrap(),
                captured_at: storage_types::Clock::now(clock),
            })
            .await
            .unwrap();
        if matches!(step, storage_types::maintenance::StepResult::Complete) {
            filled = true;
            break;
        }
    }
    assert!(filled);
    let mut reclaimed = false;
    for _ in 0..64 {
        if store.reclaim_table_page().await.unwrap() == TableReclaimStep::Complete {
            reclaimed = true;
            break;
        }
    }
    assert!(reclaimed);
}

#[tokio::test]
async fn given_ttl_rows_when_policy_is_disabled_and_reclaimed_then_only_current_rows_remain() {
    let directory = tempfile::tempdir().unwrap();
    let backend =
        RocksDbBackend::initialize(directory.path().to_owned(), Default::default(), 256).unwrap();
    let clock = Arc::new(StepClock(AtomicI64::new(1_800_000_000_000)));
    let store = KvStore::initialize_format_with_clock(
        backend,
        storage_types::InitialStreamLineages::ONE,
        clock.clone(),
    )
    .await
    .unwrap();
    let backend = Arc::clone(&store.backend);
    store
        .create_table(
            serde_json::from_value(json!({
                "TableName": "retired",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    set_ttl(&store, true).await;
    fill_and_reclaim(&store, &clock).await;
    store
        .put_item(
            storage_types::PutItemRequest::try_from(json!({
                "TableName": "retired",
                "Item": {"pk": {"S": "a"}, "expires": {"N": "4102444800"}}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl_index_rows(&backend).await, 1);

    clock.0.fetch_add(3_600_000, Ordering::SeqCst);
    set_ttl(&store, false).await;
    fill_and_reclaim(&store, &clock).await;
    assert_eq!(ttl_index_rows(&backend).await, 0);

    // Enable, disable and enable again before the retirement runs: reclaim
    // removes the retired index's row and keeps the current one.
    clock.0.fetch_add(3_600_000, Ordering::SeqCst);
    set_ttl(&store, true).await;
    fill_and_reclaim(&store, &clock).await;
    clock.0.fetch_add(3_600_000, Ordering::SeqCst);
    set_ttl(&store, false).await;
    clock.0.fetch_add(3_600_000, Ordering::SeqCst);
    set_ttl(&store, true).await;
    fill_and_reclaim(&store, &clock).await;
    assert_eq!(ttl_index_rows(&backend).await, 1);
}
