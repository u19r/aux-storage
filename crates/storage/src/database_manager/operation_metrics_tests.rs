use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};

use super::{constants::STORAGE_OPERATIONS, operation_metrics::record_storage_operation};

#[derive(Default)]
struct OperationRecorder {
    counters: Mutex<HashMap<Key, Arc<AtomicU64>>>,
    histograms: Mutex<HashMap<Key, Arc<OperationHistogram>>>,
}

#[derive(Default)]
struct OperationHistogram(AtomicU64);

impl HistogramFn for OperationHistogram {
    fn record(&self, _: f64) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

impl Recorder for OperationRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        Counter::from_arc(
            self.counters
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default()
                .clone(),
        )
    }

    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }

    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::from_arc(
            self.histograms
                .lock()
                .unwrap()
                .entry(key.clone())
                .or_default()
                .clone(),
        )
    }
}

#[test]
fn given_registered_storage_operations_when_recorded_then_counts_and_latency_keep_their_operation_labels()
 {
    let recorder = OperationRecorder::default();
    // Exercise the shared metric boundary directly: provider-specific behavior
    // cannot prove label identity for every operation, including fallback
    // labels.
    let operations: Vec<_> = STORAGE_OPERATIONS
        .iter()
        .copied()
        .chain(["query_source_page", "transact_write_items"])
        .collect();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for (index, operation) in operations.iter().enumerate() {
                    for _ in 0..=index {
                        record_storage_operation(
                            operation,
                            std::future::ready(Ok::<_, storage_types::StorageError>(())),
                        )
                        .await
                        .unwrap();
                    }
                }
            });
    });
    let counters = recorder.counters.lock().unwrap();
    let histograms = recorder.histograms.lock().unwrap();
    for (index, operation) in operations.iter().enumerate() {
        let labels = [("operation", *operation)];
        let counter = Key::from_parts("storage.operation.total", &labels);
        let histogram = Key::from_parts("storage.operation.latency.ms", &labels);
        assert_eq!(
            counters[&counter].load(Ordering::Relaxed),
            (index + 1) as u64,
            "counter label: {operation}"
        );
        assert_eq!(
            histograms[&histogram].0.load(Ordering::Relaxed),
            (index + 1) as u64,
            "latency label: {operation}"
        );
    }
}

#[test]
fn execution_registration_has_only_the_fixed_operation_and_outcome_labels() {
    use storage_common::telemetry::{
        ExecutionOperation, ExecutionOutcome, record_execution_operation,
    };

    let recorder = OperationRecorder::default();
    let operations = [
        (ExecutionOperation::Start, "start"),
        (ExecutionOperation::Claim, "claim"),
        (ExecutionOperation::Flush, "flush"),
        (ExecutionOperation::Suspend, "suspend"),
        (ExecutionOperation::End, "end"),
        (ExecutionOperation::Notify, "notify"),
        (ExecutionOperation::TimerFire, "timer_fire"),
        (ExecutionOperation::Absorb, "absorb"),
        (ExecutionOperation::Control, "control"),
        (ExecutionOperation::Register, "register"),
        (ExecutionOperation::Lease, "lease"),
        (ExecutionOperation::LeaseRenew, "lease_renew"),
        (ExecutionOperation::LeaseExpire, "lease_expire"),
        (ExecutionOperation::Yield, "yield"),
    ];
    let outcomes = [
        (ExecutionOutcome::Ok, "ok"),
        (ExecutionOutcome::ConflictRetry, "conflict_retry"),
        (ExecutionOutcome::Fenced, "fenced"),
        (ExecutionOutcome::UnknownCommit, "unknown_commit"),
        (ExecutionOutcome::EndpointError, "endpoint_error"),
        (ExecutionOutcome::ProtocolError, "protocol_error"),
        (ExecutionOutcome::Backoff, "backoff"),
        (ExecutionOutcome::Paused, "paused"),
    ];
    metrics::with_local_recorder(&recorder, || {
        for (operation, _) in operations {
            for (outcome, _) in outcomes {
                record_execution_operation(operation, outcome, std::time::Duration::from_millis(1));
            }
        }
    });
    let counters = recorder.counters.lock().unwrap();
    let histograms = recorder.histograms.lock().unwrap();
    assert_eq!(counters.len(), operations.len() * outcomes.len());
    assert_eq!(histograms.len(), counters.len());
    for (_, operation) in operations {
        for (_, outcome) in outcomes {
            let labels = [("operation", operation), ("outcome", outcome)];
            let counter = Key::from_parts("storage.execution.operation.total", &labels);
            let latency = Key::from_parts("storage.execution.operation.latency.ms", &labels);
            assert_eq!(counters[&counter].load(Ordering::Relaxed), 1);
            assert_eq!(histograms[&latency].0.load(Ordering::Relaxed), 1);
        }
    }
}

#[cfg(feature = "sqlite")]
#[test]
fn given_stream_and_maintenance_entries_when_called_then_each_records_its_operation() {
    use storage_common::ttl::{TtlSweepPageInput, TtlSweepRequest};
    use storage_types::{
        AttributeDefinition, CreateTableRequest, KeyAttributeType, KeySchemaElement, KeyType,
        SystemStreamScope, TableName, TimestampMillis, UserStreamName,
    };
    use stream_provider::{CursorName, CursorPosition, ReadDirection, StreamPartitioningMode};

    let recorder = OperationRecorder::default();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let db = crate::DatabaseManager::new_for_test().await.unwrap();
                let table = TableName::new("accounted");
                let mut create = CreateTableRequest::new(
                    table.clone(),
                    vec![AttributeDefinition {
                        attribute_name: "pk".to_string(),
                        attribute_type: KeyAttributeType::S,
                    }],
                    vec![KeySchemaElement {
                        attribute_name: "pk".to_string(),
                        key_type: KeyType::Hash,
                    }],
                    storage_types::BillingMode::PayPerRequest,
                );
                create.stream_specification = Some(storage_types::StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(storage_types::StreamViewType::NewImage),
                });
                db.create_table(&create).await.unwrap();

                let name = UserStreamName::new("orders");
                let cursor = CursorName::new("reader");
                db.create_user_stream(name.clone(), None, StreamPartitioningMode::Single)
                    .await
                    .unwrap();
                db.get_user_stream(name.clone()).await.unwrap();
                let id = db
                    .append_user_stream_item(name.clone(), vec![1], None)
                    .await
                    .unwrap();
                db.read_user_stream(name.clone(), ReadDirection::Forward, None, None)
                    .await
                    .unwrap();
                db.create_user_stream_cursor(name.clone(), cursor.clone(), CursorPosition::Head)
                    .await
                    .unwrap();
                db.get_user_stream_cursor(name.clone(), cursor.clone())
                    .await
                    .unwrap();
                db.read_user_stream_cursor(name.clone(), cursor.clone(), None)
                    .await
                    .unwrap();
                db.advance_user_stream_cursor(name.clone(), cursor.clone(), id)
                    .await
                    .unwrap();
                db.delete_user_stream_cursor(name.clone(), cursor)
                    .await
                    .unwrap();
                db.delete_user_stream(name).await.unwrap();
                db.get_stream_records_for_table_name(&table, None, None)
                    .await
                    .unwrap();

                // Without a TTL policy these fail, and are still accounted.
                let request = || TtlSweepRequest {
                    table_name: table.clone(),
                    input: TtlSweepPageInput::try_new(
                        "ttl",
                        TimestampMillis::from_timestamp(1),
                        1,
                        None,
                    )
                    .unwrap(),
                };
                assert!(db.prepare_ttl_sweep_command(request()).await.is_err());
                assert!(db.run_ttl_sweep(request()).await.is_err());
                db.update_time_to_live(storage_types::UpdateTimeToLiveRequest {
                    table_name: table.clone(),
                    time_to_live_specification: storage_types::TimeToLiveSpecification {
                        enabled: true,
                        attribute_name: "ttl".to_string(),
                    },
                })
                .await
                .unwrap();
                let command = db.prepare_ttl_sweep_command(request()).await.unwrap();
                db.run_ttl_sweep_command(command).await.unwrap();
                let scope = SystemStreamScope::try_new("accounted", 1).unwrap();
                let _ = db
                    .run_system_stream_trim_page(scope, TimestampMillis::from_timestamp(1), 1, None)
                    .await;
            });
    });
    let counters = recorder.counters.lock().unwrap();
    for operation in [
        "create_user_stream",
        "get_user_stream",
        "append_user_stream_item",
        "read_user_stream",
        "create_user_stream_cursor",
        "get_user_stream_cursor",
        "read_user_stream_cursor",
        "advance_user_stream_cursor",
        "delete_user_stream_cursor",
        "delete_user_stream",
        "get_stream_records",
        "prepare_ttl_sweep_command",
        "run_ttl_sweep",
        "run_ttl_sweep_command",
        "run_system_stream_trim_page",
    ] {
        assert!(STORAGE_OPERATIONS.contains(&operation), "{operation}");
        let counter = Key::from_parts("storage.operation.total", &[("operation", operation)]);
        assert!(
            counters
                .get(&counter)
                .is_some_and(|count| count.load(Ordering::Relaxed) > 0),
            "{operation}"
        );
    }
}
