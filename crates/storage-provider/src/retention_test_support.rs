//! Native fixtures seed missing policy state; one contract checks worker
//! cleanup and reopen.
use storage_types::TimestampMillis;

use crate::{
    StreamDurationTrimConfig, StreamDurationTrimWorker, StreamTrimDueMarker, StreamTrimPageLimit,
};

#[cfg(test)]
pub(crate) fn frontier(policy_version: u64) -> crate::maintenance::TableHistoryTrimFrontier {
    let high = storage_types::SystemStreamCheckpoint::try_new(
        storage_types::SystemStreamScope::try_new("retention", 1).unwrap(),
        vec![storage_types::SystemStreamPosition::try_new("root", "root", "0").unwrap()],
    )
    .unwrap();
    crate::maintenance::TableHistoryTrimFrontier::initial(
        1_u32.into(),
        std::num::NonZeroU64::new(policy_version).unwrap(),
        &high,
    )
    .unwrap()
}

#[cfg(test)]
pub(crate) fn scope(table_name: &str) -> crate::StreamTrimScope {
    crate::StreamTrimScope::table(
        crate::table_retention_scope_id(1_u32.into()),
        storage_types::TableName::new(table_name),
    )
}

/// A later deadline must not hide due work at a native discovery page boundary.
pub async fn qualify_due_marker_progress<P: crate::DynamoPort + crate::MaintenanceOperations>(
    provider: &P,
) where for<'native> P::Attempt<'native>: crate::maintenance::StreamRetentionPort {
    let markers = create_deadline_tables(provider).await;
    let future_scope = markers[0].scope.clone();
    let due_scope = markers[1].scope.clone();
    let now = select_test_deadline();
    seed_marker_deadlines(
        provider,
        vec![
            (markers[0].clone(), now + 10_000),
            (markers[1].clone(), now - 1_000),
        ],
        now,
    )
    .await;
    let stats = run_one_marker_page(provider, now).await;
    assert_eq!(
        stats.state_writes, 1,
        "a future marker blocked due work at the page boundary"
    );
    let states = provider
        .load_stream_trim_states(&[future_scope, due_scope])
        .await
        .unwrap();
    assert_eq!(states[0].as_ref().unwrap().updated_at, now - 1);
    assert_eq!(states[1].as_ref().unwrap().updated_at, now);
    assert!(
        provider
            .list_due_stream_trim_markers(now, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

/// Repeated work on one table must yield to another table with the same due
/// time.
pub async fn qualify_pending_marker_progress<
    P: crate::DynamoPort + crate::MaintenanceOperations,
>(
    provider: &P,
) where for<'native> P::Attempt<'native>: crate::maintenance::StreamRetentionPort {
    use crate::DynamoOperations;
    let markers = create_deadline_tables(provider).await;
    let now = select_test_deadline();
    seed_marker_deadlines(
        provider,
        markers
            .iter()
            .cloned()
            .map(|marker| (marker, now))
            .collect(),
        now,
    )
    .await;
    // Equal deadlines are ordered by the provider's physical discovery key.
    let markers = provider
        .list_due_stream_trim_markers(now, 10)
        .await
        .unwrap();
    assert_eq!(markers.len(), 2);
    for key in ["one", "two"] {
        provider
            .put_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": markers[0].scope.table_name, "Item": {"pk": {"S": key}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    assert_eq!(run_one_marker_page(provider, now).await.state_writes, 1);
    let scopes = markers
        .iter()
        .map(|marker| marker.scope.clone())
        .collect::<Vec<_>>();
    let first = provider.load_stream_trim_states(&scopes).await.unwrap();
    assert!(
        first[0]
            .as_ref()
            .unwrap()
            .next_due_at
            .is_some_and(|due| due > now),
        "pending table did not yield this discovery window"
    );
    assert_eq!(first[1].as_ref().unwrap().updated_at, now - 1);
    assert_eq!(run_one_marker_page(provider, now).await.state_writes, 1);
    let states = provider.load_stream_trim_states(&scopes).await.unwrap();
    assert_eq!(
        states[1].as_ref().unwrap().updated_at,
        now,
        "pending work hid another due table"
    );
    for key in ["one", "two"] {
        let response = provider
            .get_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": markers[0].scope.table_name, "Key": {"pk": {"S": key}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            response.item.is_some(),
            "history cleanup removed a current item"
        );
    }
}

async fn create_deadline_tables<P: crate::DynamoPort + crate::MaintenanceOperations>(
    provider: &P,
) -> Vec<StreamTrimDueMarker>
where for<'native> P::Attempt<'native>: crate::maintenance::StreamRetentionPort {
    use crate::DynamoOperations;
    for name in ["deadline-first", "deadline-second"] {
        provider
            .create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": name,
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let markers = provider
        .list_due_stream_trim_markers(TimestampMillis::from_timestamp(i64::MAX), 10)
        .await
        .unwrap();
    assert_eq!(markers.len(), 2);
    markers
}

fn select_test_deadline() -> TimestampMillis {
    TimestampMillis::from_timestamp(
        TimestampMillis::now()
            .timestamp_millis()
            .div_euclid(3_600_000)
            * 3_600_000
            + 4 * 86_400_000
            + 10_000,
    )
}

async fn run_one_marker_page<P: crate::DynamoPort + crate::MaintenanceOperations>(
    provider: &P,
    now: TimestampMillis,
) -> crate::maintenance::StreamDurationTrimStats
where
    for<'native> P::Attempt<'native>: crate::maintenance::StreamRetentionPort,
{
    StreamDurationTrimWorker::new(
        provider,
        StreamDurationTrimConfig {
            marker_page_size: StreamTrimPageLimit::try_from(1usize).unwrap(),
            stream_page_size: StreamTrimPageLimit::try_from(1usize).unwrap(),
        },
    )
    .run_due_page(now, now)
    .await
    .unwrap()
}

async fn seed_marker_deadlines<P: crate::DynamoPort>(
    provider: &P,
    deadlines: Vec<(StreamTrimDueMarker, TimestampMillis)>,
    now: TimestampMillis,
) where
    for<'native> P::Attempt<'native>: crate::maintenance::StreamRetentionPort,
{
    use crate::maintenance::{
        StreamRetentionFinish, StreamRetentionFinishReason, StreamRetentionPort,
    };
    crate::DynamoPort::with_attempt(
        provider,
        storage_types::AttemptPlan::new(
            storage_types::AttemptMode::ReadWrite,
            storage_types::DeadlineClass::Write,
        )
        .start(storage_types::AttemptDeadlineSource::attempt_deadlines(
            provider,
        )),
        move |attempt| {
            Box::pin(async move {
                let scopes = deadlines
                    .iter()
                    .map(|(marker, _)| marker.scope.clone())
                    .collect::<Vec<_>>();
                let states = StreamRetentionPort::load_stream_trim_states(attempt, &scopes).await?;
                let finishes = deadlines
                    .into_iter()
                    .zip(states)
                    .map(|((marker, deadline), state)| {
                        let expected_state = state.unwrap();
                        let mut state = expected_state.clone();
                        state.next_due_at = Some(deadline);
                        state.updated_at = now - 1;
                        let next_marker = state.scheduled_marker();
                        StreamRetentionFinish {
                            marker,
                            update: Some(crate::StreamTrimStateUpdate {
                                expected_state,
                                write: crate::StreamTrimStateWrite {
                                    state,
                                    next_marker,
                                    replaced_marker: None,
                                },
                            }),
                            reason: StreamRetentionFinishReason::Page { deleted_rows: 0 },
                        }
                    })
                    .collect();
                crate::maintenance::finish_stream_trim_markers(attempt, finishes).await
            })
        },
    )
    .await
    .unwrap();
}
