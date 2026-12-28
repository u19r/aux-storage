//! Durable public table transitions. Only pending work occupies this ordered
//! range.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use infrastructure_provider::{
    batch::RecordBatch,
    limits::InfrastructureLimits,
    page::{BoundedRecordRange, RecordPageRequest},
    physical_attempt::PhysicalRecordAttempt,
    record::{
        ConditionalWriteResult, DurableRecord, DurableRecordKey, RecordAddress, RecordChange,
        RecordExpectation,
    },
};
use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome};
use serde::{Deserialize, Serialize};
use storage_types::{
    BoundTableInfo, ReadProtection, Revision, StorageError, StorageResult, TableHistoryId,
    TableName, TableStatus, TimestampMillis,
};

use crate::{DeleteTableAttempt, TableUpdateChange, TableUpdateTransaction};

const NAMESPACE: &str = "dynamo-table-lifecycle";

#[derive(Serialize, Deserialize)]
struct Transition {
    name: TableName,
    history: TableHistoryId,
    status: TableStatus,
}

fn limits() -> StorageResult<InfrastructureLimits> {
    InfrastructureLimits::try_new(
        NonZeroUsize::MIN.saturating_add(128 - 1),
        NonZeroUsize::MIN.saturating_add(4096 - 1),
        NonZeroUsize::MIN.saturating_add(8192 - 1),
        NonZeroUsize::MIN,
    )
}

fn key(suffix: Vec<u8>) -> StorageResult<DurableRecordKey> {
    RecordAddress {
        namespace: NAMESPACE.into(),
        resource: b"tables".to_vec(),
        generation: 0,
        suffix,
    }
    .try_into()
}

fn time_prefix(now: TimestampMillis) -> Vec<u8> {
    // Signed timestamps sort chronologically as unsigned bytes after flipping
    // the sign bit.
    ((now.timestamp_millis() as u64) ^ (1 << 63))
        .to_be_bytes()
        .to_vec()
}

async fn store_change(
    attempt: &mut impl PhysicalRecordAttempt,
    change: RecordChange,
) -> StorageResult<()> {
    let changes = [change];
    let batch = RecordBatch::try_new(&changes, limits()?)?;
    match attempt.store_records(&batch).await? {
        ConditionalWriteResult::Applied => Ok(()),
        _ => Err(StorageError::write_miss(
            "table_lifecycle",
            storage_types::MissExpectation::Revision,
        )),
    }
}

pub(crate) async fn enqueue(
    attempt: &mut impl PhysicalRecordAttempt,
    table: &BoundTableInfo,
    now: TimestampMillis,
) -> StorageResult<()> {
    // The scheduler can complete this transition one second after the operation
    // timestamp. The same due time and table incarnation survive a restart.
    let due = now
        .timestamp_millis()
        .checked_add(1000)
        .ok_or_else(|| StorageError::internal("table transition time overflow"))?;
    let mut suffix = time_prefix(TimestampMillis::from_timestamp(due));
    suffix.extend_from_slice(table.history_id.as_ref());
    let transition = Transition {
        name: table.table_name.clone(),
        history: table.history_id,
        status: table.table_status.clone(),
    };
    store_change(
        attempt,
        RecordChange::Store {
            expected: RecordExpectation::Absent,
            record: DurableRecord {
                key: key(suffix)?,
                revision: Revision::INITIAL,
                bytes: serde_json::to_vec(&transition)
                    .map_err(|_| StorageError::internal("cannot encode table transition"))?
                    .into(),
            },
        },
    )
    .await
}

/// One due record, protected catalog observation, and catalog/queue changes
/// share one native transaction. A stale record cannot change a replacement
/// incarnation.
pub(crate) async fn advance<A: DeleteTableAttempt + TableUpdateTransaction>(
    attempt: &mut A,
    now: TimestampMillis,
) -> StorageResult<bool> {
    let mut settlement =
        infrastructure_provider::physical_attempt::PhysicalRecordOperation::new(attempt);
    let attempt = settlement.as_mut();
    let result = async {
        let upper = now
            .timestamp_millis()
            .checked_add(1)
            .ok_or_else(|| StorageError::internal("table transition time overflow"))?;
        let range = BoundedRecordRange::try_new(
            key(vec![])?,
            key(time_prefix(TimestampMillis::from_timestamp(upper)))?,
            NonZeroUsize::MIN,
        )?;
        let page = attempt
            .scan_records(
                RecordPageRequest {
                    range,
                    after: None,
                    max_bytes: limits()?.max_bytes(),
                    protection: ReadProtection::Conflict,
                },
                limits()?,
            )
            .await?;
        let Some(record) = page.records.into_iter().next() else {
            return Ok(false);
        };
        let transition: Transition = serde_json::from_slice(&record.bytes)
            .map_err(|_| StorageError::internal("invalid stored table transition"))?;
        attempt.lock_catalog_for_change(&transition.name).await?;
        if let Some(stamp) = attempt.read_catalog_stamp(&transition.name).await?
            && stamp.history_id == transition.history
        {
            let table = attempt.read_table_at_stamp(&transition.name, stamp).await?;
            if table.table_status == transition.status {
                match transition.status {
                    TableStatus::Creating => {
                        attempt
                            .persist_table_update(
                                (*table).clone(),
                                TableUpdateChange::for_status(&table.info, TableStatus::Active),
                            )
                            .await?;
                    }
                    TableStatus::Deleting => {
                        crate::dynamo_delete_table::retire_table_in_attempt(attempt, &table, now)
                            .await?;
                    }
                    _ => return Err(StorageError::internal("invalid pending table status")),
                }
            }
        }
        store_change(
            attempt,
            RecordChange::Delete {
                key: record.key,
                expected: record.revision,
            },
        )
        .await?;
        Ok(true)
    }
    .await;
    settlement.complete(result)
}

pub struct LifecycleHandler(pub Arc<dyn crate::MaintenanceOperations>, pub Duration);

impl JobHandler for LifecycleHandler {
    fn execute<'a>(&'a self, context: ExecutionContext<'a>, _: &'a [u8]) -> HandlerFuture<'a> {
        let now = context.wall_now();
        storage_common::maintenance_continuation::defer_unavailable_turn(
            async move {
                if context.is_cancelled() {
                    return Ok(JobOutcome::Cancelled);
                }
                let advanced = self.0.advance_table_lifecycle().await?;
                Ok(JobOutcome::Continue {
                    not_before: context.wall_now().checked_add(if advanced {
                        Duration::ZERO
                    } else {
                        self.1
                    })?,
                    checkpoint: Vec::new().into(),
                })
            },
            now,
            self.1,
            Vec::new(),
        )
    }
}
