//! Periodic estimates are published together after a bounded walk of a table
//! and its active indexes. Item writes never update this record.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use infrastructure_provider::{
    batch::RecordBatch,
    limits::InfrastructureLimits,
    physical_attempt::PhysicalRecordAttempt,
    record::{
        ConditionalWriteResult, DurableRecord, DurableRecordKey, RecordAddress, RecordChange,
        RecordExpectation,
    },
};
use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome};
use serde::{Deserialize, Serialize};
use storage_types::{
    BoundTableInfo, GsiPhase, IndexName, ReadProtection, Revision, ScanTableRequest, StorageError,
    StorageResult, TableDescription, TableHistoryId, TableName, TimestampMillis,
};

use crate::{ItemReadAttempt, ListingAttempt, RangeReadPlan, RangeReadiness};

const PAGE_ROWS: u32 = 64;
const NAMESPACE: &str = "dynamo-table-statistics";

pub struct StatisticsPage {
    pub count: u32,
    pub bytes: u64,
    pub after: Option<String>,
}

pub(crate) async fn read_image_sizes<A: ItemReadAttempt + ?Sized>(
    attempt: &mut A,
    table: &BoundTableInfo,
    bound: &crate::BoundRangeReadPlan<'_>,
    page: &crate::BoundRangeReadPage<'_>,
) -> StorageResult<StatisticsPage> {
    let result = attempt
        .read_range_page(table, bound, page)
        .await?
        .finish()?;
    Ok(StatisticsPage {
        count: result.progress.evaluated_count,
        bytes: result.progress.evaluated_bytes,
        after: result.continuation,
    })
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Estimate {
    count: u64,
    bytes: u64,
}

#[derive(Clone, Serialize, Deserialize)]
struct Statistics {
    started: TimestampMillis,
    table: Estimate,
    indexes: Vec<(u16, Estimate)>,
}

/// The scheduler persists this after each successfully acknowledged page.
/// A schema revision change restarts just that table. A reused table name can
/// never publish estimates from the retired incarnation.
#[derive(Clone, Serialize, Deserialize)]
pub enum StatisticsCursor {
    NextTable(Option<TableName>),
    Page(TableStatisticsPass),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct TableStatisticsPass {
    name: TableName,
    history: TableHistoryId,
    revision: std::num::NonZeroU64,
    index_slot: Option<usize>,
    after: Option<String>,
    totals: Statistics,
}

fn key(id: TableHistoryId) -> StorageResult<DurableRecordKey> {
    RecordAddress {
        namespace: NAMESPACE.to_owned(),
        resource: id.as_ref().to_vec(),
        generation: 0,
        suffix: vec![],
    }
    .try_into()
}

fn limits() -> StorageResult<InfrastructureLimits> {
    InfrastructureLimits::try_new(
        NonZeroUsize::MIN.saturating_add(128 - 1),
        NonZeroUsize::MIN.saturating_add(4096 - 1),
        NonZeroUsize::MIN.saturating_add(4224 - 1),
        NonZeroUsize::MIN,
    )
}

async fn read_record(
    attempt: &mut impl PhysicalRecordAttempt,
    id: TableHistoryId,
    protection: ReadProtection,
) -> StorageResult<Option<DurableRecord>> {
    let records = attempt
        .load_records(&[key(id)?], protection, limits()?)
        .await?;
    let [record] = records
        .try_into()
        .map_err(|_| StorageError::internal("expected one table statistics observation"))?;
    Ok(record)
}

fn decode(record: &DurableRecord) -> StorageResult<Statistics> {
    serde_json::from_slice(&record.bytes)
        .map_err(|_| StorageError::internal("invalid stored table statistics"))
}

async fn apply(
    attempt: &mut impl PhysicalRecordAttempt,
    change: RecordChange,
) -> StorageResult<()> {
    let changes = [change];
    let batch = RecordBatch::try_new(&changes, limits()?)?;
    match attempt.store_records(&batch).await? {
        ConditionalWriteResult::Applied => Ok(()),
        _ => Err(StorageError::write_miss(
            "table_statistics",
            storage_types::MissExpectation::Revision,
        )),
    }
}

pub(crate) async fn remove(
    attempt: &mut impl PhysicalRecordAttempt,
    history: TableHistoryId,
) -> StorageResult<()> {
    if let Some(record) = read_record(attempt, history, ReadProtection::Conflict).await? {
        apply(
            attempt,
            RecordChange::Delete {
                key: record.key,
                expected: record.revision,
            },
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn describe(
    attempt: &mut impl PhysicalRecordAttempt,
    bound: &BoundTableInfo,
    description: &mut TableDescription,
) -> StorageResult<()> {
    let Some(record) = read_record(attempt, bound.history_id, ReadProtection::Snapshot).await?
    else {
        return Ok(());
    };
    let summary = decode(&record)?;
    description.item_count = summary.table.count;
    description.table_size_bytes = summary.table.bytes;
    for index in description
        .global_secondary_indexes
        .as_mut()
        .into_iter()
        .flatten()
    {
        let Some(binding) = bound
            .binding
            .gsis
            .iter()
            .find(|entry| entry.name == index.index_name)
        else {
            continue;
        };
        if let Some((_, estimate)) = summary
            .indexes
            .iter()
            .find(|(id, _)| *id == binding.index_id)
        {
            index.item_count = Some(
                estimate
                    .count
                    .try_into()
                    .map_err(|_| StorageError::internal("index item count overflow"))?,
            );
            index.index_size_bytes = Some(
                estimate
                    .bytes
                    .try_into()
                    .map_err(|_| StorageError::internal("index byte count overflow"))?,
            );
        }
    }
    Ok(())
}

async fn publish(
    attempt: &mut impl PhysicalRecordAttempt,
    pass: &TableStatisticsPass,
) -> StorageResult<()> {
    let previous = read_record(attempt, pass.history, ReadProtection::Conflict).await?;
    if let Some(record) = &previous
        && decode(record)?.started >= pass.totals.started
    {
        return Ok(());
    }
    let expected = previous.as_ref().map_or(RecordExpectation::Absent, |r| {
        RecordExpectation::Revision(r.revision)
    });
    let revision = previous
        .map(|r| r.revision.checked_next())
        .transpose()?
        .unwrap_or(Revision::INITIAL);
    let bytes = serde_json::to_vec(&pass.totals)
        .map_err(|_| StorageError::internal("could not encode table statistics"))?
        .into();
    apply(
        attempt,
        RecordChange::Store {
            expected,
            record: DurableRecord {
                key: key(pass.history)?,
                revision,
                bytes,
            },
        },
    )
    .await
}

pub(crate) async fn advance<A: ItemReadAttempt + ListingAttempt + PhysicalRecordAttempt>(
    attempt: &mut A,
    cursor: &StatisticsCursor,
    now: TimestampMillis,
) -> StorageResult<Option<StatisticsCursor>> {
    let name = match cursor {
        StatisticsCursor::NextTable(after) => {
            let page = attempt.list_name_page(after.as_ref(), 1).await?;
            let Some(name) = page.names.into_iter().next() else {
                return Ok(None);
            };
            if !crate::dynamo_list_tables::is_public_table_name(&name) {
                return Ok(Some(StatisticsCursor::NextTable(Some(name))));
            }
            name
        }
        StatisticsCursor::Page(pass) => pass.name.clone(),
    };
    let next_table = || Some(StatisticsCursor::NextTable(Some(name.clone())));
    let Some(stamp) = attempt.read_catalog_stamp(&name).await? else {
        return Ok(next_table());
    };
    let table = attempt.read_table_at_stamp(&name, stamp).await?;
    if table.require_data_readable().is_err() {
        return Ok(next_table());
    }
    let mut pass = match cursor {
        StatisticsCursor::Page(previous)
            if previous.history == stamp.history_id && previous.revision == stamp.revision =>
        {
            previous.clone()
        }
        _ => TableStatisticsPass {
            name: name.clone(),
            history: stamp.history_id,
            revision: stamp.revision,
            after: None,
            index_slot: None,
            totals: Statistics {
                started: now,
                table: Estimate::default(),
                indexes: table
                    .binding
                    .gsis
                    .iter()
                    .filter(|i| !i.name.is_ttl_index() && i.phase == GsiPhase::Active)
                    .map(|i| (i.index_id, Estimate::default()))
                    .collect(),
            },
        },
    };
    let index: Option<IndexName> = match pass.index_slot {
        None => None,
        Some(slot) => {
            let index = pass
                .totals
                .indexes
                .get(slot)
                .and_then(|(id, _)| table.binding.gsis.iter().find(|i| i.index_id == *id))
                .ok_or_else(|| StorageError::internal("invalid statistics index checkpoint"))?;
            Some(index.name.clone())
        }
    };
    let readiness = if index.is_some() {
        RangeReadiness::GsiPublished
    } else {
        RangeReadiness::BaseTable
    };
    let plan = RangeReadPlan::try_from_scan(ScanTableRequest {
        table_name: name.clone(),
        index_name: index,
        limit: Some(PAGE_ROWS),
        exclusive_start_key: pass.after.take(),
        consistent_read: false,
    })?;
    let bound = plan.bind(Arc::clone(&table.info), readiness)?;
    let page = attempt
        .read_statistics_page(&table, &bound, &bound.page(PAGE_ROWS)?)
        .await?;
    let estimate = match pass.index_slot {
        Some(slot) => &mut pass.totals.indexes[slot].1,
        None => &mut pass.totals.table,
    };
    let count = u64::from(page.count);
    estimate.count = estimate
        .count
        .checked_add(count)
        .ok_or_else(|| StorageError::internal("statistics item count overflow"))?;
    estimate.bytes = estimate
        .bytes
        .checked_add(page.bytes)
        .and_then(|b| b.checked_add(100 * count))
        .ok_or_else(|| StorageError::internal("statistics size overflow"))?;
    pass.after = page.after;
    if pass.after.is_none() {
        let slot = pass.index_slot.map_or(0, |i| i + 1);
        if slot >= pass.totals.indexes.len() {
            publish(attempt, &pass).await?;
            return Ok(next_table());
        }
        pass.index_slot = Some(slot);
    }
    Ok(Some(StatisticsCursor::Page(pass)))
}

pub struct StatisticsHandler(pub Arc<dyn crate::MaintenanceOperations>, pub Duration);

impl JobHandler for StatisticsHandler {
    fn execute<'a>(&'a self, context: ExecutionContext<'a>, _: &'a [u8]) -> HandlerFuture<'a> {
        let checkpoint = context.checkpoint().unwrap_or_default().to_vec();
        let now = context.wall_now();
        storage_common::maintenance_continuation::defer_unavailable_turn(
            async move {
                if context.is_cancelled() {
                    return Ok(JobOutcome::Cancelled);
                }
                let cursor = match context.checkpoint().filter(|v| !v.is_empty()) {
                    Some(bytes) => serde_json::from_slice(bytes).map_err(|_| {
                        StorageError::internal("invalid table statistics checkpoint")
                    })?,
                    None => StatisticsCursor::NextTable(None),
                };
                let next = self.0.advance_table_statistics(cursor).await?;
                let delay = if next.is_none() {
                    self.1
                } else {
                    Duration::ZERO
                };
                let checkpoint = next
                    .map(|c| serde_json::to_vec(&c))
                    .transpose()
                    .map_err(|_| StorageError::internal("invalid statistics cursor"))?
                    .unwrap_or_default();
                Ok(JobOutcome::Continue {
                    not_before: context.wall_now().checked_add(delay)?,
                    checkpoint: checkpoint.into(),
                })
            },
            now,
            self.1,
            checkpoint,
        )
    }
}
