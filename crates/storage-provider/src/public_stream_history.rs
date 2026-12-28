//! One durable public stream identity and its generation's history bounds.
use std::num::NonZeroUsize;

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
use serde::{Deserialize, Serialize};
use storage_types::{
    BoundTableInfo, ReadProtection, Revision, StorageError, StorageResult, StoredTableInfo,
    SystemStreamPosition, TableHistoryId, TimestampMillis,
};

/// One record for each stream generation, addressed by its ARN.
pub const DESCRIPTORS: &str = "dynamo-public-stream";
/// Closed streams of customer tables in listing order. The catalog's stream
/// index lists the open ones, and an internal table's stream has no row.
const LISTING: &str = "dynamo-public-stream-list";
const EXPIRY: &str = "dynamo-public-stream-expiry";
const HOLDS: &str = "dynamo-public-stream-hold";
pub(crate) const DAY_MILLIS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Clone, Serialize, Deserialize)]
pub struct PublicStreamHistory {
    pub(crate) history: TableHistoryId,
    pub(crate) table: StoredTableInfo,
    pub(crate) starts: Vec<SystemStreamPosition>,
    pub(crate) closed: Option<ClosedStreamHistory>,
}

/// Every published sequence number carries this numeric prefix, so a client
/// can request one before a stream's first position even when the backend's
/// native counter starts at zero.
pub(crate) const PUBLIC_SEQUENCE_BASE: u128 = 1 << 96;

pub(crate) fn encode_sequence(sequence: storage_types::TableStreamSequence) -> String {
    format!("{:040}", PUBLIC_SEQUENCE_BASE + sequence.number())
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ClosedStreamHistory {
    pub at: TimestampMillis,
    pub retention: crate::StreamTrimState,
    pub lanes: Vec<ClosedStreamLane>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ClosedStreamLane {
    pub origin: SystemStreamPosition,
    pub through: SystemStreamPosition,
    pub parent: Option<String>,
}

impl PublicStreamHistory {
    pub(crate) fn bound(&self) -> BoundTableInfo {
        BoundTableInfo {
            history_id: self.history,
            info: std::sync::Arc::new(self.table.clone()),
            binding: Default::default(),
        }
    }
    pub(crate) fn arn(&self) -> StorageResult<String> {
        let table = self.bound();
        Ok(storage_types::stream_identity(
            &table.info.table_name,
            table
                .stream_identity()
                .ok_or_else(|| StorageError::internal("public stream has no identity"))?,
        )
        .0)
    }
    /// The highest position order a stored descriptor names, or zero. A
    /// restored Postgres clock must continue above it.
    pub fn highest_order(descriptor: &[u8]) -> StorageResult<u64> {
        let stream: Self = serde_json::from_slice(descriptor)
            .map_err(|_| StorageError::internal("invalid public stream descriptor"))?;
        let (lanes, retired) = match &stream.closed {
            Some(closed) => (
                closed.lanes.as_slice(),
                closed.retention.frontier.highest_order()?,
            ),
            None => (&[][..], 0),
        };
        stream
            .starts
            .iter()
            .chain(lanes.iter().flat_map(|lane| [&lane.origin, &lane.through]))
            .try_fold(retired, |high, position| {
                let order = position
                    .offset()
                    .order()
                    .map_err(|_| StorageError::internal("invalid public stream position"))?;
                Ok(high.max(order))
            })
    }
    pub(crate) fn expired(&self, now: TimestampMillis) -> bool {
        self.closed
            .as_ref()
            .is_some_and(|closed| now >= closed.at + DAY_MILLIS)
    }
}

fn limits() -> StorageResult<InfrastructureLimits> {
    InfrastructureLimits::try_new(
        NonZeroUsize::MIN.saturating_add(1024 - 1),
        NonZeroUsize::MIN.saturating_add(1_048_576 - 1),
        NonZeroUsize::MIN.saturating_add(16_777_216 - 1),
        NonZeroUsize::MIN.saturating_add(128 - 1),
    )
}
fn key(namespace: &str, resource: &[u8], suffix: Vec<u8>) -> StorageResult<DurableRecordKey> {
    RecordAddress {
        namespace: namespace.into(),
        resource: resource.to_vec(),
        generation: 0,
        suffix,
    }
    .try_into()
}
fn descriptor_key(arn: &str) -> StorageResult<DurableRecordKey> {
    key(DESCRIPTORS, arn.as_bytes(), vec![])
}
fn listing_suffix(stream: &PublicStreamHistory) -> StorageResult<Vec<u8>> {
    let mut suffix = stream.table.table_name.as_ref().as_bytes().to_vec();
    suffix.push(0);
    suffix.extend_from_slice(stream.arn()?.as_bytes());
    Ok(suffix)
}
fn expiry_suffix(stream: &PublicStreamHistory) -> StorageResult<Vec<u8>> {
    let until = stream
        .closed
        .as_ref()
        .ok_or_else(|| StorageError::internal("open stream expiry"))?
        .at
        + DAY_MILLIS;
    let mut suffix = (until.timestamp_millis() as u64 ^ (1_u64 << 63))
        .to_be_bytes()
        .to_vec();
    suffix.extend_from_slice(stream.arn()?.as_bytes());
    Ok(suffix)
}
async fn load(
    attempt: &mut (impl PhysicalRecordAttempt + ?Sized),
    key: DurableRecordKey,
    protection: ReadProtection,
) -> StorageResult<Option<DurableRecord>> {
    let mut rows = attempt.load_records(&[key], protection, limits()?).await?;
    if rows.len() != 1 {
        return Err(StorageError::internal(
            "public stream observation count differs",
        ));
    }
    Ok(rows.pop().flatten())
}
fn decode(record: &DurableRecord) -> StorageResult<PublicStreamHistory> {
    serde_json::from_slice(&record.bytes)
        .map_err(|_| StorageError::internal("invalid public stream descriptor"))
}
async fn apply(
    attempt: &mut (impl PhysicalRecordAttempt + ?Sized),
    changes: &[RecordChange],
) -> StorageResult<()> {
    match attempt
        .store_records(&RecordBatch::try_new(changes, limits()?)?)
        .await?
    {
        ConditionalWriteResult::Applied => Ok(()),
        _ => Err(StorageError::write_miss(
            "public_stream",
            storage_types::MissExpectation::Revision,
        )),
    }
}
fn store(
    key: DurableRecordKey,
    bytes: std::sync::Arc<[u8]>,
    previous: Option<&DurableRecord>,
) -> StorageResult<RecordChange> {
    Ok(RecordChange::Store {
        expected: previous.map_or(RecordExpectation::Absent, |record| {
            RecordExpectation::Revision(record.revision)
        }),
        record: DurableRecord {
            key,
            revision: previous.map_or(Ok(Revision::INITIAL), |r| r.revision.checked_next())?,
            bytes,
        },
    })
}
pub(crate) async fn find(
    attempt: &mut impl PhysicalRecordAttempt,
    arn: &str,
    now: TimestampMillis,
) -> StorageResult<Option<PublicStreamHistory>> {
    load(attempt, descriptor_key(arn)?, ReadProtection::Snapshot)
        .await?
        .as_ref()
        .map(decode)
        .transpose()
        .map(|stream| stream.filter(|stream| !stream.expired(now)))
}

pub(crate) async fn enable(
    attempt: &mut (impl PhysicalRecordAttempt + ?Sized),
    table: &BoundTableInfo,
    starts: Vec<SystemStreamPosition>,
) -> StorageResult<()> {
    if !table.info.has_enabled_stream() {
        return Ok(());
    }
    let stream = PublicStreamHistory {
        history: table.history_id,
        table: (*table.info).clone(),
        starts,
        closed: None,
    };
    let bytes: std::sync::Arc<[u8]> = serde_json::to_vec(&stream)?.into();
    apply(
        attempt,
        &[store(descriptor_key(&stream.arn()?)?, bytes, None)?],
    )
    .await
}

pub(crate) async fn close(
    attempt: &mut (impl PhysicalRecordAttempt + ?Sized),
    table: &BoundTableInfo,
    now: TimestampMillis,
    source: &stream_provider::SystemStreamHistory,
    retention: crate::StreamTrimState,
) -> StorageResult<()> {
    if !table.info.has_enabled_stream() {
        return Ok(());
    }
    let arn = storage_types::stream_identity(
        &table.info.table_name,
        table
            .stream_identity()
            .ok_or_else(|| StorageError::internal("enabled stream has no identity"))?,
    )
    .0;
    let previous = load(attempt, descriptor_key(&arn)?, ReadProtection::Conflict)
        .await?
        .ok_or_else(|| StorageError::internal("enabled stream has no descriptor"))?;
    let mut stream = decode(&previous)?;
    if stream.closed.is_some() {
        return Ok(());
    }
    let origins = source
        .retirement_origins()
        .map_err(|_| StorageError::internal("invalid stream origins"))?;
    let bounds = source
        .retirement_boundaries()
        .map_err(|_| StorageError::internal("invalid stream bounds"))?;
    let lanes = origins
        .into_iter()
        .zip(bounds)
        .map(|(origin, through)| {
            let lineage = source
                .as_ref()
                .lineage(origin.lineage_id())
                .ok_or_else(|| StorageError::internal("stream lineage missing"))?;
            Ok(ClosedStreamLane {
                origin,
                through,
                parent: lineage.parent_lineage_id().map(ToString::to_string),
            })
        })
        .collect::<StorageResult<Vec<_>>>()?;
    stream.closed = Some(ClosedStreamHistory {
        at: now,
        retention,
        lanes,
    });
    let bytes: std::sync::Arc<[u8]> = serde_json::to_vec(&stream)?.into();
    let hold_key = key(HOLDS, table.history_id.as_ref(), vec![])?;
    let hold = load(attempt, hold_key.clone(), ReadProtection::Conflict).await?;
    let until = now + DAY_MILLIS;
    let previous_until = hold
        .as_ref()
        .map(|r| serde_json::from_slice::<TimestampMillis>(&r.bytes))
        .transpose()
        .map_err(|_| StorageError::internal("invalid public stream hold"))?;
    let hold_bytes =
        serde_json::to_vec(&previous_until.map_or(until, |previous| previous.max(until)))?.into();
    let mut changes = vec![
        store(descriptor_key(&arn)?, bytes.clone(), Some(&previous))?,
        store(
            key(EXPIRY, b"all", expiry_suffix(&stream)?)?,
            bytes.clone(),
            None,
        )?,
        store(hold_key, hold_bytes, hold.as_ref())?,
    ];
    if crate::dynamo_list_tables::is_public_table_name(&table.info.table_name) {
        changes.push(store(
            key(LISTING, b"all", listing_suffix(&stream)?)?,
            bytes,
            None,
        )?);
    }
    apply(attempt, &changes).await
}

/// Whether a closed public stream still holds each of `histories`, in order.
/// One read covers them all, and expired holds are removed. `histories` must
/// be distinct and at most `limits` long.
pub(crate) async fn held(
    attempt: &mut impl PhysicalRecordAttempt,
    histories: &[TableHistoryId],
    now: TimestampMillis,
) -> StorageResult<storage_types::Exact<bool>> {
    let keys = histories
        .iter()
        .map(|history| key(HOLDS, history.as_ref(), vec![]))
        .collect::<StorageResult<Vec<_>>>()?;
    let rows = attempt
        .load_records(&keys, ReadProtection::Conflict, limits()?)
        .await?;
    let mut held = Vec::with_capacity(rows.len());
    let mut expired = Vec::new();
    for row in rows {
        let Some(row) = row else {
            held.push(false);
            continue;
        };
        let until: TimestampMillis = serde_json::from_slice(&row.bytes)
            .map_err(|_| StorageError::internal("invalid public stream hold"))?;
        held.push(until > now);
        if until <= now {
            expired.push(RecordChange::Delete {
                key: row.key,
                expected: row.revision,
            });
        }
    }
    let held = storage_types::Exact::try_new(histories.len(), held)?;
    if !expired.is_empty() {
        apply(attempt, &expired).await?;
    }
    Ok(held)
}

pub(crate) async fn cursor_exists(
    attempt: &mut impl PhysicalRecordAttempt,
    arn: &str,
) -> StorageResult<bool> {
    Ok(
        load(attempt, descriptor_key(arn)?, ReadProtection::Snapshot)
            .await?
            .is_some(),
    )
}

/// Closed streams after a cursor, and the last row consumed when more remain:
/// an expired row still advances the listing.
pub(crate) async fn closed_page(
    attempt: &mut impl PhysicalRecordAttempt,
    after: Option<&str>,
    name: Option<&storage_types::TableName>,
    limit: usize,
    now: TimestampMillis,
) -> StorageResult<storage_types::ListStreamsResponse> {
    let (first, last) = if let Some(name) = name {
        let prefix = name.as_ref().as_bytes();
        ([prefix, &[0]].concat(), [prefix, &[1]].concat())
    } else {
        (Vec::new(), vec![255])
    };
    let after = if let Some(arn) = after {
        let mut suffix = storage_types::stream_arn_table_name(arn)?
            .as_ref()
            .as_bytes()
            .to_vec();
        suffix.push(0);
        suffix.extend_from_slice(arn.as_bytes());
        Some(key(LISTING, b"all", suffix)?)
    } else {
        None
    };
    let request = RecordPageRequest {
        range: BoundedRecordRange::try_new(
            key(LISTING, b"all", first)?,
            key(LISTING, b"all", last)?,
            NonZeroUsize::MIN.saturating_add(limit),
        )?,
        after,
        max_bytes: NonZeroUsize::MIN.saturating_add(4_194_304 - 1),
        protection: ReadProtection::Snapshot,
    };
    let page = attempt.scan_records(request, limits()?).await?;
    let more = page.continuation.is_some() || page.records.len() > limit;
    let mut streams = Vec::new();
    let mut last_consumed = None;
    for record in page.records.into_iter().take(limit) {
        let stream = decode(&record)?;
        let bound = stream.bound();
        let (stream_arn, stream_label) = storage_types::stream_identity(
            &bound.info.table_name,
            bound
                .stream_identity()
                .ok_or_else(|| StorageError::internal("public stream has no identity"))?,
        );
        last_consumed = Some(stream_arn.clone());
        if !stream.expired(now) {
            streams.push(storage_types::StreamDescriptor {
                stream_arn,
                stream_label,
                table_name: bound.info.table_name.clone(),
            });
        }
    }
    Ok(storage_types::ListStreamsResponse {
        streams,
        last_evaluated_stream_arn: if more { last_consumed } else { None },
    })
}

pub(crate) async fn expire(
    attempt: &mut impl PhysicalRecordAttempt,
    now: TimestampMillis,
) -> StorageResult<()> {
    let mut last = (now.timestamp_millis() as u64 ^ (1_u64 << 63))
        .to_be_bytes()
        .to_vec();
    last.push(255);
    let request = RecordPageRequest {
        range: BoundedRecordRange::try_new(
            key(EXPIRY, b"all", vec![])?,
            key(EXPIRY, b"all", last)?,
            NonZeroUsize::MIN.saturating_add(16 - 1),
        )?,
        after: None,
        max_bytes: NonZeroUsize::MIN.saturating_add(4_194_304 - 1),
        protection: ReadProtection::Conflict,
    };
    let page = attempt.scan_records(request, limits()?).await?;
    let mut keys = std::collections::BTreeSet::new();
    let mut changes = Vec::new();
    for row in page.records {
        let stream = decode(&row)?;
        keys.insert(descriptor_key(&stream.arn()?)?);
        keys.insert(key(LISTING, b"all", listing_suffix(&stream)?)?);
        keys.insert(key(HOLDS, stream.history.as_ref(), vec![])?);
        changes.push(RecordChange::Delete {
            key: row.key,
            expected: row.revision,
        });
    }
    if !keys.is_empty() {
        let keys = keys.into_iter().collect::<Vec<_>>();
        let records = attempt
            .load_records(&keys, ReadProtection::Conflict, limits()?)
            .await?;
        if records.len() != keys.len() {
            return Err(StorageError::internal(
                "stream expiry observation count differs",
            ));
        }
        for record in records.into_iter().flatten() {
            if record.key.as_ref().namespace == HOLDS {
                let until: TimestampMillis = serde_json::from_slice(&record.bytes)
                    .map_err(|_| StorageError::internal("invalid public stream hold"))?;
                if until > now {
                    continue;
                }
            }
            changes.push(RecordChange::Delete {
                key: record.key,
                expected: record.revision,
            });
        }
    }
    if !changes.is_empty() {
        apply(attempt, &changes).await?
    }
    Ok(())
}

pub(crate) async fn reclaim_cursor(
    attempt: &mut impl PhysicalRecordAttempt,
) -> StorageResult<Option<TableHistoryId>> {
    load(
        attempt,
        key("dynamo-reclaim-cursor", b"all", vec![])?,
        ReadProtection::Conflict,
    )
    .await?
    .map(|row| {
        serde_json::from_slice(&row.bytes)
            .map_err(|_| StorageError::internal("invalid table reclaim cursor"))
    })
    .transpose()
}
pub(crate) async fn save_reclaim_cursor(
    attempt: &mut impl PhysicalRecordAttempt,
    history: TableHistoryId,
) -> StorageResult<()> {
    let key = key("dynamo-reclaim-cursor", b"all", vec![])?;
    let previous = load(attempt, key.clone(), ReadProtection::Conflict).await?;
    apply(
        attempt,
        &[store(
            key,
            serde_json::to_vec(&history)?.into(),
            previous.as_ref(),
        )?],
    )
    .await
}
