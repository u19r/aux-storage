//! Ordered retention versions, decreasing cutoffs, and an age index.

use std::num::NonZeroU32;

use queue_provider::{QueueIncarnation, QueueRetentionChange};
use storage_types::{
    Exact, ReadProtection, StorageError, StorageResult, TimestampMillis, storage_serde,
};

use crate::{KvAttempt, KvMutation, KvRange, constants::CATALOG_BYTES, range::prefix_upper_bound};

const VERSION_PREFIX: &[u8] = b"\x7fq/rv/";
const CUTOFF_PREFIX: &[u8] = b"\x7fq/rc/";
const AGE_PREFIX: &[u8] = b"\x7fq/ra/";

pub(crate) async fn read_changes<A: KvAttempt>(
    native: &A,
    incarnation: QueueIncarnation,
    versions: Vec<u64>,
) -> StorageResult<Exact<Option<QueueRetentionChange>>> {
    let prefix = [VERSION_PREFIX, incarnation.as_bytes()].concat();
    let end = upper(&prefix)?;
    let ranges = versions
        .into_iter()
        .map(|version| {
            let mut begin = version_key(incarnation, version);
            begin.push(0);
            KvRange {
                entry_bounds: None,
                begin,
                end: end.clone(),
                reverse: false,
                limit: NonZeroU32::MIN,
                max_bytes: CATALOG_BYTES,
            }
        })
        .collect();
    native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?
        .try_map(|page| {
            page.entries
                .into_iter()
                .next()
                .map(|entry| storage_serde::from_bytes(&entry.value))
                .transpose()
        })
}

pub(crate) async fn store_change<A: KvAttempt>(
    native: &mut A,
    change: QueueRetentionChange,
) -> StorageResult<()> {
    let cutoff_prefix = [CUTOFF_PREFIX, change.incarnation.as_bytes()].concat();
    let cutoff_end = upper(
        &[
            cutoff_prefix.as_slice(),
            &crate::range::ordered_timestamp(change.expired_through),
        ]
        .concat(),
    )?;
    let page = native
        .scan(
            KvRange {
                entry_bounds: None,
                begin: cutoff_prefix.clone(),
                end: cutoff_end.clone(),
                reverse: true,
                limit: NonZeroU32::MIN,
                max_bytes: CATALOG_BYTES,
            },
            ReadProtection::Conflict,
        )
        .await?;
    let mut mutations = Vec::new();
    if let Some(entry) = page.entries.into_iter().next() {
        let dominated: QueueRetentionChange = storage_serde::from_bytes(&entry.value)?;
        mutations.push(KvMutation::ClearPhysicalRange {
            begin: version_key(change.incarnation, dominated.version),
            end: upper(&[VERSION_PREFIX, change.incarnation.as_bytes()].concat())?,
        });
        mutations.push(KvMutation::ClearPhysicalRange {
            begin: cutoff_prefix,
            end: cutoff_end,
        });
    }
    let value = storage_serde::to_bytes(&change)?;
    for key in [
        version_key(change.incarnation, change.version),
        cutoff_key(&change),
        age_key(&change),
    ] {
        mutations.push(KvMutation::PutUnchunked {
            key,
            value: value.clone(),
        });
    }
    native.stage(mutations)
}

pub(crate) async fn read_expired<A: KvAttempt>(
    native: &mut A,
    before: TimestampMillis,
    limit: NonZeroU32,
) -> StorageResult<Vec<QueueRetentionChange>> {
    let end = upper(&[AGE_PREFIX, &crate::range::ordered_timestamp(before)].concat())?;
    let page = native
        .scan(
            KvRange {
                entry_bounds: None,
                begin: AGE_PREFIX.to_vec(),
                end,
                reverse: false,
                limit,
                max_bytes: CATALOG_BYTES,
            },
            ReadProtection::Conflict,
        )
        .await?;
    page.entries
        .into_iter()
        .map(|entry| storage_serde::from_bytes(&entry.value))
        .collect()
}

pub(crate) async fn delete_changes<A: KvAttempt>(
    native: &mut A,
    changes: Vec<QueueRetentionChange>,
) -> StorageResult<()> {
    native.stage(
        changes
            .into_iter()
            .flat_map(|change| {
                [
                    version_key(change.incarnation, change.version),
                    cutoff_key(&change),
                    age_key(&change),
                ]
                .map(|key| KvMutation::DeleteUnchunked { key })
            })
            .collect(),
    )
}

fn version_key(incarnation: QueueIncarnation, version: u64) -> Vec<u8> {
    [
        VERSION_PREFIX,
        incarnation.as_bytes(),
        &version.to_be_bytes(),
    ]
    .concat()
}
fn cutoff_key(change: &QueueRetentionChange) -> Vec<u8> {
    [
        CUTOFF_PREFIX,
        change.incarnation.as_bytes(),
        &crate::range::ordered_timestamp(change.expired_through),
        &change.version.to_be_bytes(),
    ]
    .concat()
}
fn age_key(change: &QueueRetentionChange) -> Vec<u8> {
    [
        AGE_PREFIX,
        &crate::range::ordered_timestamp(change.changed_at),
        change.incarnation.as_bytes(),
        &change.version.to_be_bytes(),
    ]
    .concat()
}
fn upper(prefix: &[u8]) -> StorageResult<Vec<u8>> {
    prefix_upper_bound(prefix)
        .ok_or_else(|| StorageError::internal("queue retention prefix has no upper bound"))
}
