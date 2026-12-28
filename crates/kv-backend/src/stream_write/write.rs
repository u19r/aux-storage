//! Physical stream rows staged on the caller's native KV write attempt.

use storage_types::{StorageError, StorageResult};
use stream_provider::{StreamAppendAllocation, StreamItem, StreamRowValue};

use super::key_layout::{item_row_key, item_row_prefix, payload_prefix, record_key, stream_prefix};
use crate::{
    KvAttempt, KvMutation,
    constants::{STREAM_INLINE_BYTES, STREAM_ORDER_PREFIX},
};

/// The ordered key supplies the ID for every row. Large keyed bodies use
/// a hash prefix so they do not all land at the moving end of that range.
pub(crate) async fn append_stream_row<A: KvAttempt>(
    attempt: &mut A,
    row: StreamRowValue,
) -> StorageResult<StreamAppendAllocation> {
    let stream = row
        .stream_name()
        .ok_or_else(|| StorageError::internal("stream append has no stream name"))?;
    let encoded = row.to_bytes()?;
    let mut writes = Vec::with_capacity(3);
    let placement = match row.bucket() {
        None => {
            writes.push((item_row_prefix(stream)?, encoded));
            super::expiry::Placement::Single
        }
        Some(bucket) => {
            let index = stream_prefix(STREAM_ORDER_PREFIX, stream)?;
            if encoded.len() <= STREAM_INLINE_BYTES {
                writes.push((index, encoded));
                super::expiry::Placement::Inline
            } else {
                let size = u32::try_from(encoded.len())
                    .map_err(|_| StorageError::internal("oversized stream payload"))?;
                let mut route = vec![bucket];
                route.extend_from_slice(&size.to_be_bytes());
                writes.push((index, route));
                writes.push((payload_prefix(stream, bucket)?, encoded));
                super::expiry::Placement::External(bucket)
            }
        }
    };
    if let Some(due) = row.expires_at() {
        writes.push(placement.marker(stream, due)?);
    }

    if attempt.backend_engine() == storage_common::diagnostics::NativeEngine::FoundationDb {
        let suffix = [0, 0];
        attempt.stage_versionstamped_puts(
            writes
                .into_iter()
                .map(|(prefix, value)| (prefix, suffix, value))
                .collect(),
        )?;
        Ok(StreamAppendAllocation::Versionstamped(suffix))
    } else {
        let id = super::counter::allocate_stream_item_id(attempt, stream).await?;
        attempt.stage(
            writes
                .into_iter()
                .map(|(mut key, value)| {
                    key.extend_from_slice(id.as_bytes());
                    KvMutation::Put { key, value }
                })
                .collect(),
        )?;
        Ok(StreamAppendAllocation::AttemptAllocated(id))
    }
}

pub(crate) fn store_user_item<A: KvAttempt>(attempt: &mut A, row: StreamItem) -> StorageResult<()> {
    let key = item_row_key(&row)?;
    attempt.stage(vec![KvMutation::Put {
        key,
        value: StreamRowValue::from(row).to_bytes()?,
    }])
}

pub(crate) fn dynamo_stream_mutations(
    (history_id, position): (
        storage_types::TableHistoryId,
        &storage_types::SystemStreamPosition,
    ),
    created_at: storage_types::TimestampMillis,
    value: Vec<u8>,
) -> StorageResult<Vec<KvMutation>> {
    let reference = super::record::FeedReference::encode(history_id, created_at, &value)?;
    Ok(vec![
        KvMutation::Put {
            key: super::key_layout::entry_key(history_id, position)?,
            value,
        },
        KvMutation::Put {
            key: record_key(position)?,
            value: reference,
        },
    ])
}

pub(crate) fn stage_commit_ordered_dynamo<A: KvAttempt>(
    attempt: &mut A,
    (history_id, position): (
        storage_types::TableHistoryId,
        &storage_types::SystemStreamPosition,
    ),
    created_at: storage_types::TimestampMillis,
    value: Vec<u8>,
) -> StorageResult<()> {
    let stamp = position
        .offset()
        .versionstamp()
        .ok_or_else(|| StorageError::internal("Missing pending native position"))?;
    let ordinal = [stamp[10], stamp[11]];
    let reference = super::record::FeedReference::encode(history_id, created_at, &value)?;
    attempt.stage_versionstamped_puts(vec![
        (
            super::key_layout::entry_prefix(history_id, position)?,
            ordinal,
            value,
        ),
        (
            super::key_layout::record_prefix(position),
            ordinal,
            reference,
        ),
    ])
}
