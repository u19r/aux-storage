use bytes::Bytes;
use scheduled_bg_jobs::store::{RangeEntry, RangePage, RangeRequest, StoreCapabilities, StoreKey};

use crate::RawOrderedJobStoreError;

/// Budget the response and one logical lookahead row before the native read.
pub fn job_range_byte_budget(
    request: &RangeRequest,
    capabilities: StoreCapabilities,
) -> storage_types::StorageResult<usize> {
    request
        .byte_limit()
        .get()
        .checked_add(capabilities.max_value_bytes().get())
        .and_then(|bytes| bytes.checked_add(capabilities.max_key_bytes().get()))
        .ok_or_else(|| storage_types::AttemptFailure::CAPACITY.into())
}

/// Apply the portable ordered-page budget after a family decodes physical
/// rows. The first over-budget row is never exposed as a continuation key.
pub fn finish_range_page(
    request: &RangeRequest,
    rows: impl IntoIterator<Item = Result<RangeEntry, RawOrderedJobStoreError>>,
    mut more: bool,
) -> Result<RangePage, RawOrderedJobStoreError> {
    // SQL and KV map an already buffered page. Idle scheduler scans often
    // have no rows, and a full page can include one lookahead row.
    let rows = rows.into_iter();
    let limit = request.item_limit().get() as usize;
    let capacity = rows.size_hint().1.unwrap_or(limit).min(limit);
    let mut entries = storage_types::try_vec_with_capacity(capacity)
        .map_err(storage_types::StorageError::from)?;
    let byte_limit = request.byte_limit().get();
    let mut used_bytes = 0usize;
    for row in rows {
        let entry = row?;
        let entry_bytes = entry.key.as_bytes().len().saturating_add(entry.value.len());
        if entries.len() == limit || used_bytes.saturating_add(entry_bytes) > byte_limit {
            if entries.is_empty() {
                return Err(RawOrderedJobStoreError::Corrupt(
                    "scheduled job range byte limit",
                ));
            }
            more = true;
            break;
        }
        used_bytes += entry_bytes;
        entries.push(entry);
    }
    if more && entries.is_empty() {
        return Err(RawOrderedJobStoreError::Corrupt(
            "scheduled job range continuation",
        ));
    }
    let continuation = more
        .then(|| entries.last().map(|entry| entry.key.clone()))
        .flatten();
    RangePage::new(entries, continuation)
        .map_err(|_| RawOrderedJobStoreError::Corrupt("scheduled job range page"))
}

/// Check the common key and value shape after decoding a native range row.
pub fn decode_job_range_entry(
    key: Vec<u8>,
    value: Vec<u8>,
    max_value_bytes: usize,
) -> Result<RangeEntry, RawOrderedJobStoreError> {
    let key = StoreKey::try_from(key)
        .map_err(|_| RawOrderedJobStoreError::Corrupt("scheduled job range key"))?;
    if value.len() > max_value_bytes {
        return Err(RawOrderedJobStoreError::Corrupt(
            "scheduled job range value bytes",
        ));
    }
    Ok(RangeEntry {
        key,
        value: Bytes::from(value),
    })
}
