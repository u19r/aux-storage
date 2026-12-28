//! Protected KV TTL index scan with a byte bound and stable continuation.

use std::num::NonZeroU32;

use storage_provider::{
    TtlIndexRead,
    maintenance::{EXPIRATION_SCAN_BYTES, ExpirationCandidateCursor, ExpirationIndexLocator},
};
use storage_types::{BoundTableInfo, StorageError, StorageResult};

use super::key_layout::{TtlIndexScope, decode_index_key, scan_begin, scan_end};
use crate::{KvAttempt, KvRange, ReadProtection};

pub(super) async fn read_expiration_index<A: KvAttempt>(
    attempt: &mut A,
    table: &BoundTableInfo,
    read: &TtlIndexRead,
) -> StorageResult<(Vec<ExpirationIndexLocator>, bool)> {
    // A table without a hidden TTL index has no rows to serve.
    let Some(scope) = TtlIndexScope::for_table(table)? else {
        return Ok((Vec::new(), false));
    };
    let cursor = read
        .cursor
        .as_ref()
        .map(ExpirationCandidateCursor::try_from)
        .transpose()?;
    let limit = NonZeroU32::new(read.limit.get() as u32 + 1)
        .ok_or_else(|| StorageError::internal("expiration page limit overflow"))?;
    let page = attempt
        .scan(
            KvRange::forward(
                scan_begin(scope, cursor)?,
                scan_end(scope, read.cutoff_seconds)?,
                limit,
                EXPIRATION_SCAN_BYTES,
            ),
            ReadProtection::Conflict,
        )
        .await?;
    let more = page.more;
    let mut rows = storage_types::try_vec_with_capacity(page.entries.len())?;
    for entry in page.entries {
        if !entry.value.is_empty() {
            return Err(StorageError::internal(
                "KV expiration index has invalid marker bytes",
            ));
        }
        rows.push(decode_index_key(scope, &entry.key)?);
    }
    Ok((rows, more))
}
