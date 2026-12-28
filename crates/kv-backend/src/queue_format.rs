//! Publish the queue format marker on a store without queue state.

use std::num::NonZeroU32;

use storage_types::{ReadProtection, StorageError, StorageResult};

use crate::{
    KvAttempt, KvMutation, KvRange,
    constants::{MESSAGE_READ_BYTES, QUEUE_STATE_PREFIX},
    range::prefix_upper_bound,
};

const FORMAT_KEY: &[u8] = b"\x7fq/format";
const CURRENT_FORMAT: &[u8] = b"3";

pub(crate) async fn initialize_format<A: KvAttempt>(native: &mut A) -> StorageResult<()> {
    if let Some(version) = native.get(FORMAT_KEY, ReadProtection::Conflict).await? {
        if version != CURRENT_FORMAT {
            return Err(StorageError::internal("unknown queue format version"));
        }
        return Ok(());
    }
    let end = prefix_upper_bound(QUEUE_STATE_PREFIX)
        .ok_or_else(|| StorageError::internal("queue state prefix has no upper bound"))?;
    let page = native
        .scan(
            KvRange {
                entry_bounds: None,
                begin: QUEUE_STATE_PREFIX.to_vec(),
                end,
                reverse: false,
                limit: NonZeroU32::MIN,
                max_bytes: MESSAGE_READ_BYTES,
            },
            ReadProtection::Conflict,
        )
        .await?;
    // Queue state without a marker was written by an unsupported format.
    if !page.entries.is_empty() {
        return Err(StorageError::internal("queue state has no format marker"));
    }
    native.stage(vec![KvMutation::PutUnchunked {
        key: FORMAT_KEY.to_vec(),
        value: CURRENT_FORMAT.to_vec(),
    }])
}
