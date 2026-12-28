//! Resolve the next ordered page before reading larger payloads.

use std::num::NonZeroUsize;

use storage_types::{StorageError, StorageResult, StreamItemId, StreamName};
use stream_provider::{StreamReadRequest, StreamRowPage, StreamRowValue, decode_stream_item_row};

use super::{range::read_range_for_prefix, row::decode_stream_key};
use crate::{
    KvAttempt, KvValueAllowance, ReadProtection,
    constants::{STREAM_INLINE_BYTES, STREAM_ORDER_PREFIX, STREAM_PAGE_MAX_BODIES},
    stream_write::key_layout::{payload_prefix, stream_prefix},
};

pub(super) async fn read_stream_rows<A: KvAttempt>(
    attempt: &A,
    protection: ReadProtection,
    stream: &StreamName,
    request: &StreamReadRequest,
    through: Option<StreamItemId>,
) -> StorageResult<StreamRowPage> {
    let prefix = stream_prefix(STREAM_ORDER_PREFIX, stream)?;
    let Some((prefix, range)) = read_range_for_prefix(request, prefix, through)? else {
        return Ok(StreamRowPage::default());
    };
    let page = attempt
        .scan_unchunked(
            range,
            protection,
            NonZeroUsize::MIN.saturating_add(STREAM_INLINE_BYTES - 1),
        )
        .await?;
    let max_row = StreamRowValue::maximum_user_bytes();
    let mut budget = STREAM_PAGE_MAX_BODIES * max_row;
    let mut selected = Vec::new();
    let mut keys = Vec::new();
    let mut external_bytes = 0;
    let mut more = page.more;
    for entry in page.entries {
        if selected.len() == request.limit.get() as usize {
            more = true;
            break;
        }
        let id = decode_stream_key(&prefix, &entry.key)?;
        // An inline binary row always has a header longer than five bytes.
        let (length, inline) = if let [bucket, a, b, c, d] = entry.value.as_slice() {
            let n = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
            if n <= STREAM_INLINE_BYTES || n > max_row {
                return Err(StorageError::internal("invalid stream payload length"));
            }
            if n > budget {
                more = true;
                break;
            }
            let mut key = payload_prefix(stream, *bucket)?;
            key.extend_from_slice(id.as_bytes());
            keys.push(key);
            external_bytes += n;
            (n, None)
        } else {
            if entry.value.len() > budget {
                more = true;
                break;
            }
            (entry.value.len(), Some(entry.value))
        };
        budget -= length;
        selected.push((id, length, inline));
    }
    let values = if keys.is_empty() {
        Vec::new()
    } else {
        attempt
            .get_batch_admitted(
                keys,
                protection,
                KvValueAllowance::new(max_row, external_bytes),
            )
            .await?
    };
    let mut values = values.into_iter();
    StreamRowPage::decode(selected, more, |(id, length, inline)| {
        let bytes = inline
            .or_else(|| values.next().flatten())
            .filter(|row| row.len() == length)
            .ok_or_else(|| StorageError::internal("missing or inconsistent stream payload"))?;
        decode_stream_item_row(stream, id, &bytes)
    })
}
