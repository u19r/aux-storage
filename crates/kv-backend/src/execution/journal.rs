//! Adjacent immutable journal entries in one commit share a physical value.
//! Keying by the last position lets a read start inside a group without a
//! reverse lookup. A zero chunk count distinguishes groups from single values.
use std::{
    num::{NonZeroU32, NonZeroUsize},
    vec::IntoIter,
};

use bytes::Bytes;
use execution_provider::{
    constants::{CLAIM_JOURNAL_BYTES, VALUE_CHUNK_BYTES},
    execution_address::ExecutionAddress,
    execution_id::PendingId,
    execution_port::{ExecutionKey, ExecutionPart, ExecutionWrite},
};
use storage_types::{ReadProtection, StorageError, StorageResult};

use super::{chunking::join_values, key_layout::record_key};
use crate::{KvMutation, NativeRead, range::KvRangePage};

// These are physical format limits. Changing the command batch size must
// never make an existing group unreadable.
pub(super) const GROUP_LIMIT: u32 = 64;
pub(super) const GROUP_BYTES: usize = 32 * 1024;
const _: () = assert!(GROUP_BYTES <= VALUE_CHUNK_BYTES / 2 && GROUP_BYTES <= u16::MAX as usize);

fn invalid() -> StorageError {
    StorageError::internal("invalid execution journal")
}

pub(super) fn pack(
    first: &ExecutionWrite,
    rest: &mut IntoIter<ExecutionWrite>,
) -> StorageResult<Option<KvMutation>> {
    let ExecutionWrite::Put(
        ExecutionKey::Invocation(ns, PendingId::Known(id), ExecutionPart::Journal(from)),
        first_value,
    ) = first
    else {
        return Ok(None);
    };
    if *from == 0 || first_value.len() + 6 > GROUP_BYTES {
        return Ok(None);
    }
    let address = ExecutionAddress {
        namespace: *ns,
        id: *id,
    };
    let mut size = 4 + 2 + first_value.len();
    let mut count = 1u32;
    for write in rest.as_slice().iter().take(GROUP_LIMIT as usize - 1) {
        let ExecutionWrite::Put(
            ExecutionKey::Invocation(
                next_ns,
                PendingId::Known(next_id),
                ExecutionPart::Journal(position),
            ),
            value,
        ) = write
        else {
            break;
        };
        if ns != next_ns
            || id != next_id
            || from.checked_add(count) != Some(*position)
            || size + 2 + value.len() > GROUP_BYTES
        {
            break;
        }
        size += 2 + value.len();
        count += 1;
    }
    if count == 1 {
        return Ok(None);
    }
    let key = record_key(&address.key(ExecutionPart::Journal(from + (count - 1))))?;
    let mut value = Vec::with_capacity(size);
    value.extend_from_slice(&[0, 0]);
    value.extend_from_slice(&(count as u16).to_be_bytes());
    let mut append = |frame: &Bytes| {
        value.extend_from_slice(&(frame.len() as u16).to_be_bytes());
        value.extend_from_slice(frame);
    };
    append(first_value);
    for write in rest.take(count as usize - 1) {
        let ExecutionWrite::Put(_, frame) = write else {
            unreachable!()
        };
        append(&frame);
    }
    Ok(Some(KvMutation::PutUnchunked { key, value }))
}

pub(super) fn request(
    address: ExecutionAddress,
    from: u32,
    limit: u32,
    bytes: usize,
    protection: ReadProtection,
) -> StorageResult<NativeRead> {
    let key = |index| record_key(&address.key(ExecutionPart::Journal(index)));
    let begin = key(from)?;
    let end = match from
        .checked_add(limit)
        .and_then(|v| v.checked_add(GROUP_LIMIT - 1))
    {
        Some(end) => key(end)?,
        None => crate::range::prefix_upper_bound(&begin[..begin.len() - 4]).ok_or_else(invalid)?,
    };
    Ok(NativeRead::Range {
        range: begin..end,
        limit: NonZeroU32::new(65_536).ok_or_else(invalid)?,
        // Leave room for both boundary groups, continuation keys and headers.
        byte_limit: NonZeroUsize::new(bytes + 2 * VALUE_CHUNK_BYTES).ok_or_else(invalid)?,
        protection,
    })
}

fn number(data: &[u8]) -> StorageResult<usize> {
    let bytes = data.first_chunk::<2>().ok_or_else(invalid)?;
    Ok(usize::from(u16::from_be_bytes(*bytes)))
}

pub(super) fn read(
    page: KvRangePage,
    from: u32,
    limit: u32,
    paged: bool,
) -> StorageResult<Vec<Bytes>> {
    let mut rows = page.entries.into_iter();
    let mut values = Vec::new();
    let mut total = 0;
    let mut push = |values: &mut Vec<Bytes>, value: Bytes| {
        total += value.len();
        if paged && !values.is_empty() && total > CLAIM_JOURNAL_BYTES {
            return false;
        }
        values.push(value);
        true
    };
    while values.len() < limit as usize {
        let Some(head) = rows.next() else {
            if page.more && (!paged || values.is_empty()) {
                return Err(invalid());
            }
            break;
        };
        let expected = from.checked_add(values.len() as u32).ok_or_else(invalid)?;
        let last = u32::from_be_bytes(
            head.key
                .get(31..)
                .and_then(|v| v.try_into().ok())
                .ok_or_else(invalid)?,
        );
        let chunks = number(&head.value)?;
        if chunks == 0 {
            let count = number(&head.value[2..])? as u32;
            if !(2..=GROUP_LIMIT).contains(&count) || head.value.len() > GROUP_BYTES {
                return Err(invalid());
            }
            let first = last.checked_sub(count - 1).ok_or_else(invalid)?;
            if first == 0
                || first > expected
                || last < expected
                || (!values.is_empty() && first != expected)
            {
                return Err(invalid());
            }
            let mut data = Bytes::from(head.value).slice(4..);
            for pos in first..=last {
                let len = number(&data)?;
                if len + 2 > data.len() {
                    return Err(invalid());
                }
                let frame = data.split_to(2 + len).slice(2..);
                if pos >= expected && values.len() < limit as usize && !push(&mut values, frame) {
                    return Ok(values);
                }
            }
            if !data.is_empty() {
                return Err(invalid());
            }
        } else {
            if last != expected {
                return Err(invalid());
            }
            if chunks > rows.len() + 1 {
                if paged && page.more && !values.is_empty() {
                    break;
                }
                return Err(invalid());
            }
            let parts = std::iter::once(head)
                .chain(rows.by_ref().take(chunks - 1))
                .map(|entry| (entry.key, entry.value))
                .collect();
            let value = join_values(parts)?.pop().ok_or_else(invalid)?;
            if !push(&mut values, value) {
                break;
            }
        }
    }
    Ok(values)
}
