//! Check the complete physical inventory of a bounded simulation database.
//! The caller must keep all writers idle until the last page has been read.

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroUsize},
};

use queue_provider::QueueMessageBody;
use storage_types::{StorageError, StorageResult, storage_serde};

use crate::{
    KvRange, KvRangePage,
    constants::{DUE_PREFIX, MESSAGE_PREFIX, QUEUE_MESSAGE_CHUNK_PREFIX, QUEUE_STATE_PREFIX},
    queue_message::{
        TENANT_PREFIX, body_key, decode_state_entry, due_keys, due_value, upper_bound,
    },
    queue_message_row::StateRow,
    value_layout::{
        ChunkAddress, ValueHeader, decode_unchunked_value, parse_header, require_chunk_length,
    },
};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct QueueLayoutCounts {
    pub ready: usize,
    pub scheduled: usize,
    pub bodies: usize,
    pub chunks: usize,
    pub indexes: usize,
}

impl QueueLayoutCounts {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Bulk reads of the chunk family can exceed a simulated transaction's
/// lifetime. Each page gets a fresh snapshot while the workload is paused.
pub async fn audit_queue_message_layout(
    read: impl AsyncFn(KvRange) -> StorageResult<KvRangePage>,
) -> StorageResult<QueueLayoutCounts> {
    let families = [
        QUEUE_STATE_PREFIX,
        MESSAGE_PREFIX,
        QUEUE_MESSAGE_CHUNK_PREFIX,
        DUE_PREFIX,
        TENANT_PREFIX,
    ];
    let mut pages = std::array::from_fn(|_| KvRangePage {
        entries: Vec::new(),
        more: false,
    });
    for (prefix, page) in families.into_iter().zip(&mut pages) {
        let mut range = KvRange::forward(
            prefix.to_vec(),
            upper_bound(prefix)?,
            NonZeroU32::MIN.saturating_add(2047),
            NonZeroUsize::MIN.saturating_add(512 * 1024 - 1),
        );
        let mut bytes = 0;
        loop {
            let part = read(range.clone()).await?;
            bytes += part
                .entries
                .iter()
                .map(|entry| entry.key.len() + entry.value.len())
                .sum::<usize>();
            if bytes > 16 * 1024 * 1024 || page.entries.len() + part.entries.len() > 2048 {
                return Err(StorageError::internal(
                    "queue audit exceeded its inventory limit",
                ));
            }
            if part.more {
                let last = part
                    .entries
                    .last()
                    .ok_or_else(|| StorageError::internal("empty queue audit continuation"))?;
                range.begin.clone_from(&last.key);
                range.begin.push(0);
            }
            page.entries.extend(part.entries);
            if !part.more {
                break;
            }
        }
    }
    check_rows(pages)
}

pub(crate) fn check_rows(pages: [KvRangePage; 5]) -> StorageResult<QueueLayoutCounts> {
    if pages.iter().any(|page| page.more) {
        return Err(StorageError::internal(
            "queue audit exceeded its inventory limit",
        ));
    }
    let [states, bodies, chunks, due, tenants] = pages;
    let mut counts = QueueLayoutCounts {
        bodies: bodies.entries.len(),
        chunks: chunks.entries.len(),
        indexes: due.entries.len() + tenants.entries.len(),
        ..QueueLayoutCounts::default()
    };
    let mut remaining: BTreeMap<_, _> = [bodies, chunks, due, tenants]
        .into_iter()
        .flat_map(|page| page.entries)
        .map(|entry| (entry.key, entry.value))
        .collect();
    let mut ids = BTreeSet::new();
    for entry in states.entries {
        let row = StateRow::ALL
            .into_iter()
            .find(|row| entry.key.starts_with(row.prefix()))
            .ok_or_else(|| StorageError::internal("unknown queue state address"))?;
        let bytes = decode_unchunked_value(&entry.value, usize::MAX)?;
        let state = decode_state_entry(row, &entry.key, bytes)?;
        if !ids.insert(state.cleanup_cursor()) {
            return Err(StorageError::internal("duplicate queue message state"));
        }
        match row {
            StateRow::Ready => counts.ready += 1,
            StateRow::Scheduled => {
                counts.scheduled += 1;
                let expected = due_value(&state);
                for key in due_keys(&state) {
                    let raw = remaining
                        .remove(&key)
                        .ok_or_else(|| StorageError::internal("missing queue timer"))?;
                    if decode_unchunked_value(&raw, expected.len())? != expected {
                        return Err(StorageError::internal("stale queue timer"));
                    }
                }
            }
        }
        let separate;
        let bytes = if let Some(body) = state.inline_body.as_deref() {
            body
        } else {
            separate = take_body(
                body_key(state.incarnation, state.message_id),
                &mut remaining,
            )?;
            &separate
        };
        let _: QueueMessageBody = storage_serde::from_bytes(bytes)?;
    }
    if !remaining.is_empty() {
        return Err(StorageError::internal("orphan queue body, chunk or index"));
    }
    Ok(counts)
}

fn take_body(key: Vec<u8>, remaining: &mut BTreeMap<Vec<u8>, Vec<u8>>) -> StorageResult<Vec<u8>> {
    let raw = remaining
        .remove(&key)
        .ok_or_else(|| StorageError::internal("missing queue body"))?;
    match parse_header(&raw)? {
        ValueHeader::Inline(bytes) => Ok(bytes.to_vec()),
        ValueHeader::Chunked { length, count } => {
            let address = ChunkAddress::prepare(key)?;
            let mut body = storage_types::try_vec_with_capacity(length)?;
            for n in 0..count {
                let chunk = remaining
                    .remove(&address.chunk_key(n)?)
                    .ok_or_else(|| StorageError::internal("missing queue body chunk"))?;
                require_chunk_length(&chunk, length, n)?;
                body.extend_from_slice(&chunk);
            }
            Ok(body)
        }
    }
}
