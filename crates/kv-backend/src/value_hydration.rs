//! Complete logical head and physical chunk inventories precede value
//! reconstruction.
use storage_types::{StorageError, StorageResult};

use crate::{
    KvAttempt, ReadProtection,
    value_layout::{ChunkAddress, ValueHeader, parse_header, require_chunk_length},
};

enum ValueSlot {
    Absent,
    Inline(Vec<u8>),
    Chunked { length: usize, count: usize },
}

impl ValueSlot {
    fn decode_bounded(
        raw: Option<Vec<u8>>,
        allowance: &mut crate::KvValueAllowance,
    ) -> StorageResult<Self> {
        let Some(raw) = raw else {
            return Ok(Self::Absent);
        };
        let header = parse_header(&raw)?;
        let length = match &header {
            ValueHeader::Inline(value) => value.len(),
            ValueHeader::Chunked { length, .. } => *length,
        };
        allowance.require_value_bytes(length)?;
        match header {
            ValueHeader::Inline(_) => {
                let mut value = raw;
                let _ = value.pop();
                Ok(Self::Inline(value))
            }
            ValueHeader::Chunked { length, count } => Ok(Self::Chunked { length, count }),
        }
    }
}

struct ChunkedValue {
    slot: usize,
    length: usize,
    chunks: std::ops::Range<usize>,
}

struct PreparedValueHydration {
    values: Vec<ChunkedValue>,
    bytes: usize,
}

impl PreparedValueHydration {
    fn prepare_reads<'a>(
        raw: impl ExactSizeIterator<Item = &'a mut Option<Vec<u8>>>,
        mut allowance: crate::KvValueAllowance,
    ) -> StorageResult<Self> {
        let mut prepared = Self {
            values: Vec::new(),
            bytes: 0,
        };
        let slots = raw.len();
        for (slot, value) in raw.enumerate() {
            match ValueSlot::decode_bounded(value.take(), &mut allowance)? {
                ValueSlot::Absent => {}
                ValueSlot::Inline(inline) => *value = Some(inline),
                ValueSlot::Chunked { length, count } => {
                    if prepared.values.is_empty() {
                        prepared.values = storage_types::try_vec_with_capacity(slots - slot)?;
                    }
                    prepared.bytes = prepared
                        .bytes
                        .checked_add(length)
                        .ok_or_else(invalid_chunks)?;
                    let start = prepared.values.last().map_or(0, |value| value.chunks.end);
                    let end = start.checked_add(count).ok_or_else(invalid_chunks)?;
                    prepared.values.push(ChunkedValue {
                        slot,
                        length,
                        chunks: start..end,
                    });
                }
            }
        }
        Ok(prepared)
    }

    async fn read_chunks<'a, A: KvAttempt + ?Sized>(
        &self,
        attempt: &A,
        protection: ReadProtection,
        key_at: impl Fn(usize) -> &'a [u8] + Send,
    ) -> StorageResult<Vec<Option<Vec<u8>>>> {
        let mut addresses = storage_types::try_vec_with_capacity(self.values.len())?;
        for value in &self.values {
            addresses.push(ChunkAddress::prepare(key_at(value.slot))?);
        }
        let count = self.values.last().map_or(0, |value| value.chunks.end);
        let mut keys = storage_types::try_vec_with_capacity(count)?;
        for (value, address) in self.values.iter().zip(addresses) {
            for number in 0..value.chunks.len() {
                keys.push(address.chunk_key(number)?);
            }
        }
        let chunks = attempt
            .native_get_batch(
                &keys,
                protection,
                crate::KvValueAllowance::for_chunks(self.bytes),
            )
            .await?;
        if chunks.len() != count {
            return Err(invalid_chunks());
        }
        for value in &self.values {
            for (number, chunk) in chunks[value.chunks.clone()].iter().enumerate() {
                require_chunk_length(
                    chunk.as_deref().ok_or_else(invalid_chunks)?,
                    value.length,
                    number,
                )?;
            }
        }
        Ok(chunks)
    }

    fn hydrate_values(
        &self,
        chunks: Vec<Option<Vec<u8>>>,
        mut store: impl FnMut(usize, Vec<u8>),
    ) -> StorageResult<()> {
        let mut chunks = chunks.into_iter();
        for prepared in &self.values {
            let mut value = storage_types::try_vec_with_capacity(prepared.length)?;
            for _ in prepared.chunks.clone() {
                let chunk = chunks.next().flatten().ok_or_else(invalid_chunks)?;
                value.extend_from_slice(&chunk);
            }
            store(prepared.slot, value);
        }
        Ok(())
    }
}

pub(crate) async fn resolve_values<A: KvAttempt + ?Sized>(
    attempt: &A,
    mut raw: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    protection: ReadProtection,
    allowance: crate::KvValueAllowance,
) -> StorageResult<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    let prepared =
        PreparedValueHydration::prepare_reads(raw.iter_mut().map(|(_, value)| value), allowance)?;
    if !prepared.values.is_empty() {
        let chunks = prepared
            .read_chunks(attempt, protection, |slot| raw[slot].0.as_slice())
            .await?;
        prepared.hydrate_values(chunks, |slot, value| raw[slot].1 = Some(value))?;
    }
    Ok(raw)
}

/// Point reads return one head per key in order. Reuse those same slots for
/// the logical values instead of building paired and output vectors.
pub(crate) async fn resolve_point_values<A: KvAttempt + ?Sized>(
    attempt: &A,
    keys: &mut [Vec<u8>],
    values: &mut [Option<Vec<u8>>],
    protection: ReadProtection,
    allowance: crate::KvValueAllowance,
    layouts: Option<&mut Vec<(Vec<u8>, bool)>>,
) -> StorageResult<()> {
    let prepared = PreparedValueHydration::prepare_reads(values.iter_mut(), allowance)?;
    if !prepared.values.is_empty() {
        let key_slice = &*keys;
        let chunks = prepared
            .read_chunks(attempt, protection, |slot| key_slice[slot].as_slice())
            .await?;
        prepared.hydrate_values(chunks, |slot, value| values[slot] = Some(value))?;
    }
    if let Some(layouts) = layouts {
        let additional = keys
            .iter()
            .filter(|key| !layouts.iter().any(|(known, _)| known == *key))
            .count();
        layouts
            .try_reserve(additional)
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        for (slot, key) in keys.iter_mut().enumerate() {
            // A repeated read must not replace the result of an earlier flush.
            if !layouts.iter().any(|(known, _)| known == key) {
                let has_chunks = prepared.values.iter().any(|value| value.slot == slot);
                layouts.push((std::mem::take(key), has_chunks));
            }
        }
    }
    Ok(())
}

fn invalid_chunks() -> StorageError {
    StorageError::internal("Native KV chunk inventory differs from its prepared value layout")
}
