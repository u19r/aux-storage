use execution_provider::constants::VALUE_CHUNK_BYTES;
use storage_types::{StorageError, StorageResult};

use crate::KvMutation;

pub(crate) fn split_value(key: Vec<u8>, value: &[u8]) -> StorageResult<Vec<KvMutation>> {
    let count = value.len().div_ceil(VALUE_CHUNK_BYTES).max(1);
    let count = u16::try_from(count).map_err(|_| corrupt())?;
    let mut head = Vec::with_capacity(2 + value.len().min(VALUE_CHUNK_BYTES));
    head.extend_from_slice(&count.to_be_bytes());
    head.extend_from_slice(&value[..value.len().min(VALUE_CHUNK_BYTES)]);
    if count == 1 {
        return Ok(vec![KvMutation::PutUnchunked { key, value: head }]);
    }
    let mut writes = vec![KvMutation::PutUnchunked {
        key: key.clone(),
        value: head,
    }];
    for (index, chunk) in value.chunks(VALUE_CHUNK_BYTES).enumerate().skip(1) {
        let mut continuation = key.clone();
        continuation.extend_from_slice(&(index as u16).to_be_bytes());
        writes.push(KvMutation::PutUnchunked {
            key: continuation,
            value: chunk.to_vec(),
        });
    }
    Ok(writes)
}

pub(crate) fn join_values(rows: Vec<(Vec<u8>, Vec<u8>)>) -> StorageResult<Vec<bytes::Bytes>> {
    let mut rows = rows.into_iter();
    let mut values = Vec::new();
    while let Some((key, head)) = rows.next() {
        let count = head.get(..2).ok_or_else(corrupt)?;
        let count = u16::from_be_bytes([count[0], count[1]]);
        if count == 0 || head.len() > VALUE_CHUNK_BYTES + 2 {
            return Err(corrupt());
        }
        if count == 1 {
            values.push(bytes::Bytes::from(head).slice(2..));
            continue;
        }
        let mut value = head[2..].to_vec();
        for index in 1..count {
            if value.len() != usize::from(index) * VALUE_CHUNK_BYTES {
                return Err(corrupt());
            }
            let (chunk_key, chunk) = rows.next().ok_or_else(corrupt)?;
            let mut expected = key.clone();
            expected.extend_from_slice(&index.to_be_bytes());
            if chunk_key != expected || chunk.is_empty() || chunk.len() > VALUE_CHUNK_BYTES {
                return Err(corrupt());
            }
            value.extend_from_slice(&chunk);
        }
        values.push(bytes::Bytes::from(value));
    }
    Ok(values)
}

fn corrupt() -> StorageError {
    StorageError::internal("invalid execution catalog chunks")
}
