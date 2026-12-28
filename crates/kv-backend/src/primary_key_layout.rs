//! Tuple fields let FoundationDB select a primary partition without decoding
//! JSON.
use storage_types::{StorageError, StorageResult};

use crate::table_key_layout::{TableSubFamily, table_prefix};

pub(crate) fn encode_item(
    table_id: u32,
    partition: &[&[u8]],
    sort: &[u8],
) -> StorageResult<Vec<u8>> {
    let prefix = table_prefix(table_id, TableSubFamily::Item);
    encode_tuple(&prefix, partition, sort, &[0x14])
}

pub(crate) fn encode_suffix(suffix: &[u8]) -> StorageResult<Vec<u8>> {
    let (partition, sort) = split_suffix(suffix)?;
    encode_tuple(&[], &[partition], sort, &[])
}

pub(crate) fn split_suffix(suffix: &[u8]) -> StorageResult<(&[u8], &[u8])> {
    let header = suffix.first_chunk::<2>().ok_or_else(invalid)?;
    let split = 2 + usize::from(u16::from_be_bytes(*header));
    suffix.split_at_checked(split).ok_or_else(invalid)
}

fn encode_tuple(
    prefix: &[u8],
    partition: &[&[u8]],
    sort: &[u8],
    end: &[u8],
) -> StorageResult<Vec<u8>> {
    // Each tuple field has a tag and a terminator. Zero bytes, including
    // those in the partition length, require an additional escape byte.
    let framing = prefix.len() + end.len() + if sort.is_empty() { 2 } else { 4 };
    let mut bytes = framing;
    for part in partition.iter().copied().chain(std::iter::once(sort)) {
        bytes = bytes
            .checked_add(part.len())
            .and_then(|n| n.checked_add(part.iter().filter(|&&b| b == 0).count()))
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    }
    let mut key = storage_types::try_vec_with_capacity(bytes)?;
    key.extend_from_slice(prefix);
    key.push(1);
    for part in partition {
        append_escaped(&mut key, part);
    }
    key.push(0);
    if !sort.is_empty() {
        key.push(1);
        append_escaped(&mut key, sort);
        key.push(0);
    }
    key.extend_from_slice(end);
    Ok(key)
}

pub(crate) fn decode_suffix(bytes: &[u8], has_sort: bool) -> StorageResult<Vec<u8>> {
    let mut remaining = bytes.strip_suffix(&[0x14]).ok_or_else(invalid)?;
    let mut result = take_bytes(&mut remaining)?;
    if result.len() < 3
        || usize::from(u16::from_be_bytes([result[0], result[1]])) != result.len() - 2
    {
        return Err(invalid());
    }
    if has_sort {
        let sort = take_bytes(&mut remaining)?;
        if sort.is_empty() {
            return Err(invalid());
        }
        result.extend(sort);
    }
    if !remaining.is_empty() {
        return Err(invalid());
    }
    Ok(result)
}

fn append_escaped(output: &mut Vec<u8>, value: &[u8]) {
    for byte in value {
        output.push(*byte);
        if *byte == 0 {
            output.push(255);
        }
    }
}

fn take_bytes(input: &mut &[u8]) -> StorageResult<Vec<u8>> {
    if input.first() != Some(&1) {
        return Err(invalid());
    }
    *input = &input[1..];
    let mut result = Vec::new();
    loop {
        let byte = *input.first().ok_or_else(invalid)?;
        *input = &input[1..];
        if byte != 0 {
            result.push(byte);
            continue;
        }
        if input.first() == Some(&255) {
            result.push(0);
            *input = &input[1..];
            continue;
        }
        return Ok(result);
    }
}

fn invalid() -> StorageError {
    StorageError::internal("Invalid tuple primary key")
}
