//! Fixed mapper slots precede the unchanged logical value head.
use std::borrow::Cow;

use foundationdb_tuple::{Bytes, Element, pack_into};
use storage_types::{
    AttributeValue, MaterializedItemRecord, MaxIndexers, StorageError, StorageResult,
};

use super::input_limits::NativeInputLimits;
use crate::{
    item_codec::PrimaryItemEnvelope,
    table_key_layout::TableSubFamily,
    value_layout::{ValueHeader, parse_header},
};

const SLOTS: usize = storage_types::MAX_INDEXERS_CAPACITY as usize;

pub(crate) fn mapped_family(key: &[u8]) -> bool {
    matches!(
        crate::table_key_layout::table_data_family(key),
        Some((_, TableSubFamily::Item | TableSubFamily::GsiEntry))
    )
}

pub(super) fn encode_head(key: &[u8], head: Vec<u8>) -> StorageResult<Vec<u8>> {
    if !mapped_family(key) {
        return Ok(head);
    }
    let mut slots = Vec::new();
    if let ValueHeader::Inline(value) = parse_header(&head)? {
        let image = if key[5] == TableSubFamily::Item as u8 {
            PrimaryItemEnvelope::decode(value)?.image
        } else {
            value.get(1..).ok_or_else(invalid)?
        };
        let history = image.get(1..17).ok_or_else(invalid)?;
        let history: [u8; 16] = history.try_into().map_err(|_| invalid())?;
        let record = MaterializedItemRecord::decode(
            image,
            history.into(),
            MaterializedItemRecord::encoded_length_bound(),
        )?;
        if record.has_indexers() {
            let stored =
                record.into_stored(MaxIndexers::try_new(storage_types::MAX_INDEXERS_CAPACITY)?)?;
            slots.resize(stored.indexers.len(), Element::Nil);
            let fields = stored
                .indexers
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            for (slot, value) in slots
                .iter_mut()
                .zip(stored.item.select_attribute_values(&fields)?)
            {
                if let Some(AttributeValue::S(value)) = value {
                    if value.len() > storage_types::MAX_PARTITION_KEY_BYTES {
                        continue;
                    }
                    let length = u16::try_from(value.len()).map_err(|_| invalid())?;
                    let mut bytes = Vec::with_capacity(2 + value.len());
                    bytes.extend_from_slice(&length.to_be_bytes());
                    bytes.extend_from_slice(value.as_bytes());
                    *slot = Element::Bytes(Bytes::from(bytes));
                }
            }
        }
    }
    let mut value = storage_types::try_vec_with_capacity(head.len() + SLOTS + 64)?;
    pack_into(&slots, &mut value);
    value.resize(value.len() + SLOTS - slots.len(), 0);
    pack_into(&(Bytes::from(head.as_slice()),), &mut value);
    if value.len() > crate::constants::FOUNDATIONDB_NATIVE_VALUE_BYTES {
        value.clear();
        value.resize(SLOTS, 0);
        pack_into(&(Bytes::from(head.as_slice()),), &mut value);
    }
    NativeInputLimits::value(&value)?;
    Ok(value)
}

pub(super) fn decode_head<'a>(key: &[u8], value: &'a [u8]) -> StorageResult<Cow<'a, [u8]>> {
    if !mapped_family(key) {
        return Ok(Cow::Borrowed(value));
    }
    if let Some(payload) = value.strip_prefix(&[0; SLOTS]) {
        return decode_payload(payload);
    }
    // The mapper already consumed the keys. Skip their tuple encodings
    // without allocating an Element vector or unescaping each key again.
    let mut payload = value;
    for _ in 0..SLOTS {
        payload = match payload.split_first() {
            Some((0, rest)) => rest,
            Some((1, mut rest)) => loop {
                let end = memchr::memchr(0, rest).ok_or_else(invalid)?;
                rest = &rest[end + 1..];
                // A zero followed by FF is an escaped zero inside Bytes.
                let Some(tail) = rest.strip_prefix(&[0xff]) else {
                    break rest;
                };
                rest = tail;
            },
            _ => return Err(invalid()),
        };
    }
    decode_payload(payload)
}

// The head is exactly one final tuple Bytes field. Only escaped zeros
// require ownership. Count them before allocating so even a long run of
// escapes at the start of a large head needs just one buffer.
fn decode_payload(payload: &[u8]) -> StorageResult<Cow<'_, [u8]>> {
    let [1, encoded @ .., 0] = payload else {
        return Err(invalid());
    };
    let mut escapes = 0;
    for offset in memchr::memchr_iter(0, encoded) {
        if encoded.get(offset + 1) != Some(&0xff) {
            return Err(invalid());
        }
        escapes += 1;
    }
    if escapes == 0 {
        return Ok(Cow::Borrowed(encoded));
    }
    let mut head = storage_types::try_vec_with_capacity(encoded.len() - escapes)?;
    let mut start = 0;
    for offset in memchr::memchr_iter(0, encoded) {
        head.extend_from_slice(&encoded[start..=offset]);
        start = offset + 2;
    }
    head.extend_from_slice(&encoded[start..]);
    Ok(Cow::Owned(head))
}

fn invalid() -> StorageError {
    StorageError::internal("Invalid FoundationDB mapped value")
}
