use std::borrow::Cow;

use serde::de::DeserializeOwned;

use super::{
    WireAttributeDecode, WireItem,
    stored_reader::StoredReader,
    value_deserializer::{TextMode, WireDecodeError, WireValueDeserializer, is_json_whitespace},
};
use crate::{StorageError, StorageResult};

/// Decodes a raw `S` or `N` scalar through `WireAttributeDecode`, and any
/// other stored attribute through serde.
pub fn decode_wire_field<T>(item: &WireItem, raw: Option<&str>, field: &str) -> StorageResult<T>
where T: WireAttributeDecode + DeserializeOwned {
    if raw.is_some() {
        return T::decode(raw, field);
    }
    match item.stored_attribute(field)? {
        Some(mut reader) => deserialize_field(WireValueDeserializer::Stored(&mut reader), field),
        None => T::decode(None, field),
    }
}

/// Decodes a field through serde. A raw `S` or `N` scalar is tried as JSON
/// text first and then as a string, like parsing it and then its quoted form.
pub fn decode_wire_field_json<T>(
    item: &WireItem,
    raw: Option<&str>,
    field: &str,
) -> StorageResult<T>
where
    T: DeserializeOwned,
{
    if let Some(raw) = raw {
        if raw
            .trim_start_matches(is_json_whitespace)
            .starts_with(['"', '[', '{'])
            && let Some(stored) = embedded_json(raw)
            && let Ok(decoded) = T::deserialize(WireValueDeserializer::Stored(
                &mut StoredReader::new(&stored, 0),
            ))
        {
            return Ok(decoded);
        }
        let literal = WireValueDeserializer::Text(Cow::Borrowed(raw), TextMode::Literal);
        return T::deserialize(literal).or_else(|_| decode_wire_serde_string(raw, field));
    }
    match item.stored_attribute(field)? {
        Some(mut reader) => deserialize_field(WireValueDeserializer::Stored(&mut reader), field),
        None => deserialize_field(WireValueDeserializer::Null, field)
            .map_err(|_| missing_field_error(field)),
    }
}

/// Decodes stored text as a JSON string value without quoting or reparsing it.
pub fn decode_wire_serde_string<T>(raw: &str, field: &str) -> StorageResult<T>
where T: DeserializeOwned {
    deserialize_field(
        WireValueDeserializer::Text(Cow::Borrowed(raw), TextMode::Text),
        field,
    )
}

/// Scalar text holding a JSON string, array or object, re-encoded in the
/// stored attribute form. Literals need no parse: `TextMode::Literal` reads
/// them directly.
#[cold]
#[inline(never)]
fn embedded_json(raw: &str) -> Option<Vec<u8>> {
    let value = serde_json::from_str::<serde_json::Value>(raw).ok()?;
    let mut stored = Vec::new();
    super::attribute_serializer::write_attribute(&mut stored, &value).ok()?;
    Some(stored)
}

fn deserialize_field<'de, T>(
    value: WireValueDeserializer<'_, 'de>,
    field: &str,
) -> StorageResult<T>
where
    T: serde::Deserialize<'de>,
{
    T::deserialize(value).map_err(|err| invalid_field_error(field, &err))
}

#[cold]
#[inline(never)]
fn invalid_field_error(field: &str, err: &WireDecodeError) -> StorageError {
    StorageError::internal(&format!("decode wire attribute {field} failed: {err}"))
}

#[cold]
#[inline(never)]
fn missing_field_error(field: &str) -> StorageError {
    StorageError::internal(&format!("missing required field {field}"))
}
