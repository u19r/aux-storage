use std::borrow::Cow;

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};
use serde::{Deserializer, Serializer, de, ser::SerializeMap};

pub use crate::constants::SENTINEL_KEY;
use crate::{StorageError, StorageResult};

pub fn serialize<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
where S: Serializer {
    serialize_inner(bytes, serializer)
}

pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where D: Deserializer<'de> {
    deserializer.deserialize_any(BinaryVisitor)
}

pub fn serialize_option<S>(bytes: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
where S: Serializer {
    match bytes {
        Some(inner) => serialize_inner(inner, serializer),
        None => serializer.serialize_none(),
    }
}

/// Encode an optional binary entity field directly as a Dynamo attribute.
pub fn encode_optional(
    bytes: &Option<Vec<u8>>,
    _field: &str,
) -> StorageResult<crate::AttributeValue> {
    Ok(match bytes {
        Some(bytes) => crate::AttributeValue::B(STANDARD.encode(bytes)),
        None => crate::AttributeValue::NULL(true),
    })
}

pub fn deserialize_option<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
where D: Deserializer<'de> {
    deserializer.deserialize_option(OptionalBinaryVisitor)
}

pub fn decode_base64_string(input: &str) -> Result<Vec<u8>, base64::DecodeError> {
    decode_base64(input)
}

pub fn parse_required_dynamo_binary(raw: Option<&str>, field: &str) -> StorageResult<Vec<u8>> {
    let payload_b64 =
        raw.ok_or_else(|| StorageError::internal(&format!("missing required field {field}")))?;
    decode_base64(payload_b64)
        .map_err(|_| StorageError::internal(&format!("invalid {field} field binary payload")))
}

/// Base64 text that is equal for two validated binary values exactly when
/// their decoded bytes are equal. Both accepted encodings use the standard
/// alphabet and canonical trailing bits, so only the padding can differ.
#[must_use]
pub fn canonical_binary_text(value: &str) -> &str {
    value.trim_end_matches('=')
}

/// Add the padding AWS returns to validated Base64 text that has none.
/// Reports whether the text changed.
pub(crate) fn pad_binary_text(value: &mut String) -> bool {
    if value.ends_with('=') {
        return false;
    }
    let padding = match value.len() % 4 {
        2 => "==",
        3 => "=",
        _ => return false,
    };
    value.push_str(padding);
    true
}

/// The decoded length of validated Base64 text.
#[must_use]
pub(crate) fn decoded_binary_len(value: &str) -> usize {
    let digits = canonical_binary_text(value).len();
    digits / 4 * 3 + digits % 4 * 3 / 4
}

/// The digit value of each Base64 byte, or `NOT_BASE64`.
const BASE64_DIGITS: [u8; 256] = {
    let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut digits = [NOT_BASE64; 256];
    let mut index = 0;
    while index < alphabet.len() {
        digits[alphabet[index] as usize] = index as u8;
        index += 1;
    }
    digits
};
const NOT_BASE64: u8 = 0x80;

/// Whether [`decode_base64_string`] accepts the text, without decoding it.
#[must_use]
pub(crate) fn is_base64_text(value: &str) -> bool {
    let digits = canonical_binary_text(value).as_bytes();
    let padding = value.len() - digits.len();
    let trailing_bits = match digits.len() % 4 {
        0 => 0,
        2 => 0b1111,
        3 => 0b11,
        _ => return false,
    };
    let full_padding = (4 - digits.len() % 4) % 4;
    let last = digits
        .last()
        .map_or(0, |byte| BASE64_DIGITS[usize::from(*byte)]);
    (padding == 0 || padding == full_padding)
        && last & trailing_bits == 0
        && digits
            .iter()
            .fold(0, |seen, byte| seen | BASE64_DIGITS[usize::from(*byte)])
            & NOT_BASE64
            == 0
}

fn serialize_inner<S>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error>
where S: Serializer {
    let encoded = STANDARD.encode(bytes);
    let mut map = serializer.serialize_map(Some(1))?;
    map.serialize_entry(SENTINEL_KEY, &encoded)?;
    map.end()
}

struct BinaryVisitor;

impl<'de> de::Visitor<'de> for BinaryVisitor {
    type Value = Vec<u8>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a DynamoDB binary string or sentinel object")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where E: de::Error {
        decode_encoded(value)
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where E: de::Error {
        decode_encoded(&value)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where E: de::Error {
        Err(E::custom("binary field cannot be null"))
    }

    fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E>
    where E: de::Error {
        Err(E::custom(format!(
            "unsupported JSON value for DynamoDB binary field: {value}"
        )))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where E: de::Error {
        Err(E::custom(format!(
            "unsupported JSON value for DynamoDB binary field: {value}"
        )))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where E: de::Error {
        Err(E::custom(format!(
            "unsupported JSON value for DynamoDB binary field: {value}"
        )))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where E: de::Error {
        Err(E::custom(format!(
            "unsupported JSON value for DynamoDB binary field: {value}"
        )))
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where M: de::MapAccess<'de> {
        let Some(key) = map.next_key::<Cow<'de, str>>()? else {
            return Err(de::Error::custom(
                "expected DynamoDB binary sentinel object",
            ));
        };
        if key != SENTINEL_KEY {
            return Err(de::Error::custom(
                "expected DynamoDB binary sentinel object",
            ));
        }
        let encoded = map
            .next_value::<Cow<'de, str>>()
            .map_err(|_| de::Error::custom("expected DynamoDB binary sentinel object"))?;
        if map
            .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
            .is_some()
        {
            return Err(de::Error::custom(
                "expected DynamoDB binary sentinel object",
            ));
        }
        decode_encoded(encoded.as_ref())
    }
}

struct OptionalBinaryVisitor;

impl<'de> de::Visitor<'de> for OptionalBinaryVisitor {
    type Value = Option<Vec<u8>>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an optional DynamoDB binary value")
    }

    fn visit_none<E>(self) -> Result<Self::Value, E>
    where E: de::Error {
        Ok(None)
    }

    fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where D: Deserializer<'de> {
        deserializer.deserialize_any(BinaryVisitor).map(Some)
    }
}

fn decode_encoded<E>(encoded: &str) -> Result<Vec<u8>, E>
where E: de::Error {
    decode_base64(encoded)
        .map_err(|err| E::custom(format!("invalid base64 for DynamoDB binary field: {err}")))
}

fn decode_base64(input: &str) -> Result<Vec<u8>, base64::DecodeError> {
    STANDARD
        .decode(input)
        .or_else(|_| STANDARD_NO_PAD.decode(input))
}
