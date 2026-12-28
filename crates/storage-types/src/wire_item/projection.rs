use std::borrow::Cow;

use serde::{
    Deserialize,
    de::{DeserializeSeed, MapAccess, Visitor},
};
use smallvec::SmallVec;

use super::{
    stored_reader::{MalformedItem, StoredReader},
    text::BorrowedText,
};
use crate::{
    AttributeMap, AttributeValue, StorageError, StorageResult,
    constants::{
        CREATED_AT_ALIAS_ATTR, CREATED_AT_ATTR, ENTITY_TYPE_ATTR, ENTITY_TYPE_NAME_ALIAS,
        EXPIRES_AT_ALIAS_ATTR, EXPIRES_AT_ATTR, UPDATED_AT_ALIAS_ATTR, UPDATED_AT_ATTR,
    },
};

pub(super) trait ReadWireMap<'de> {
    const EXPECTED: &'static str = "a dynamodb attribute map object";

    type Output;

    fn read_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Output, M::Error>;
}

struct WireMapReader<P>(P);

impl<'de, P: ReadWireMap<'de>> DeserializeSeed<'de> for WireMapReader<P> {
    type Value = P::Output;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where D: serde::Deserializer<'de> {
        deserializer.deserialize_map(self)
    }
}

impl<'de, P: ReadWireMap<'de>> Visitor<'de> for WireMapReader<P> {
    type Value = P::Output;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(P::EXPECTED)
    }

    fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
        self.0.read_map(map)
    }
}

/// Top-level attributes of a stored item as raw spans. Unselected values are
/// skipped by span, without building or validating a value.
pub(super) struct SpanMap<'de> {
    reader: StoredReader<'de>,
    bytes: &'de [u8],
    is_first: bool,
    is_done: bool,
}

impl<'de> SpanMap<'de> {
    fn next_key(&mut self) -> StorageResult<Option<Cow<'de, str>>> {
        if self.is_done
            || !self
                .reader
                .next_member(std::mem::take(&mut self.is_first), b'}')
                .map_err(malformed)?
        {
            self.is_done = true;
            return Ok(None);
        }
        let key = self.reader.read_string().map_err(malformed)?;
        self.reader.consume_byte(b':').map_err(malformed)?;
        Ok(Some(key))
    }

    fn value_span(&mut self) -> StorageResult<&'de [u8]> {
        self.reader.peek().map_err(malformed)?;
        let start = self.reader.position();
        self.reader.skip_value().map_err(malformed)?;
        Ok(&self.bytes[start..self.reader.position()])
    }

    fn next_value<T: Deserialize<'de>>(&mut self) -> StorageResult<T> {
        Ok(serde_json::from_slice(self.value_span()?)?)
    }
}

#[cold]
fn malformed(_: MalformedItem) -> StorageError {
    StorageError::internal("stored wire item is not valid JSON")
}

fn read_fields<'de>(
    map: &mut SpanMap<'de>,
    mut read_field: impl FnMut(&str, &mut SpanMap<'de>) -> StorageResult<bool>,
) -> StorageResult<()> {
    while let Some(key) = map.next_key()? {
        if !read_field(&key, map)? {
            map.value_span()?;
        }
    }
    Ok(())
}

pub(super) fn parse_wire_map<'de, const COMPLETE: bool, P: ReadWireMap<'de>>(
    bytes: &'de [u8],
    projection: P,
) -> Result<P::Output, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let result = WireMapReader(projection).deserialize(&mut deserializer)?;
    if COMPLETE {
        deserializer.end()?;
    }
    Ok(result)
}

fn scan_projection<'de, const COMPLETE: bool, T>(
    bytes: &'de [u8],
    read: impl FnOnce(&mut SpanMap<'de>) -> StorageResult<T>,
) -> StorageResult<T> {
    let mut map = SpanMap {
        reader: StoredReader::new(bytes, 0),
        bytes,
        is_first: true,
        is_done: false,
    };
    map.reader.consume_byte(b'{').map_err(malformed)?;
    let output = read(&mut map)?;
    while map.next_key()?.is_some() {
        map.value_span()?;
    }
    if COMPLETE && map.reader.peek().is_ok() {
        return Err(malformed(MalformedItem));
    }
    Ok(output)
}

pub(super) fn json_error_position(error: &serde_json::Error) -> String {
    format!(
        "{:?} at {}:{}",
        error.classify(),
        error.line(),
        error.column()
    )
}

struct AttributeFields<'a>(&'a [&'a str]);

impl AttributeFields<'_> {
    fn read(self, map: &mut SpanMap<'_>) -> StorageResult<AttributeMap> {
        let mut attributes = AttributeMap::with_capacity(self.0.len());
        read_fields(map, |key, map| {
            if !self.0.contains(&key) {
                return Ok(false);
            }
            attributes.insert(key, map.next_value::<AttributeValue>()?);
            Ok(true)
        })?;
        Ok(attributes)
    }
}

pub(crate) fn parse_dynamo_attribute_fields(
    bytes: &[u8],
    fields: &[&str],
) -> StorageResult<AttributeMap> {
    scan_projection::<true, _>(bytes, |map| AttributeFields(fields).read(map))
}

pub(crate) fn parse_dynamo_attribute_values(
    bytes: &[u8],
    fields: &[&str],
) -> StorageResult<Vec<Option<AttributeValue>>> {
    scan_projection::<false, _>(bytes, |map| {
        let mut values = vec![None; fields.len()];
        read_fields(map, |key, map| {
            let Some(index) = fields.iter().position(|field| *field == key) else {
                return Ok(false);
            };
            values[index] = Some(map.next_value()?);
            Ok(true)
        })?;
        Ok(values)
    })
}

/// The named attributes of one complete item in one pass. A repeated name
/// fails, so a stored key has one value.
pub(super) fn parse_distinct_attribute_values(
    bytes: &[u8],
    fields: &[&str],
) -> StorageResult<SmallVec<[Option<AttributeValue>; 2]>> {
    scan_projection::<true, _>(bytes, |map| {
        let mut values: SmallVec<[Option<AttributeValue>; 2]> =
            smallvec::smallvec![None; fields.len()];
        read_fields(map, |key, map| {
            let Some(index) = fields.iter().position(|field| *field == key) else {
                return Ok(false);
            };
            if values[index].is_some() {
                return Err(StorageError::internal(
                    "duplicate DynamoDB attribute name in wire item",
                ));
            }
            values[index] = Some(map.next_value::<AttributeValue>()?);
            Ok(true)
        })?;
        Ok(values)
    })
}

/// The Number text of a TTL attribute, or else of its alias, and the text of
/// the scalar `keys`, in one pass.
pub(super) fn parse_ttl_and_key_text<'a>(
    bytes: &'a [u8],
    ttl: &str,
    ttl_alias: Option<&str>,
    keys: &[&str],
) -> StorageResult<TtlAndKeyText<'a>> {
    scan_projection::<false, _>(bytes, |map| {
        let mut ttl_text = None;
        let mut alias_text = None;
        let mut key_text = smallvec::smallvec![None; keys.len()];
        read_fields(map, |name, map| {
            let key = keys.iter().position(|key| *key == name);
            let is_ttl = name == ttl;
            let is_alias = ttl_alias == Some(name);
            if key.is_none() && !is_ttl && !is_alias {
                return Ok(false);
            }
            let value = map.next_value::<BorrowedScalarAttribute<'a>>()?;
            if is_ttl {
                ttl_text = value.number.clone();
            } else if is_alias {
                alias_text = value.number.clone();
            }
            if let Some(key) = key {
                key_text[key] = value.into_scalar();
            }
            Ok(true)
        })?;
        Ok((ttl_text.or(alias_text), key_text))
    })
}

type TtlAndKeyText<'a> = (Option<Cow<'a, str>>, SmallVec<[Option<Cow<'a, str>>; 2]>);

/// Copies the named top-level attributes' stored bytes into a new item in
/// `fields` order, without decoding or re-encoding their values. A repeated
/// field name appears once.
pub(crate) fn copy_dynamo_attribute_spans(bytes: &[u8], fields: &[&str]) -> StorageResult<Vec<u8>> {
    let spans = scan_projection::<false, _>(bytes, |map| {
        let mut spans = SmallVec::<[Option<&[u8]>; 8]>::new();
        spans.resize(fields.len(), None);
        read_fields(map, |key, map| {
            let Some(index) = fields.iter().position(|field| *field == key) else {
                return Ok(false);
            };
            spans[index] = Some(map.value_span()?);
            Ok(true)
        })?;
        Ok(spans)
    })?;
    let length = fields
        .iter()
        .zip(&spans)
        .filter_map(|(field, span)| span.map(|span| field.len() + span.len() + 4))
        .sum::<usize>();
    let mut data = Vec::with_capacity(length + 2);
    data.push(b'{');
    for (field, span) in fields.iter().zip(&spans) {
        let Some(span) = span else {
            continue;
        };
        if data.len() > 1 {
            data.push(b',');
        }
        super::attribute_serializer::write_json_string(&mut data, field);
        data.push(b':');
        data.extend_from_slice(span);
    }
    data.push(b'}');
    Ok(data)
}

// Serde's Cow specialization only borrows when Cow is the direct field type.
// Use the wire reader's string visitor inside Option as well.
fn deserialize_optional_text<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Cow<'de, str>>, D::Error> {
    Ok(Option::<BorrowedText<'de>>::deserialize(deserializer)?.map(|value| value.0))
}

#[derive(Deserialize)]
struct BorrowedScalarAttribute<'a> {
    #[serde(
        rename = "S",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    string: Option<Cow<'a, str>>,
    #[serde(
        rename = "N",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    number: Option<Cow<'a, str>>,
    #[serde(
        rename = "B",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    binary: Option<Cow<'a, str>>,
}

impl<'a> BorrowedScalarAttribute<'a> {
    fn into_scalar(self) -> Option<Cow<'a, str>> {
        if let Some(value) = self.string {
            return Some(value);
        }
        if let Some(value) = self.number {
            return Some(value);
        }
        self.binary
    }
}

pub(super) fn alias_field(field: &str) -> Option<&'static str> {
    match field {
        ENTITY_TYPE_NAME_ALIAS => Some(ENTITY_TYPE_ATTR),
        CREATED_AT_ATTR => Some(CREATED_AT_ALIAS_ATTR),
        CREATED_AT_ALIAS_ATTR => Some(CREATED_AT_ATTR),
        UPDATED_AT_ATTR => Some(UPDATED_AT_ALIAS_ATTR),
        UPDATED_AT_ALIAS_ATTR => Some(UPDATED_AT_ATTR),
        EXPIRES_AT_ATTR => Some(EXPIRES_AT_ALIAS_ATTR),
        EXPIRES_AT_ALIAS_ATTR => Some(EXPIRES_AT_ATTR),
        _ => None,
    }
}

pub(super) type ScalarValues<'a> = SmallVec<[Option<Cow<'a, str>>; 8]>;

pub(super) fn parse_dynamo_scalar_fields<'a>(
    bytes: &'a [u8],
    fields: &[&str],
) -> StorageResult<ScalarValues<'a>> {
    scan_projection::<false, _>(bytes, |map| {
        let mut values: ScalarValues<'a> = smallvec::smallvec![None; fields.len()];
        // Only timestamp and entity-type fields need a fallback. Keep the
        // fallback separate so a direct value wins in either wire order.
        let mut aliases = fields
            .iter()
            .enumerate()
            .filter_map(|(index, field)| alias_field(field).map(|alias| (index, alias, None)))
            .collect::<SmallVec<[_; 4]>>();
        read_fields(map, |key, map| {
            let direct = fields
                .iter()
                .zip(&mut values)
                .find_map(|(field, slot)| (*field == key).then_some(slot));
            let fallbacks = aliases
                .iter_mut()
                .filter_map(|(_, alias, slot)| (*alias == key).then_some(slot));
            let mut slots = direct.into_iter().chain(fallbacks);
            let Some(first) = slots.next() else {
                return Ok(false);
            };
            if let Some(value) = map
                .next_value::<BorrowedScalarAttribute<'a>>()?
                .into_scalar()
            {
                for slot in slots {
                    *slot = Some(value.clone());
                }
                *first = Some(value);
            }
            Ok(true)
        })?;
        for (index, _, fallback) in aliases {
            if values[index].is_none() {
                values[index] = fallback;
            }
        }
        Ok(values)
    })
}

trait FieldProjection<'de>: Deserialize<'de> {
    type Value;

    const REJECT_DUPLICATE_FIELD: bool = false;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E>;
}

impl<'de> FieldProjection<'de> for AttributeValue {
    type Value = Self;

    const REJECT_DUPLICATE_FIELD: bool = true;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E> {
        Ok(Some(self))
    }
}

struct AttributeField<'a, P> {
    field: &'a str,
    projection: std::marker::PhantomData<P>,
}

impl<'de, P: FieldProjection<'de>> AttributeField<'_, P> {
    fn read(self, map: &mut SpanMap<'de>) -> StorageResult<Option<P::Value>> {
        let mut found = None;
        read_fields(map, |key, map| {
            if key != self.field {
                return Ok(false);
            }
            if P::REJECT_DUPLICATE_FIELD && found.is_some() {
                return Err(StorageError::internal(
                    "duplicate DynamoDB attribute name in wire item",
                ));
            }
            found = map.next_value::<P>()?.into_value::<serde_json::Error>()?;
            Ok(true)
        })?;
        Ok(found)
    }
}

fn parse_attribute_field<'de, const COMPLETE: bool, P: FieldProjection<'de>>(
    bytes: &'de [u8],
    field: &str,
) -> StorageResult<Option<P::Value>> {
    scan_projection::<COMPLETE, _>(bytes, |map| {
        AttributeField::<P> {
            field,
            projection: std::marker::PhantomData,
        }
        .read(map)
    })
}

#[derive(Deserialize)]
struct NumberAttributeProjection<'a> {
    #[serde(
        rename = "N",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    number: Option<Cow<'a, str>>,
}

impl<'de> FieldProjection<'de> for NumberAttributeProjection<'de> {
    type Value = i64;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E> {
        self.number
            .map(|raw| raw.parse::<i64>().map_err(E::custom))
            .transpose()
    }
}

/// The text of a Number attribute; other types have none.
#[derive(Deserialize)]
struct NumberTextProjection<'a> {
    #[serde(
        rename = "N",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    number: Option<Cow<'a, str>>,
}

impl<'de> FieldProjection<'de> for NumberTextProjection<'de> {
    type Value = Cow<'de, str>;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E> {
        Ok(self.number)
    }
}

pub(super) fn parse_dynamo_number_field_text<'a>(
    bytes: &'a [u8],
    field: &str,
) -> StorageResult<Option<Cow<'a, str>>> {
    parse_attribute_field::<false, NumberTextProjection<'_>>(bytes, field)
}

pub(super) fn parse_dynamo_number_field_i64(
    bytes: &[u8],
    field: &str,
) -> StorageResult<Option<i64>> {
    parse_attribute_field::<false, NumberAttributeProjection<'_>>(bytes, field)
}

#[derive(Deserialize)]
struct BoolAttributeProjection {
    #[serde(rename = "BOOL")]
    value: Option<bool>,
}

impl<'de> FieldProjection<'de> for BoolAttributeProjection {
    type Value = bool;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E> {
        Ok(self.value)
    }
}

pub(super) fn parse_dynamo_bool_field(bytes: &[u8], field: &str) -> StorageResult<Option<bool>> {
    parse_attribute_field::<false, BoolAttributeProjection>(bytes, field)
}

#[derive(Deserialize)]
struct StringAttributeProjection<'a> {
    #[serde(
        rename = "S",
        default,
        borrow,
        deserialize_with = "deserialize_optional_text"
    )]
    string: Option<Cow<'a, str>>,
}

impl<'de> FieldProjection<'de> for StringAttributeProjection<'de> {
    type Value = Cow<'de, str>;

    fn into_value<E: serde::de::Error>(self) -> Result<Option<Self::Value>, E> {
        Ok(self.string)
    }
}

pub(super) fn parse_dynamo_string_field<'a>(
    bytes: &'a [u8],
    field: &str,
) -> StorageResult<Option<Cow<'a, str>>> {
    parse_attribute_field::<false, StringAttributeProjection<'_>>(bytes, field)
}

pub(super) fn parse_dynamo_attribute_value_field(
    bytes: &[u8],
    field: &str,
) -> StorageResult<Option<AttributeValue>> {
    parse_attribute_field::<false, AttributeValue>(bytes, field)
}
