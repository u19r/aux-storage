use std::borrow::Cow;

use serde::{Serialize, de::MapAccess, ser::SerializeMap};
use serde_json::value::RawValue;

use super::{
    WireItem,
    attribute_serializer::{write_json_string, write_number_attribute, write_string_attribute},
    projection::{ReadWireMap, json_error_position, parse_wire_map},
    stored_reader::StoredReader,
    text::BorrowedText,
};
use crate::{AttributeMap, StorageError, StorageResult};

pub(super) type RawAttributes<'a> = Vec<(Cow<'a, str>, &'a RawValue)>;

pub(super) fn parse_attributes<'a>(
    bytes: &'a [u8],
    excluded: &[&str],
) -> StorageResult<RawAttributes<'a>> {
    parse_wire_map::<true, _>(bytes, RawAttributeSelection(excluded))
        .map_err(|error| StorageError::internal(&json_error_position(&error)))
}

impl WireItem {
    /// Standard DynamoDB Streams emits a change only when an item's DynamoDB
    /// values differ. A stored response may reorder attributes and set members.
    pub fn has_same_dynamodb_values(&self, other: &Self) -> StorageResult<bool> {
        let left = self.dynamo_json_bytes()?;
        let right = other.dynamo_json_bytes()?;
        if left == right {
            return Ok(true);
        }
        let mut left = parse_attributes(&left, &[])?;
        let mut right = parse_attributes(&right, &[])?;
        if left.len() != right.len() {
            return Ok(false);
        }
        left.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        right.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for ((name, value), (other_name, other_value)) in left.into_iter().zip(right) {
            if name != other_name {
                return Ok(false);
            }
            if value.get() != other_value.get()
                && !crate::condition::dynamodb_attribute_values_equal(
                    &serde_json::from_str(value.get())?,
                    &serde_json::from_str(other_value.get())?,
                )
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Compare attribute representations, excluding the WireItem envelope.
    /// Different JSON ordering or whitespace conservatively counts as changed.
    pub fn has_same_attributes(&self, other: &Self) -> StorageResult<bool> {
        let left = self.dynamo_json_bytes()?;
        let right = other.dynamo_json_bytes()?;
        if left.len() != right.len() {
            return Ok(false);
        }
        if xxhash_rust::xxh3::xxh3_64(&left) != xxhash_rust::xxh3::xxh3_64(&right) {
            return Ok(false);
        }
        // A hash collision must never suppress a required projection write.
        Ok(left == right)
    }

    /// Replace or remove top-level values while retaining unselected wire
    /// attributes.
    pub fn with_attribute_updates(
        &self,
        removed: &[&str],
        replacements: &AttributeMap,
    ) -> StorageResult<Self> {
        let bytes = self.dynamo_json_bytes()?;
        update_attribute_bytes(&bytes, removed, replacements).map(Self::dynamo_json)
    }

    /// Append attributes the item is known not to hold, without reading or
    /// moving the others. Returns the appended bytes; `remove_appended` undoes
    /// it.
    pub fn append_absent_attributes(&mut self, additions: &AttributeMap) -> StorageResult<Vec<u8>> {
        let Self::DynamoJson { data } = self;
        let kept = data
            .trim_ascii_end()
            .strip_suffix(b"}")
            .map(|open| (open.len(), open.trim_ascii().len() == 1))
            .ok_or_else(|| StorageError::internal("wire item is not a JSON object"))?;
        let (kept, is_empty) = kept;
        let mut appended = Vec::with_capacity(64);
        for (index, (name, value)) in additions.iter().enumerate() {
            if index > 0 || !is_empty {
                appended.push(b',');
            }
            serde_json::to_writer(&mut appended, name)?;
            appended.push(b':');
            serde_json::to_writer(&mut appended, value)?;
        }
        appended.push(b'}');
        data.truncate(kept);
        data.extend_from_slice(&appended);
        Ok(appended)
    }

    /// Whether the item ends with bytes `append_absent_attributes` returned;
    /// if so, they are removed.
    pub fn remove_appended(&mut self, appended: &[u8]) -> bool {
        let Self::DynamoJson { data } = self;
        let Some(kept) = data.strip_suffix(appended).map(<[u8]>::len) else {
            return false;
        };
        data.truncate(kept);
        data.push(b'}');
        true
    }

    pub fn dynamo_json_bytes(&self) -> StorageResult<Cow<'_, [u8]>> {
        match self {
            Self::DynamoJson { data } => Ok(Cow::Borrowed(data)),
        }
    }
}

pub(super) fn update_attribute_bytes(
    bytes: &[u8],
    removed: &[&str],
    replacements: &AttributeMap,
) -> StorageResult<Vec<u8>> {
    let entries = parse_attributes(bytes, removed)?;
    let mut data = Vec::with_capacity(bytes.len());
    serde_json::to_writer(
        &mut data,
        &UpdatedAttributes {
            entries,
            replacements,
        },
    )
    .map_err(|error| StorageError::internal(&error.to_string()))?;
    Ok(data)
}

struct RawAttributeSelection<'a>(&'a [&'a str]);

impl<'de> ReadWireMap<'de> for RawAttributeSelection<'_> {
    const EXPECTED: &'static str = "a DynamoDB item";
    type Output = RawAttributes<'de>;

    fn read_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Output, M::Error> {
        let mut entries = Vec::new();
        while let Some(name) = map.next_key::<BorrowedText<'de>>()? {
            let value = map.next_value::<&RawValue>()?;
            if !self.0.contains(&name.0.as_ref()) {
                entries.push((name.0, value));
            }
        }
        Ok(entries)
    }
}

pub(super) struct UpdatedAttributes<'a> {
    pub entries: RawAttributes<'a>,
    pub replacements: &'a AttributeMap,
}

impl Serialize for UpdatedAttributes<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: serde::Serializer {
        let mut map = serializer.serialize_map(None)?;
        for (name, value) in &self.entries {
            if let Some(replacement) = self.replacements.get(name) {
                map.serialize_entry(name, replacement)?;
            } else {
                map.serialize_entry(name, value)?;
            }
        }
        for (name, value) in self.replacements.iter() {
            if !self.entries.iter().any(|(existing, _)| existing == name) {
                map.serialize_entry(name, value)?;
            }
        }
        map.end()
    }
}

/// Stitches entity metadata around an encoded payload: generated keys lead,
/// payload attributes not named by the metadata follow, then the remaining
/// metadata and the format version. Payload values are copied as stored
/// bytes.
pub(crate) fn merge_entity_bytes(
    payload: &[u8],
    metadata: &[(&'static str, Cow<'_, str>)],
    format_version: (&str, &str),
) -> StorageResult<Vec<u8>> {
    let is_key = |name: &str| crate::wire_attribute_priority(name, None).0 < 2;
    let mut data = Vec::with_capacity(payload.len() + 48 * (metadata.len() + 1));
    data.push(b'{');
    let name = |data: &mut Vec<u8>, name: &str| {
        if data.len() > 1 {
            data.push(b',');
        }
        write_json_string(data, name);
        data.push(b':');
    };
    for (key, value) in metadata.iter().filter(|(key, _)| is_key(key)) {
        name(&mut data, key);
        write_string_attribute(&mut data, value);
    }
    let malformed = |_| StorageError::internal("entity payload is not a wire item");
    let mut reader = StoredReader::new(payload, 0);
    reader.consume_byte(b'{').map_err(malformed)?;
    let mut is_first = true;
    while reader
        .next_member(std::mem::take(&mut is_first), b'}')
        .map_err(malformed)?
    {
        let key = reader.read_string().map_err(malformed)?;
        reader.consume_byte(b':').map_err(malformed)?;
        reader.peek().map_err(malformed)?;
        let start = reader.position();
        reader.skip_value().map_err(malformed)?;
        if key == format_version.0 || metadata.iter().any(|(name, _)| *name == key) {
            continue;
        }
        name(&mut data, &key);
        data.extend_from_slice(&payload[start..reader.position()]);
    }
    for (key, value) in metadata.iter().filter(|(key, _)| !is_key(key)) {
        name(&mut data, key);
        write_string_attribute(&mut data, value);
    }
    name(&mut data, format_version.0);
    write_number_attribute(&mut data, &format_version.1);
    data.push(b'}');
    Ok(data)
}
