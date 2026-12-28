//! The table stamp: in single-table mode every stored item records the table
//! it was written to in [`TABLE_STAMP_ATTR`], and every read compares it with
//! the table it came from, then removes it, so callers never see the stamp. A
//! row that appears in another table (a key-layout or routing fault, a restore
//! under another name, a raw cross-table copy) then fails instead of being
//! decoded as that table's data.
//!
//! The stamp is an 8-byte binary identity: the first 8 bytes of SHA-256 over a
//! domain label and the table's resource name. `TableName` is the only table
//! identity every stamped write and read path holds (the catalog identity is
//! not threaded through the entity envelope), and the name is already the
//! identity the stamp checked. A 64-bit digest keeps distinct tables apart with
//! a birthday bound near 2^32 tables, and a collision only weakens this fault
//! check; it authorizes no access.

use std::borrow::Cow;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{
    Deserialize,
    de::{DeserializeSeed, MapAccess, Visitor},
};
use serde_json::value::RawValue;
use sha2::{Digest as _, Sha256};

use crate::{
    AttributeMap, AttributeValue, StorageError, StorageResult, TableName, WireItem,
    constants::{DEFAULT_PK_NAME, DEFAULT_SK_NAME, TABLE_STAMP_ATTR},
    dynamodb_binary::decode_base64_string,
    wire_item::text::BorrowedText,
};

const TABLE_STAMP_DOMAIN: &[u8] = b"aux-storage/table-stamp/v1\0";

/// The 8-byte identity stamped on every item of one table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableStamp([u8; 8]);

impl TableStamp {
    #[must_use]
    pub fn of(table: &TableName) -> Self {
        let digest = Sha256::new()
            .chain_update(TABLE_STAMP_DOMAIN)
            .chain_update(table.dynamodb_resource_name().as_bytes())
            .finalize();
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&digest[..8]);
        Self(bytes)
    }

    #[must_use]
    pub fn value(self) -> AttributeValue {
        AttributeValue::B(STANDARD.encode(self.0))
    }

    /// Whether the base64 payload of a binary attribute is this stamp.
    fn matches_encoded(self, encoded: &str) -> bool {
        decode_base64_string(encoded).is_ok_and(|bytes| bytes == self.0)
    }
}

/// The stamp value written to items of `table`.
#[must_use]
pub fn stamp_value(table: &TableName) -> AttributeValue {
    TableStamp::of(table).value()
}

/// Whether `value` is the stamp of `table`.
#[must_use]
pub fn is_stamp_of(table: &TableName, value: &AttributeValue) -> bool {
    matches!(value, AttributeValue::B(encoded) if TableStamp::of(table).matches_encoded(encoded))
}

/// Accept an item read from a table when it carries that table's `stamp`, then
/// remove the stamp so no caller, decoder or projection ever sees it. An item
/// holding `pk` and `sk` must carry a stamp; an item without both keys (a
/// projection that omits them, or a row of a table not keyed by `pk`/`sk`) is
/// checked only when it is stamped.
pub fn verify_and_strip_wire_item(stamp: TableStamp, item: &mut WireItem) -> StorageResult<()> {
    let WireItem::DynamoJson { data } = item;
    let (observation, stamp_span) = {
        let mut deserializer = serde_json::Deserializer::from_slice(data);
        ObservationSeed {
            expected: stamp,
            base: data.as_ptr().addr(),
        }
        .deserialize(&mut deserializer)?
    };
    observation.verify()?;
    if let Some(span) = stamp_span {
        let removed = span.removed_range(data);
        data.drain(removed);
    }
    Ok(())
}

/// [`verify_and_strip_wire_item`] for an item already decoded into an
/// attribute map, such as a write's returned image.
pub fn verify_and_strip_attribute_map(
    stamp: TableStamp,
    item: &mut AttributeMap,
) -> StorageResult<()> {
    let stored = item.remove(TABLE_STAMP_ATTR);
    Observation {
        has_partition_key: item.contains_key(DEFAULT_PK_NAME),
        has_sort_key: item.contains_key(DEFAULT_SK_NAME),
        stamp: match stored {
            None => Stamp::Missing,
            Some(AttributeValue::B(encoded)) if stamp.matches_encoded(&encoded) => Stamp::Matches,
            Some(_) => Stamp::Differs,
        },
    }
    .verify()
}

enum Stamp {
    Missing,
    Matches,
    Differs,
}

struct Observation {
    has_partition_key: bool,
    has_sort_key: bool,
    stamp: Stamp,
}

impl Observation {
    fn verify(self) -> StorageResult<()> {
        match self.stamp {
            Stamp::Matches => Ok(()),
            Stamp::Differs => Err(StorageError::internal(
                "stored item belongs to another table",
            )),
            Stamp::Missing if self.has_partition_key && self.has_sort_key => {
                Err(StorageError::internal("stored item has no table stamp"))
            }
            Stamp::Missing => Ok(()),
        }
    }
}

/// A stamp is a DynamoDB binary value; any other shape differs.
#[derive(Deserialize)]
struct StampBinary<'a> {
    #[serde(rename = "B", borrow)]
    encoded: Option<Cow<'a, str>>,
}

struct ObservationSeed {
    expected: TableStamp,
    /// Address of the first payload byte, so borrowed values give offsets.
    base: usize,
}

/// Where the stamp entry sits in the payload: the end of the value before it
/// (`None` when the stamp is the first entry) and the end of its own value.
struct StampSpan {
    previous_end: Option<usize>,
    end: usize,
}

impl StampSpan {
    /// The bytes to drain so the remaining payload is a valid object: the
    /// leading separator, key and value; or, for a first entry, the key, value
    /// and trailing separator.
    fn removed_range(&self, data: &[u8]) -> std::ops::Range<usize> {
        if let Some(previous_end) = self.previous_end {
            return previous_end..self.end;
        }
        let start = data
            .iter()
            .position(|byte| *byte == b'{')
            .map_or(0, |open| open + 1);
        let trailing = data
            .get(self.end..)
            .unwrap_or_default()
            .iter()
            .position(|byte| !byte.is_ascii_whitespace())
            .map_or(self.end, |offset| self.end + offset);
        let end = if data.get(trailing) == Some(&b',') {
            trailing + 1
        } else {
            self.end
        };
        start..end
    }
}

impl<'de> DeserializeSeed<'de> for ObservationSeed {
    type Value = (Observation, Option<StampSpan>);

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where D: serde::Deserializer<'de> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for ObservationSeed {
    type Value = (Observation, Option<StampSpan>);

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a dynamodb attribute map object")
    }

    fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
    where M: MapAccess<'de> {
        let mut observation = Observation {
            has_partition_key: false,
            has_sort_key: false,
            stamp: Stamp::Missing,
        };
        let mut stamp_span = None;
        let mut previous_end = None;
        while let Some(name) = map.next_key::<BorrowedText<'de>>()? {
            let value = map.next_value::<&'de RawValue>()?;
            let text = value.get();
            let end = text.as_ptr().addr().saturating_sub(self.base) + text.len();
            match name.0.as_ref() {
                TABLE_STAMP_ATTR => {
                    let stamp = serde_json::from_str::<StampBinary<'_>>(text)
                        .map_err(serde::de::Error::custom)?;
                    observation.stamp = if stamp
                        .encoded
                        .as_deref()
                        .is_some_and(|encoded| self.expected.matches_encoded(encoded))
                    {
                        Stamp::Matches
                    } else {
                        Stamp::Differs
                    };
                    stamp_span = Some(StampSpan { previous_end, end });
                }
                DEFAULT_PK_NAME => observation.has_partition_key = true,
                DEFAULT_SK_NAME => observation.has_sort_key = true,
                _ => {}
            }
            previous_end = Some(end);
        }
        Ok((observation, stamp_span))
    }
}
