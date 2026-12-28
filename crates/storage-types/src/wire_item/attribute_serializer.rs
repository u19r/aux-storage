use std::{borrow::Cow, fmt, io::Write as _, ops::Range};

use serde::ser::{self, Impossible, Serialize, Serializer};
use smallvec::SmallVec;

use crate::dynamodb_binary::SENTINEL_KEY;

/// Encode failure. Messages come from `Serialize` implementations, not from
/// the stored values.
#[derive(Debug)]
pub(crate) struct WireEncodeError(String);

impl fmt::Display for WireEncodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for WireEncodeError {}

impl ser::Error for WireEncodeError {
    #[cold]
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

type Result<T = ()> = std::result::Result<T, WireEncodeError>;

/// Writes `value` as one `DynamoDB` JSON attribute, byte-for-byte as
/// `serde_json::to_value` followed by the `AttributeValue` conversion and
/// its serialization would.
pub(crate) fn write_attribute<T: Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result {
    value.serialize(AttributeSerializer { out })
}

pub(crate) fn write_json_string(out: &mut Vec<u8>, text: &str) {
    // Writing into a `Vec` cannot fail and a `str` always serializes.
    let _ = serde_json::to_writer(&mut *out, text);
}

pub(crate) fn write_string_attribute(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(br#"{"S":"#);
    write_json_string(out, text);
    out.push(b'}');
}

pub(crate) fn write_number_attribute(out: &mut Vec<u8>, number: &dyn fmt::Display) {
    out.extend_from_slice(br#"{"N":""#);
    let _ = write!(out, "{number}");
    out.extend_from_slice(br#""}"#);
}

pub(crate) fn write_bool_attribute(out: &mut Vec<u8>, value: bool) {
    out.extend_from_slice(if value {
        br#"{"BOOL":true}"#
    } else {
        br#"{"BOOL":false}"#
    });
}

const NULL_ATTRIBUTE: &[u8] = br#"{"NULL":true}"#;

/// `serde_json` serializes an `arbitrary_precision` number and a `RawValue`
/// as single-field structs under these names; `to_value` reads them back
/// as a number and as parsed JSON.
const NUMBER_TOKEN: &str = "$serde_json::private::Number";
const RAW_VALUE_TOKEN: &str = "$serde_json::private::RawValue";

/// Numbers that `serde_json` formats specially (floats, 128-bit integers)
/// keep its exact text and range rules.
#[cold]
fn write_json_number(out: &mut Vec<u8>, value: serde_json::Result<serde_json::Value>) -> Result {
    match value.map_err(|err| WireEncodeError(err.to_string()))? {
        serde_json::Value::Number(number) => write_number_attribute(out, &number),
        _ => out.extend_from_slice(NULL_ATTRIBUTE),
    }
    Ok(())
}

fn write_variant_prefix(out: &mut Vec<u8>, variant: &str) {
    out.extend_from_slice(br#"{"M":{"#);
    write_json_string(out, variant);
    out.push(b':');
}

struct AttributeSerializer<'a> {
    out: &'a mut Vec<u8>,
}

macro_rules! serialize_integer {
    ($($method:ident: $type:ty)*) => {$(
        fn $method(self, value: $type) -> Result {
            write_number_attribute(self.out, &value);
            Ok(())
        }
    )*};
}

impl<'a> Serializer for AttributeSerializer<'a> {
    type Error = WireEncodeError;
    type Ok = ();
    type SerializeMap = MapWriter<'a>;
    type SerializeSeq = ListWriter<'a>;
    type SerializeStruct = MapWriter<'a>;
    type SerializeStructVariant = MapWriter<'a>;
    type SerializeTuple = ListWriter<'a>;
    type SerializeTupleStruct = ListWriter<'a>;
    type SerializeTupleVariant = ListWriter<'a>;

    serialize_integer! {
        serialize_i8: i8 serialize_i16: i16 serialize_i32: i32 serialize_i64: i64
        serialize_u8: u8 serialize_u16: u16 serialize_u32: u32 serialize_u64: u64
    }

    fn serialize_bool(self, value: bool) -> Result {
        write_bool_attribute(self.out, value);
        Ok(())
    }

    fn serialize_i128(self, value: i128) -> Result {
        write_json_number(self.out, serde_json::to_value(value))
    }

    fn serialize_u128(self, value: u128) -> Result {
        write_json_number(self.out, serde_json::to_value(value))
    }

    fn serialize_f32(self, value: f32) -> Result {
        write_json_number(self.out, serde_json::to_value(value))
    }

    fn serialize_f64(self, value: f64) -> Result {
        write_json_number(self.out, serde_json::to_value(value))
    }

    fn serialize_char(self, value: char) -> Result {
        self.serialize_str(value.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, value: &str) -> Result {
        write_string_attribute(self.out, value);
        Ok(())
    }

    fn serialize_bytes(self, value: &[u8]) -> Result {
        let mut list = self.serialize_seq(Some(value.len()))?;
        for byte in value {
            ser::SerializeSeq::serialize_element(&mut list, byte)?;
        }
        ser::SerializeSeq::end(list)
    }

    fn serialize_none(self) -> Result {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result {
        self.out.extend_from_slice(NULL_ATTRIBUTE);
        Ok(())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result {
        write_variant_prefix(self.out, variant);
        value.serialize(AttributeSerializer {
            out: &mut *self.out,
        })?;
        self.out.extend_from_slice(b"}}");
        Ok(())
    }

    fn serialize_seq(self, _length: Option<usize>) -> Result<ListWriter<'a>> {
        Ok(ListWriter::start(self.out, false))
    }

    fn serialize_tuple(self, length: usize) -> Result<ListWriter<'a>> {
        self.serialize_seq(Some(length))
    }

    fn serialize_tuple_struct(self, _name: &'static str, length: usize) -> Result<ListWriter<'a>> {
        self.serialize_seq(Some(length))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<ListWriter<'a>> {
        write_variant_prefix(self.out, variant);
        Ok(ListWriter::start(self.out, true))
    }

    fn serialize_map(self, _length: Option<usize>) -> Result<MapWriter<'a>> {
        Ok(MapWriter::start(self.out, false))
    }

    fn serialize_struct(self, name: &'static str, _length: usize) -> Result<MapWriter<'a>> {
        if name == NUMBER_TOKEN || name == RAW_VALUE_TOKEN {
            return Ok(MapWriter::token(self.out, name));
        }
        Ok(MapWriter::start(self.out, false))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _length: usize,
    ) -> Result<MapWriter<'a>> {
        write_variant_prefix(self.out, variant);
        Ok(MapWriter::start(self.out, true))
    }
}

struct ListWriter<'a> {
    out: &'a mut Vec<u8>,
    is_first: bool,
    is_variant: bool,
}

impl<'a> ListWriter<'a> {
    fn start(out: &'a mut Vec<u8>, is_variant: bool) -> Self {
        out.extend_from_slice(br#"{"L":["#);
        Self {
            out,
            is_first: true,
            is_variant,
        }
    }

    fn element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        if !std::mem::take(&mut self.is_first) {
            self.out.push(b',');
        }
        write_attribute(self.out, value)
    }

    fn finish(self) -> Result {
        self.out.extend_from_slice(b"]}");
        if self.is_variant {
            self.out.extend_from_slice(b"}}");
        }
        Ok(())
    }
}

impl ser::SerializeSeq for ListWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        self.element(value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

impl ser::SerializeTuple for ListWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_element<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        self.element(value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

impl ser::SerializeTupleStruct for ListWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        self.element(value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

impl ser::SerializeTupleVariant for ListWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_field<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        self.element(value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

struct MapEntry {
    key: Cow<'static, str>,
    /// `"key":value` without the separating comma.
    bytes: Range<usize>,
    value_start: usize,
}

/// Writes entries in call order, then restores the sorted key order that the
/// stored map form has, keeping the last value of a repeated key.
struct MapWriter<'a> {
    out: &'a mut Vec<u8>,
    map_start: usize,
    entries: SmallVec<[MapEntry; 8]>,
    pending_key: Option<Cow<'static, str>>,
    is_variant: bool,
    /// Set for the `serde_json` number and raw-value tokens.
    token: Option<&'static str>,
}

impl<'a> MapWriter<'a> {
    fn start(out: &'a mut Vec<u8>, is_variant: bool) -> Self {
        let map_start = out.len();
        out.extend_from_slice(br#"{"M":{"#);
        Self {
            out,
            map_start,
            entries: SmallVec::new(),
            pending_key: None,
            is_variant,
            token: None,
        }
    }

    fn token(out: &'a mut Vec<u8>, token: &'static str) -> Self {
        Self {
            map_start: out.len(),
            out,
            entries: SmallVec::new(),
            pending_key: None,
            is_variant: false,
            token: Some(token),
        }
    }

    #[cold]
    #[inline(never)]
    fn token_field(&mut self, token: &'static str, text: &str) -> Result {
        if token == NUMBER_TOKEN {
            write_number_attribute(self.out, &text);
            return Ok(());
        }
        let value = serde_json::from_str::<serde_json::Value>(text)
            .map_err(|err| WireEncodeError(err.to_string()))?;
        write_attribute(self.out, &value)
    }

    fn entry<T: Serialize + ?Sized>(&mut self, key: Cow<'static, str>, value: &T) -> Result {
        if !self.entries.is_empty() {
            self.out.push(b',');
        }
        let start = self.out.len();
        write_json_string(self.out, &key);
        self.out.push(b':');
        let value_start = self.out.len();
        write_attribute(self.out, value)?;
        self.entries.push(MapEntry {
            key,
            bytes: start..self.out.len(),
            value_start,
        });
        Ok(())
    }

    fn finish(mut self) -> Result {
        if self.token.is_some() {
            return Ok(());
        }
        if let [entry] = self.entries.as_slice()
            && entry.key == SENTINEL_KEY
            && self.out[entry.value_start..].starts_with(br#"{"S":"#)
        {
            let text = entry.value_start + br#"{"S":"#.len()..self.out.len() - 1;
            self.out
                .copy_within(text.clone(), self.map_start + br#"{"B":"#.len());
            self.out[self.map_start..self.map_start + br#"{"B":"#.len()]
                .copy_from_slice(br#"{"B":"#);
            self.out
                .truncate(self.map_start + br#"{"B":"#.len() + text.len());
            self.out.push(b'}');
        } else {
            if !self
                .entries
                .windows(2)
                .all(|pair| pair[0].key < pair[1].key)
            {
                self.reorder();
            }
            self.out.extend_from_slice(b"}}");
        }
        if self.is_variant {
            self.out.extend_from_slice(b"}}");
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn reorder(&mut self) {
        let body_start = self.map_start + br#"{"M":{"#.len();
        let written = self.out.split_off(body_start);
        self.entries.sort_by(|left, right| left.key.cmp(&right.key));
        let mut is_first = true;
        for (index, entry) in self.entries.iter().enumerate() {
            if self
                .entries
                .get(index + 1)
                .is_some_and(|next| next.key == entry.key)
            {
                continue;
            }
            if !std::mem::take(&mut is_first) {
                self.out.push(b',');
            }
            let bytes = entry.bytes.start - body_start..entry.bytes.end - body_start;
            self.out.extend_from_slice(&written[bytes]);
        }
    }
}

impl ser::SerializeMap for MapWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result {
        self.pending_key = Some(Cow::Owned(key.serialize(KeySerializer)?));
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result {
        let key = self
            .pending_key
            .take()
            .ok_or_else(|| WireEncodeError("map value without key".into()))?;
        self.entry(key, value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

impl ser::SerializeStruct for MapWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result {
        if let Some(token) = self.token {
            return self.token_field(token, &value.serialize(KeySerializer)?);
        }
        self.entry(Cow::Borrowed(key), value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

impl ser::SerializeStructVariant for MapWriter<'_> {
    type Error = WireEncodeError;
    type Ok = ();

    fn serialize_field<T: Serialize + ?Sized>(&mut self, key: &'static str, value: &T) -> Result {
        self.entry(Cow::Borrowed(key), value)
    }

    fn end(self) -> Result {
        self.finish()
    }
}

/// Map keys follow `serde_json`'s key rules: strings, and scalars written as
/// their text.
struct KeySerializer;

fn key_must_be_a_string() -> WireEncodeError {
    WireEncodeError("key must be a string".into())
}

macro_rules! serialize_key_display {
    ($($method:ident: $type:ty)*) => {$(
        fn $method(self, value: $type) -> Result<String> { Ok(value.to_string()) }
    )*};
}

macro_rules! serialize_key_float {
    ($($method:ident: $type:ty)*) => {$(
        fn $method(self, value: $type) -> Result<String> {
            match serde_json::to_value(value) {
                Ok(serde_json::Value::Number(number)) => Ok(number.to_string()),
                _ => Err(key_must_be_a_string()),
            }
        }
    )*};
}

impl Serializer for KeySerializer {
    type Error = WireEncodeError;
    type Ok = String;
    type SerializeMap = Impossible<String, WireEncodeError>;
    type SerializeSeq = Impossible<String, WireEncodeError>;
    type SerializeStruct = Impossible<String, WireEncodeError>;
    type SerializeStructVariant = Impossible<String, WireEncodeError>;
    type SerializeTuple = Impossible<String, WireEncodeError>;
    type SerializeTupleStruct = Impossible<String, WireEncodeError>;
    type SerializeTupleVariant = Impossible<String, WireEncodeError>;

    serialize_key_display! {
        serialize_bool: bool serialize_char: char serialize_str: &str
        serialize_i8: i8 serialize_i16: i16 serialize_i32: i32 serialize_i64: i64
        serialize_i128: i128 serialize_u8: u8 serialize_u16: u16 serialize_u32: u32
        serialize_u64: u64 serialize_u128: u128
    }

    serialize_key_float! { serialize_f32: f32 serialize_f64: f64 }

    fn serialize_bytes(self, _value: &[u8]) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_none(self) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, _value: &T) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_unit(self) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<String> {
        Ok(variant.to_owned())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<String> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _value: &T,
    ) -> Result<String> {
        Err(key_must_be_a_string())
    }

    fn serialize_seq(self, _length: Option<usize>) -> Result<Self::SerializeSeq> {
        Err(key_must_be_a_string())
    }

    fn serialize_tuple(self, _length: usize) -> Result<Self::SerializeTuple> {
        Err(key_must_be_a_string())
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeTupleStruct> {
        Err(key_must_be_a_string())
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeTupleVariant> {
        Err(key_must_be_a_string())
    }

    fn serialize_map(self, _length: Option<usize>) -> Result<Self::SerializeMap> {
        Err(key_must_be_a_string())
    }

    fn serialize_struct(
        self,
        _name: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeStruct> {
        Err(key_must_be_a_string())
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        _variant: &'static str,
        _length: usize,
    ) -> Result<Self::SerializeStructVariant> {
        Err(key_must_be_a_string())
    }
}
