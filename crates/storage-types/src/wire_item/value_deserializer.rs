use std::{borrow::Cow, fmt};

use serde::de::{
    self, DeserializeSeed, Deserializer, EnumAccess, Expected, MapAccess, SeqAccess, Unexpected,
    VariantAccess, Visitor,
};

use super::stored_reader::{MalformedItem, StoredReader};

/// How stored text maps onto serde hints.
#[derive(Clone, Copy)]
pub(crate) enum TextMode {
    /// A JSON string: only string, identifier, enum and byte hints accept it.
    Text,
    /// A map key: also parses numeric and boolean hints, like `serde_json`
    /// keys.
    Key,
    /// A raw `S` or `N` scalar: `null`, booleans and JSON numbers keep their
    /// literal meaning; any other text is a string.
    Literal,
    /// A stored `N` member: a number, or a string when it is not valid JSON
    /// number text. String hints reject numbers, as plain JSON would.
    Number,
}

/// Deserializes one stored attribute straight from the item's `DynamoDB`
/// JSON, without an attribute tree or a plain-JSON copy. Strings without
/// escapes stay borrowed from the item bytes.
pub(crate) enum WireValueDeserializer<'a, 'de> {
    Text(Cow<'de, str>, TextMode),
    Bool(bool),
    Null,
    /// The attribute value at the reader's cursor.
    Stored(&'a mut StoredReader<'de>),
}

/// Allocation-free decode error. Stored item data never enters the message.
#[derive(Debug)]
pub(crate) struct WireDecodeError {
    kind: &'static str,
    name: &'static str,
}

impl WireDecodeError {
    const fn new(kind: &'static str) -> Self {
        Self { kind, name: "" }
    }
}

impl fmt::Display for WireDecodeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.name.is_empty() {
            formatter.write_str(self.kind)
        } else {
            write!(formatter, "{} `{}`", self.kind, self.name)
        }
    }
}

impl std::error::Error for WireDecodeError {}

impl From<MalformedItem> for WireDecodeError {
    #[cold]
    fn from(_: MalformedItem) -> Self {
        Self::new("malformed stored item")
    }
}

impl de::Error for WireDecodeError {
    fn custom<T: fmt::Display>(_message: T) -> Self {
        Self::new("invalid value")
    }

    fn invalid_type(_unexpected: Unexpected<'_>, _expected: &dyn Expected) -> Self {
        Self::new("invalid type")
    }

    fn invalid_value(_unexpected: Unexpected<'_>, _expected: &dyn Expected) -> Self {
        Self::new("invalid value")
    }

    fn invalid_length(_length: usize, _expected: &dyn Expected) -> Self {
        Self::new("invalid length")
    }

    fn unknown_variant(_variant: &str, _expected: &'static [&'static str]) -> Self {
        Self::new("unknown variant")
    }

    fn unknown_field(_field: &str, _expected: &'static [&'static str]) -> Self {
        Self::new("unknown field")
    }

    fn missing_field(name: &'static str) -> Self {
        Self {
            kind: "missing field",
            name,
        }
    }

    fn duplicate_field(name: &'static str) -> Self {
        Self {
            kind: "duplicate field",
            name,
        }
    }
}

pub(crate) fn is_json_whitespace(character: char) -> bool {
    matches!(character, ' ' | '\t' | '\n' | '\r')
}

type Result<T> = std::result::Result<T, WireDecodeError>;

const INVALID_TYPE: WireDecodeError = WireDecodeError::new("invalid type");

fn visit_text<'de, V: Visitor<'de>>(text: Cow<'de, str>, visitor: V) -> Result<V::Value> {
    match text {
        Cow::Borrowed(text) => visitor.visit_borrowed_str(text),
        Cow::Owned(text) => visitor.visit_string(text),
    }
}

fn visit_number<'de, V: Visitor<'de>>(number: &str, visitor: V) -> Result<V::Value> {
    Scalar::number(number)?.visit(visitor)
}

/// A decoded scalar. Classifying it needs no visitor, so every visitor shares
/// one copy of the parsing and only the final visitor call is generic.
enum Scalar<'de> {
    Unit,
    Bool(bool),
    U64(u64),
    I64(i64),
    F64(f64),
    Text(Cow<'de, str>),
}

impl<'de> Scalar<'de> {
    fn literal(text: Cow<'de, str>) -> Result<Self> {
        Ok(match text.trim_matches(is_json_whitespace) {
            "null" => Self::Unit,
            "true" => Self::Bool(true),
            "false" => Self::Bool(false),
            number if is_json_number(number) => return Self::number(number),
            _ => Self::Text(text),
        })
    }

    /// Mirrors `serde_json`: unsigned, then signed, then floating point.
    fn number(number: &str) -> Result<Self> {
        if let Ok(value) = number.parse::<u64>() {
            return Ok(Self::U64(value));
        }
        if let Ok(value) = number.parse::<i64>() {
            return Ok(Self::I64(value));
        }
        match number.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(Self::F64(value)),
            _ => Err(WireDecodeError::new("invalid number")),
        }
    }

    fn visit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self {
            Self::Unit => visitor.visit_unit(),
            Self::Bool(value) => visitor.visit_bool(value),
            Self::U64(value) => visitor.visit_u64(value),
            Self::I64(value) => visitor.visit_i64(value),
            Self::F64(value) => visitor.visit_f64(value),
            Self::Text(text) => visit_text(text, visitor),
        }
    }
}

/// Accepts exactly the JSON number grammar, which excludes `+1`, `.5`, `NaN`
/// and `inf` that Rust's parsers would otherwise accept.
fn is_json_number(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut index = usize::from(bytes.first() == Some(&b'-'));
    let digits = |index: &mut usize| {
        let start = *index;
        while bytes.get(*index).is_some_and(u8::is_ascii_digit) {
            *index += 1;
        }
        *index - start
    };
    let integer_start = index;
    match digits(&mut index) {
        0 => return false,
        length if length > 1 && bytes[integer_start] == b'0' => return false,
        _ => {}
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        if digits(&mut index) == 0 {
            return false;
        }
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        if digits(&mut index) == 0 {
            return false;
        }
    }
    index == bytes.len()
}

enum Tag {
    Text(TextMode),
    Bool,
    Null,
    List,
    Set(TextMode),
    Map,
}

/// Reads `{"TAG":` and the container opening of list, set and map values.
fn read_tag(reader: &mut StoredReader<'_>) -> Result<Tag> {
    reader.consume_byte(b'{')?;
    let tag = match &*reader.read_string()? {
        "S" | "B" => Tag::Text(TextMode::Text),
        "N" => Tag::Text(TextMode::Number),
        "BOOL" => Tag::Bool,
        "NULL" => Tag::Null,
        "L" => Tag::List,
        "SS" | "BS" => Tag::Set(TextMode::Text),
        "NS" => Tag::Set(TextMode::Number),
        "M" => Tag::Map,
        _ => return Err(MalformedItem.into()),
    };
    reader.consume_byte(b':')?;
    match tag {
        Tag::List | Tag::Set(_) => reader.consume_byte(b'[')?,
        Tag::Map => reader.consume_byte(b'{')?,
        _ => {}
    }
    Ok(tag)
}

/// A stored value whose tag has been read: either a scalar, or a container
/// whose members are still at the cursor.
enum Resolved<'a, 'de> {
    Scalar(WireValueDeserializer<'a, 'de>),
    Container(&'a mut StoredReader<'de>, Tag),
}

/// What `deserialize_any` gives its visitor.
enum Any<'a, 'de> {
    Scalar(Scalar<'de>),
    Map(&'a mut StoredReader<'de>),
    /// Set members are bare text of the given mode; list members are tagged.
    Seq(&'a mut StoredReader<'de>, Option<TextMode>),
}

impl<'a, 'de> Resolved<'a, 'de> {
    fn into_any(self) -> Result<Any<'a, 'de>> {
        let scalar = match self {
            Self::Scalar(WireValueDeserializer::Text(text, TextMode::Literal)) => {
                Scalar::literal(text)?
            }
            Self::Scalar(WireValueDeserializer::Text(text, TextMode::Number))
                if is_json_number(&text) =>
            {
                Scalar::number(&text)?
            }
            Self::Scalar(WireValueDeserializer::Text(text, _)) => Scalar::Text(text),
            Self::Scalar(WireValueDeserializer::Bool(value)) => Scalar::Bool(value),
            Self::Scalar(WireValueDeserializer::Null) => Scalar::Unit,
            Self::Scalar(WireValueDeserializer::Stored(_)) => return Err(INVALID_TYPE),
            Self::Container(reader, Tag::Map) => return Ok(Any::Map(reader)),
            Self::Container(reader, Tag::Set(mode)) => return Ok(Any::Seq(reader, Some(mode))),
            Self::Container(reader, _) => return Ok(Any::Seq(reader, None)),
        };
        Ok(Any::Scalar(scalar))
    }

    fn visit_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.into_any()? {
            Any::Scalar(scalar) => scalar.visit(visitor),
            Any::Map(reader) => {
                let mut entries = StoredMap {
                    reader,
                    is_first: true,
                    is_done: false,
                };
                let value = visitor.visit_map(&mut entries)?;
                entries.finish()?;
                Ok(value)
            }
            Any::Seq(reader, mode) => {
                let mut items = StoredSeq {
                    reader,
                    mode,
                    is_first: true,
                    is_done: false,
                };
                let value = visitor.visit_seq(&mut items)?;
                items.finish()?;
                Ok(value)
            }
        }
    }
}

impl<'a, 'de> WireValueDeserializer<'a, 'de> {
    fn resolve(self) -> Result<Resolved<'a, 'de>> {
        let Self::Stored(reader) = self else {
            return Ok(Resolved::Scalar(self));
        };
        let scalar = match read_tag(reader)? {
            Tag::Text(mode) => Self::Text(reader.read_string()?, mode),
            Tag::Bool => Self::Bool(reader.read_bool()?),
            Tag::Null if reader.read_bool()? => Self::Null,
            Tag::Null => return Err(INVALID_TYPE),
            container => return Ok(Resolved::Container(reader, container)),
        };
        reader.consume_byte(b'}')?;
        Ok(Resolved::Scalar(scalar))
    }

    fn is_null(&mut self) -> Result<bool> {
        Ok(match self {
            Self::Null => true,
            Self::Text(text, TextMode::Literal) => text.trim_matches(is_json_whitespace) == "null",
            Self::Stored(reader) => {
                let start = reader.position();
                let is_null = matches!(read_tag(reader), Ok(Tag::Null));
                reader.set_position(start);
                is_null
            }
            _ => false,
        })
    }
}

macro_rules! deserialize_number {
    ($($method:ident)*) => {$(
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
            match self.resolve()? {
                Resolved::Scalar(Self::Text(text, TextMode::Key)) if is_json_number(&text) => {
                    visit_number(&text, visitor)
                }
                Resolved::Scalar(Self::Text(_, TextMode::Key)) => Err(INVALID_TYPE),
                resolved => resolved.visit_any(visitor),
            }
        }
    )*};
}

impl<'de> Deserializer<'de> for WireValueDeserializer<'_, 'de> {
    type Error = WireDecodeError;

    serde::forward_to_deserialize_any! {
        seq tuple tuple_struct map struct
    }

    deserialize_number! {
        deserialize_i8 deserialize_i16 deserialize_i32 deserialize_i64 deserialize_i128
        deserialize_u8 deserialize_u16 deserialize_u32 deserialize_u64 deserialize_u128
        deserialize_f32 deserialize_f64
    }

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        self.resolve()?.visit_any(visitor)
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.resolve()? {
            Resolved::Scalar(Self::Text(text, TextMode::Key)) => match &*text {
                "true" => visitor.visit_bool(true),
                "false" => visitor.visit_bool(false),
                _ => Err(INVALID_TYPE),
            },
            resolved => resolved.visit_any(visitor),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        self.deserialize_str(visitor)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.resolve()? {
            Resolved::Scalar(Self::Text(text, mode)) if !matches!(mode, TextMode::Number) => {
                visit_text(text, visitor)
            }
            resolved => resolved.visit_any(visitor),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        self.deserialize_str(visitor)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        self.deserialize_str(visitor)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        match self.resolve()? {
            Resolved::Scalar(Self::Text(Cow::Borrowed(text), _)) => {
                visitor.visit_borrowed_bytes(text.as_bytes())
            }
            Resolved::Scalar(Self::Text(Cow::Owned(text), _)) => {
                visitor.visit_byte_buf(text.into_bytes())
            }
            resolved => resolved.visit_any(visitor),
        }
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(mut self, visitor: V) -> Result<V::Value> {
        if self.is_null()? {
            self.resolve()?;
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_unit<V: Visitor<'de>>(mut self, visitor: V) -> Result<V::Value> {
        if self.is_null()? {
            self.resolve()?;
            visitor.visit_unit()
        } else {
            Err(INVALID_TYPE)
        }
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value> {
        self.deserialize_unit(visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value> {
        match self.resolve()? {
            Resolved::Scalar(Self::Text(name, _)) => visitor.visit_enum(EnumVariant {
                name,
                content: None,
            }),
            Resolved::Container(reader, Tag::Map) => {
                if !reader.next_member(true, b'}')? {
                    return Err(INVALID_TYPE);
                }
                let name = reader.read_string()?;
                reader.consume_byte(b':')?;
                visitor.visit_enum(EnumVariant {
                    name,
                    content: Some(reader),
                })
            }
            _ => Err(INVALID_TYPE),
        }
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value> {
        if let Self::Stored(reader) = self {
            reader.skip_value()?;
        }
        visitor.visit_unit()
    }
}

/// Members of a stored list, or of a string or number set.
struct StoredSeq<'a, 'de> {
    reader: &'a mut StoredReader<'de>,
    /// Set members are bare strings; list members are tagged values.
    mode: Option<TextMode>,
    is_first: bool,
    is_done: bool,
}

impl StoredSeq<'_, '_> {
    fn finish(self) -> Result<()> {
        if !self.is_done && self.reader.next_member(self.is_first, b']')? {
            return Err(WireDecodeError::new("invalid length"));
        }
        Ok(self.reader.consume_byte(b'}')?)
    }
}

impl<'de> SeqAccess<'de> for StoredSeq<'_, 'de> {
    type Error = WireDecodeError;

    fn next_element_seed<T: DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Value>> {
        if self.is_done
            || !self
                .reader
                .next_member(std::mem::take(&mut self.is_first), b']')?
        {
            self.is_done = true;
            return Ok(None);
        }
        let element = match self.mode {
            Some(mode) => WireValueDeserializer::Text(self.reader.read_string()?, mode),
            None => WireValueDeserializer::Stored(&mut *self.reader),
        };
        seed.deserialize(element).map(Some)
    }
}

struct StoredMap<'a, 'de> {
    reader: &'a mut StoredReader<'de>,
    is_first: bool,
    is_done: bool,
}

impl StoredMap<'_, '_> {
    fn finish(self) -> Result<()> {
        if !self.is_done && self.reader.next_member(self.is_first, b'}')? {
            return Err(WireDecodeError::new("invalid length"));
        }
        Ok(self.reader.consume_byte(b'}')?)
    }
}

impl<'de> MapAccess<'de> for StoredMap<'_, 'de> {
    type Error = WireDecodeError;

    fn next_key_seed<K: DeserializeSeed<'de>>(&mut self, seed: K) -> Result<Option<K::Value>> {
        if self.is_done
            || !self
                .reader
                .next_member(std::mem::take(&mut self.is_first), b'}')?
        {
            self.is_done = true;
            return Ok(None);
        }
        let key = self.reader.read_string()?;
        self.reader.consume_byte(b':')?;
        seed.deserialize(WireValueDeserializer::Text(key, TextMode::Key))
            .map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value> {
        seed.deserialize(WireValueDeserializer::Stored(&mut *self.reader))
    }
}

struct EnumVariant<'a, 'de> {
    name: Cow<'de, str>,
    content: Option<&'a mut StoredReader<'de>>,
}

impl<'a, 'de> EnumAccess<'de> for EnumVariant<'a, 'de> {
    type Error = WireDecodeError;
    type Variant = VariantContent<'a, 'de>;

    fn variant_seed<V: DeserializeSeed<'de>>(self, seed: V) -> Result<(V::Value, Self::Variant)> {
        let variant = seed.deserialize(WireValueDeserializer::Text(self.name, TextMode::Key))?;
        Ok((variant, VariantContent(self.content)))
    }
}

/// Payload of an enum variant: absent for the string form, at the cursor for
/// the single-entry map form.
struct VariantContent<'a, 'de>(Option<&'a mut StoredReader<'de>>);

impl<'de> VariantContent<'_, 'de> {
    fn decode<T>(
        self,
        decode: impl FnOnce(WireValueDeserializer<'_, 'de>) -> Result<T>,
    ) -> Result<T> {
        let reader = self.0.ok_or(INVALID_TYPE)?;
        let value = decode(WireValueDeserializer::Stored(&mut *reader))?;
        // The variant map holds exactly one entry; then the `M` tag closes.
        reader.consume_byte(b'}')?;
        reader.consume_byte(b'}')?;
        Ok(value)
    }
}

impl<'de> VariantAccess<'de> for VariantContent<'_, 'de> {
    type Error = WireDecodeError;

    fn unit_variant(self) -> Result<()> {
        if self.0.is_none() {
            return Ok(());
        }
        self.decode(|value| <() as de::Deserialize>::deserialize(value))
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, seed: T) -> Result<T::Value> {
        self.decode(|value| seed.deserialize(value))
    }

    fn tuple_variant<V: Visitor<'de>>(self, _length: usize, visitor: V) -> Result<V::Value> {
        self.decode(|value| value.deserialize_any(visitor))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value> {
        self.decode(|value| value.deserialize_any(visitor))
    }
}
