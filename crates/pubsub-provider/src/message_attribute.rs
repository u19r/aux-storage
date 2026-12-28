//! SNS attributes retain one logical type and value through durable delivery.

use std::borrow::Cow;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::{
    Deserialize, Deserializer, Serialize, Serializer, de::Error as _, ser::SerializeStruct as _,
};

use crate::{PubsubError, PubsubResult, PubsubValidationKind};

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub enum MessageAttribute {
    String(String),
    StringArray(String),
    Number(String),
    Binary(Vec<u8>),
    CheckedNumber(CheckedNumber),
    Custom(DeclaredMessageAttribute),
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct CheckedNumber {
    original: String,
    canonical: String,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct DeclaredMessageAttribute {
    data_type: String,
    attribute: Box<MessageAttribute>,
}

impl From<String> for MessageAttribute {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl MessageAttribute {
    pub fn try_from_wire(data_type: &str, value: String) -> PubsubResult<Self> {
        let base_type = data_type
            .split_once('.')
            .map_or(data_type, |(base, _)| base);
        let mut attribute = match if data_type == "String.Array" {
            data_type
        } else {
            base_type
        } {
            "String" => Self::String(value),
            "String.Array" => Self::StringArray(value),
            "Number" => Self::Number(value),
            "Binary" => Self::Binary(STANDARD.decode(value).map_err(|_| invalid_attribute())?),
            _ => return Err(invalid_attribute()),
        };
        attribute.validate()?;
        if data_type != attribute.data_type() {
            attribute = Self::Custom(DeclaredMessageAttribute {
                data_type: data_type.to_owned(),
                attribute: Box::new(attribute),
            });
        }
        Ok(attribute)
    }

    pub fn data_type(&self) -> &str {
        match self {
            Self::String(_) => "String",
            Self::StringArray(_) => "String.Array",
            Self::Number(_) => "Number",
            Self::Binary(_) => "Binary",
            Self::CheckedNumber(_) => "Number",
            Self::Custom(attribute) => &attribute.data_type,
        }
    }

    pub fn canonical_number(&self) -> Option<&str> {
        match self.base_attribute() {
            Self::CheckedNumber(value) => Some(&value.canonical),
            Self::Number(value) => Some(value),
            _ => None,
        }
    }

    pub fn base_attribute(&self) -> &Self {
        match self {
            Self::Custom(attribute) => attribute.attribute.base_attribute(),
            other => other,
        }
    }

    pub fn wire_value(&self) -> Cow<'_, str> {
        match self {
            Self::String(value) | Self::StringArray(value) | Self::Number(value) => {
                Cow::Borrowed(value)
            }
            Self::Binary(value) => Cow::Owned(STANDARD.encode(value)),
            Self::CheckedNumber(value) => Cow::Borrowed(&value.original),
            Self::Custom(attribute) => attribute.attribute.wire_value(),
        }
    }

    pub fn byte_len(&self) -> usize {
        match self {
            Self::String(value) | Self::StringArray(value) | Self::Number(value) => value.len(),
            Self::Binary(value) => value.len(),
            Self::CheckedNumber(value) => value.original.len(),
            Self::Custom(attribute) => attribute.attribute.byte_len(),
        }
    }

    pub(crate) fn validate(&mut self) -> PubsubResult<()> {
        if self.byte_len() == 0 {
            return Err(invalid_attribute());
        }
        match self {
            Self::Number(value) => {
                let canonical = validate_number(value)?;
                *self = Self::CheckedNumber(CheckedNumber {
                    original: std::mem::take(value),
                    canonical,
                });
                Ok(())
            }
            Self::StringArray(_) | Self::CheckedNumber(_) | Self::Custom(_) => Ok(()),
            Self::String(value) if value.chars().any(|character| u32::from(character) > 0xffff) => {
                Err(invalid_attribute())
            }
            Self::String(_) | Self::Binary(_) => Ok(()),
        }
    }
}

// Store the declared type and its original wire text once. Rebuild
// derived numeric values on read and encode binary as base64, not a JSON
// integer array. The same decoder checks API and persisted attributes.
impl Serialize for MessageAttribute {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_struct("MessageAttribute", 2)?;
        fields.serialize_field("Type", self.data_type())?;
        fields.serialize_field("Value", self.wire_value().as_ref())?;
        fields.end()
    }
}

impl<'de> Deserialize<'de> for MessageAttribute {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Attribute {
            #[serde(rename = "Type")]
            data_type: String,
            #[serde(rename = "Value")]
            value: String,
        }
        let field = Attribute::deserialize(deserializer)?;
        Self::try_from_wire(&field.data_type, field.value)
            .map_err(|_| D::Error::custom("invalid stored SNS attribute"))
    }
}

fn validate_number(value: &str) -> PubsubResult<String> {
    let canonical = storage_types::canonical_sqs_number(value).map_err(|error| {
        let kind = match error {
            storage_types::DynamodbNumberError::Precision => {
                PubsubValidationKind::MessageAttributeNumberPrecision
            }
            storage_types::DynamodbNumberError::Underflow
            | storage_types::DynamodbNumberError::Overflow
            | storage_types::DynamodbNumberError::ExponentOutOfRange
            | storage_types::DynamodbNumberError::AdjustedExponentOutOfRange => {
                PubsubValidationKind::MessageAttributeNumberScale
            }
            _ => PubsubValidationKind::MessageAttributeNumberParse,
        };
        PubsubError::validation_with_detail(kind, value)
    })?;
    // The shared decimal parser includes 10^126 for SQS. SNS excludes that
    // endpoint; after its magnitude check it is the only canonical integer with
    // 127 digits.
    let magnitude = canonical.trim_start_matches('-');
    if !magnitude.contains('.') && magnitude.len() == 127 {
        return Err(PubsubError::validation_with_detail(
            PubsubValidationKind::MessageAttributeNumberScale,
            value,
        ));
    }
    Ok(canonical)
}

fn invalid_attribute() -> PubsubError {
    PubsubError::validation(PubsubValidationKind::InvalidMessageAttribute)
}

impl crate::PublishRequest {
    pub fn payload_bytes(&self) -> usize {
        self.message.len()
            + self
                .message_attributes
                .iter()
                .map(|(name, value)| name.len() + value.data_type().len() + value.byte_len())
                .sum::<usize>()
    }

    pub(crate) fn validate_message(&self) -> PubsubResult<()> {
        if self.message.is_empty() {
            return Err(PubsubError::validation(PubsubValidationKind::EmptyMessage));
        }
        if self.subject.as_ref().is_some_and(|subject| {
            subject.trim().is_empty()
                || subject.chars().count() > crate::constants::SNS_SUBJECT_CHARACTER_LIMIT
                || subject
                    .chars()
                    .any(|character| character.is_control() && character != '\t')
        }) {
            return Err(PubsubError::validation(
                PubsubValidationKind::InvalidSubject,
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_message_attributes(&mut self) -> PubsubResult<()> {
        for (name, value) in &mut self.message_attributes {
            validate_attribute_name(name)?;
            value
                .validate()
                .map_err(|error| error.for_message_attribute(name))?;
        }
        Ok(())
    }
}

fn validate_attribute_name(name: &str) -> PubsubResult<()> {
    let lower = name.to_ascii_lowercase();
    let rule = |text: &str| {
        Err(PubsubError::validation_with_detail(
            PubsubValidationKind::MessageAttributeRule,
            text,
        ))
    };
    if name.len() > crate::constants::SNS_MAX_ATTRIBUTE_NAME_BYTES {
        return rule("Length of message attribute name must be less than 256 bytes.");
    }
    if lower.starts_with("aws.") || lower.starts_with("amazon.") {
        return rule(
            "Message attribute names starting with 'AWS.' or 'Amazon.' are reserved for use by \
             Amazon.",
        );
    }
    if name.starts_with('.') {
        return rule("Invalid message attribute name starting with character '.' was found.");
    }
    if name.ends_with('.') {
        return rule("Invalid message attribute name ending with character '.' was found.");
    }
    if name.contains("..") {
        return rule("Message attribute name can not have successive '.' character.");
    }
    if name.is_empty() {
        return Err(invalid_attribute());
    }
    if let Some(character) = name
        .chars()
        .find(|character| !character.is_alphanumeric() && !matches!(character, '_' | '-' | '.'))
    {
        return rule(&format!(
            "Invalid non-alphanumeric character '#x{:X}' was found in the message attribute name. \
             Can only include alphanumeric characters, hyphens, underscores, or dots.",
            u32::from(character)
        ));
    }
    Ok(())
}
