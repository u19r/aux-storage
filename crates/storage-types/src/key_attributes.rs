use std::{borrow::Cow, collections::HashMap};

use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap};
use smallvec::SmallVec;

use crate::{AttributeValue, StorageError, StorageResult, dynamodb_binary::canonical_binary_text};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct KeyAttribute {
    pub name: String,
    pub value: AttributeValue,
}

#[derive(Clone, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[cfg_attr(feature = "openapi", schema(value_type = HashMap<String, AttributeValue>))]
/// Equality treats key attributes as a map; iteration and serialization retain
/// insertion order.
pub struct KeyAttributes(SmallVec<[KeyAttribute; 2]>);

crate::attribute_map::impl_attribute_map_storage!(
    KeyAttributes,
    KeyAttribute,
    SmallVec,
    2,
    "a DynamoDB key attribute map",
    "duplicate DynamoDB key attribute name"
);

/// The first key schema element that an item lacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissingKeyAttribute<'s> {
    pub name: &'s str,
}

/// The one key extractor: each schema element with its item value, in schema
/// order. The first absent element ends the walk with its name.
pub struct SchemaKeyValues<'s, 'i, L: ?Sized> {
    schema: std::slice::Iter<'s, crate::KeySchemaElement>,
    item: &'i L,
}

impl<'s, 'i, L> Iterator for SchemaKeyValues<'s, 'i, L>
where L: AttributeValueLookup + ?Sized
{
    type Item = Result<(&'s crate::KeySchemaElement, &'i AttributeValue), MissingKeyAttribute<'s>>;

    fn next(&mut self) -> Option<Self::Item> {
        let element = self.schema.next()?;
        Some(
            self.item
                .get_attribute_value(&element.attribute_name)
                .map(|value| (element, value))
                .ok_or(MissingKeyAttribute {
                    name: &element.attribute_name,
                }),
        )
    }
}

pub fn schema_key_values<'s, 'i, L>(
    schema: &'s [crate::KeySchemaElement],
    item: &'i L,
) -> SchemaKeyValues<'s, 'i, L>
where
    L: AttributeValueLookup + ?Sized,
{
    SchemaKeyValues {
        schema: schema.iter(),
        item,
    }
}

impl KeyAttributes {
    /// Clone only the key components named by `schema`.
    pub fn from_schema<'s>(
        schema: &'s [crate::KeySchemaElement],
        item: &(impl AttributeValueLookup + ?Sized),
    ) -> Result<Self, MissingKeyAttribute<'s>> {
        let mut keys = Self::with_capacity(schema.len());
        for entry in schema_key_values(schema, item) {
            let (element, value) = entry?;
            keys.insert(element.attribute_name.clone(), value.clone());
        }
        Ok(keys)
    }

    /// Normalize owned write keys after validation, before native or original
    /// preparation.
    pub fn normalize_for_write(&mut self) {
        for attribute in &mut self.0 {
            crate::dynamodb_limits::normalize_attribute_value_for_write(&mut attribute.value);
        }
    }

    /// Validate source keys when their historical hash/range schema is
    /// unavailable. Exact table binding still owns component names, types
    /// and the sort-key limit.
    pub fn validate_source_components(&self) -> StorageResult<()> {
        if !matches!(self.len(), 1 | 2) {
            return Err(StorageError::invalid_or_missing_key());
        }
        for (name, value) in self.iter() {
            crate::dynamodb_limits::validate_attribute_name(name, || {
                "Key attribute name".to_owned()
            })
            .map_err(StorageError::validation)?;
            crate::dynamodb_limits::validate_key_value_size(
                &crate::KeyType::Hash,
                name,
                value,
                None,
            )?;
        }
        Ok(())
    }

    pub fn canonical_dynamo_json(&self) -> Result<String, crate::ConversionError> {
        serde_json::to_string(&CanonicalKeyAttributes::try_from(self)?)
            .map_err(|err| crate::ConversionError::Serialization(err.to_string()))
    }
}

/// Compare two values used to address an item. Numeric key spellings such as
/// `1`, `1.0`, and `1E0` identify the same DynamoDB key; malformed numbers
/// remain validation errors instead of accidentally comparing equal.
pub fn key_attribute_values_match(
    left: &AttributeValue,
    right: &AttributeValue,
) -> StorageResult<bool> {
    match (left, right) {
        (AttributeValue::N(left), AttributeValue::N(right)) => {
            let left = crate::canonical_dynamodb_number(left).map_err(|error| {
                StorageError::validation(format!("Invalid numeric key: {error}"))
            })?;
            let right = crate::canonical_dynamodb_number(right).map_err(|error| {
                StorageError::validation(format!("Invalid numeric key: {error}"))
            })?;
            Ok(left == right)
        }
        (AttributeValue::B(left), AttributeValue::B(right)) => {
            Ok(canonical_binary_text(left) == canonical_binary_text(right))
        }
        _ => Ok(left == right),
    }
}

/// Verify every stored key component before any caller evaluates a condition.
/// The result is false only when at least one component is absent.
pub fn verify_key_attributes(
    key: &KeyAttributes,
    mut value_for_name: impl FnMut(&str) -> StorageResult<Option<AttributeValue>>,
) -> StorageResult<bool> {
    let mut complete = true;
    for (name, requested) in key.iter() {
        match value_for_name(name)? {
            Some(stored) if !key_attribute_values_match(&stored, requested)? => {
                return Err(StorageError::internal(&format!(
                    "Key attribute mismatch for {name}"
                )));
            }
            Some(_) => {}
            None => complete = false,
        }
    }
    Ok(complete)
}

/// The stored form of a key value.
#[must_use]
pub fn normalize_key_attribute_value_for_write(value: &AttributeValue) -> AttributeValue {
    let mut value = value.clone();
    crate::dynamodb_limits::normalize_attribute_value_for_write(&mut value);
    value
}

/// Canonicalize top-level `N` and `NS` values while preserving invalid
/// spellings for serializers whose validation runs separately.
pub fn canonicalize_top_level_number_value(value: &mut AttributeValue) {
    match value {
        AttributeValue::N(number) => {
            if let Ok(canonical) = crate::canonical_dynamodb_number(number) {
                *number = canonical;
            }
        }
        AttributeValue::NS(values) => {
            for number in values {
                if let Ok(canonical) = crate::canonical_dynamodb_number(number) {
                    *number = canonical;
                }
            }
        }
        _ => {}
    }
}

/// Sorted canonical Dynamo JSON, borrowing values except normalized numeric
/// keys.
pub struct CanonicalKeyAttributes<'a>(SmallVec<[(&'a str, Cow<'a, AttributeValue>); 2]>);

impl<'a> TryFrom<&'a KeyAttributes> for CanonicalKeyAttributes<'a> {
    type Error = crate::ConversionError;

    fn try_from(key: &'a KeyAttributes) -> Result<Self, Self::Error> {
        let mut canonical = SmallVec::new();
        for (name, value) in key.iter() {
            let value = match value {
                AttributeValue::N(number) => Cow::Owned(AttributeValue::N(
                    crate::canonical_dynamodb_number(number).map_err(|error| {
                        crate::ConversionError::Serialization(error.to_string())
                    })?,
                )),
                other => Cow::Borrowed(other),
            };
            canonical.push((name, value));
        }
        canonical.sort_unstable_by_key(|(name, _)| *name);
        Ok(Self(canonical))
    }
}

impl Serialize for CanonicalKeyAttributes<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: Serializer {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, value) in &self.0 {
            map.serialize_entry(name, value)?;
        }
        map.end()
    }
}

impl From<HashMap<String, AttributeValue>> for KeyAttributes {
    fn from(value: HashMap<String, AttributeValue>) -> Self {
        value.into_iter().collect()
    }
}

impl<const N: usize> From<[(String, AttributeValue); N]> for KeyAttributes {
    fn from(value: [(String, AttributeValue); N]) -> Self {
        value.into_iter().collect()
    }
}

impl IntoIterator for KeyAttributes {
    type IntoIter = smallvec::IntoIter<[KeyAttribute; 2]>;
    type Item = KeyAttribute;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

pub trait AttributeValueLookup {
    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue>;

    fn attribute_count(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.attribute_count() == 0
    }
}

impl<T> AttributeValueLookup for &T
where T: AttributeValueLookup + ?Sized
{
    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue> {
        (*self).get_attribute_value(name)
    }

    fn attribute_count(&self) -> usize {
        (*self).attribute_count()
    }
}

impl AttributeValueLookup for KeyAttributes {
    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue> {
        self.get(name)
    }

    fn attribute_count(&self) -> usize {
        self.len()
    }
}

// Legacy SQL/KV key validation still passes HashMap. New operation paths use
// AttributeMap or KeyAttributes; remove this implementation at their cutover.
impl AttributeValueLookup for HashMap<String, AttributeValue> {
    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue> {
        self.get(name)
    }

    fn attribute_count(&self) -> usize {
        self.len()
    }
}
