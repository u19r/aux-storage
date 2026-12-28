use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::{
    AttributeValue, AttributeValueLookup, KeyAttributes, StorageResult,
    normalize_key_attribute_value_for_write, verify_key_attributes,
};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct AttributeMapEntry {
    pub name: String,
    pub value: AttributeValue,
}

#[derive(Clone, Default)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[cfg_attr(feature = "openapi", schema(value_type = HashMap<String, AttributeValue>))]
/// Equality treats attributes as a map; iteration and serialization retain
/// insertion order.
pub struct AttributeMap(Vec<AttributeMapEntry>);

macro_rules! impl_attribute_map_storage {
    (
        $map:ident,
        $entry:ident,
        $storage:ident,
        $capacity:literal,
        $expected:literal,
        $duplicate:literal
    ) => {
        impl PartialEq for $map {
            fn eq(&self, other: &Self) -> bool {
                self.len() == other.len()
                    && self
                        .iter()
                        .all(|(name, value)| other.get(name) == Some(value))
            }
        }

        impl $map {
            #[must_use]
            pub fn new() -> Self {
                Self(Default::default())
            }

            #[must_use]
            pub fn with_capacity(capacity: usize) -> Self {
                Self($storage::with_capacity(capacity))
            }

            pub fn insert(&mut self, name: impl Into<String>, value: $crate::AttributeValue) {
                let name = name.into();
                if let Some(attribute) = self.0.iter_mut().find(|attribute| attribute.name == name)
                {
                    attribute.value = value;
                    return;
                }
                self.0.push($entry { name, value });
            }

            #[must_use]
            pub fn get(&self, name: &str) -> Option<&$crate::AttributeValue> {
                self.0
                    .iter()
                    .find(|attribute| attribute.name == name)
                    .map(|attribute| &attribute.value)
            }

            pub fn get_mut(&mut self, name: &str) -> Option<&mut $crate::AttributeValue> {
                self.0
                    .iter_mut()
                    .find(|attribute| attribute.name == name)
                    .map(|attribute| &mut attribute.value)
            }

            #[must_use]
            pub fn contains_key(&self, name: &str) -> bool {
                self.get(name).is_some()
            }

            #[must_use]
            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }

            #[must_use]
            pub fn len(&self) -> usize {
                self.0.len()
            }

            pub fn iter(&self) -> impl Iterator<Item = (&str, &$crate::AttributeValue)> {
                self.0
                    .iter()
                    .map(|attribute| (attribute.name.as_str(), &attribute.value))
            }
        }

        // TODO: benchmark output-buffer capacity and string escaping in complete
        // response serialization.
        impl serde::Serialize for $map {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where S: serde::Serializer {
                use serde::ser::SerializeMap as _;
                let mut map = serializer.serialize_map(Some(self.len()))?;
                for attribute in &self.0 {
                    map.serialize_entry(&attribute.name, &attribute.value)?;
                }
                map.end()
            }
        }

        impl<'de> serde::Deserialize<'de> for $map {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where D: serde::Deserializer<'de> {
                struct AttributeVisitor;
                impl<'de> serde::de::Visitor<'de> for AttributeVisitor {
                    type Value = $map;

                    fn expecting(
                        &self,
                        formatter: &mut std::fmt::Formatter<'_>,
                    ) -> std::fmt::Result {
                        formatter.write_str($expected)
                    }

                    fn visit_map<M>(self, mut access: M) -> Result<Self::Value, M::Error>
                    where M: serde::de::MapAccess<'de> {
                        let mut attributes =
                            $map::with_capacity(access.size_hint().unwrap_or($capacity));
                        while let Some(name) = access.next_key::<String>()? {
                            if attributes.get(&name).is_some() {
                                return Err(serde::de::Error::custom($duplicate));
                            }
                            let value = access.next_value::<$crate::AttributeValue>()?;
                            attributes.0.push($entry { name, value });
                        }
                        Ok(attributes)
                    }
                }
                deserializer.deserialize_map(AttributeVisitor)
            }
        }

        impl FromIterator<(String, $crate::AttributeValue)> for $map {
            fn from_iter<T: IntoIterator<Item = (String, $crate::AttributeValue)>>(
                iter: T,
            ) -> Self {
                let iterator = iter.into_iter();
                let mut attributes = Self::with_capacity(iterator.size_hint().0);
                for (name, value) in iterator {
                    attributes.insert(name, value);
                }
                attributes
            }
        }
    };
}

pub(crate) use impl_attribute_map_storage;

impl_attribute_map_storage!(
    AttributeMap,
    AttributeMapEntry,
    Vec,
    8,
    "a DynamoDB attribute map",
    "duplicate DynamoDB attribute name"
);

impl Eq for AttributeMap {}

impl AttributeMap {
    pub fn from_dynamo_json(data: &[u8]) -> StorageResult<Self> {
        serde_json::from_slice(data).map_err(|error| {
            crate::StorageError::internal(&format!(
                "decode wire item attributes failed: {:?} at {}:{}",
                error.classify(),
                error.line(),
                error.column()
            ))
        })
    }

    pub fn remove(&mut self, name: &str) -> Option<AttributeValue> {
        let index = self.0.iter().position(|attribute| attribute.name == name)?;
        Some(self.0.remove(index).value)
    }

    /// Build from entries whose names are already distinct (keys of another
    /// map). Skips the per-insert name scan of `insert`.
    #[must_use]
    pub fn from_distinct(entries: impl IntoIterator<Item = (String, AttributeValue)>) -> Self {
        Self(
            entries
                .into_iter()
                .map(|(name, value)| AttributeMapEntry { name, value })
                .collect(),
        )
    }

    pub fn get_or_insert_with(
        &mut self,
        name: &str,
        default: impl FnOnce() -> AttributeValue,
    ) -> &mut AttributeValue {
        let index = match self.0.iter().position(|attribute| attribute.name == name) {
            Some(index) => index,
            None => {
                self.0.push(AttributeMapEntry {
                    name: name.to_owned(),
                    value: default(),
                });
                self.0.len() - 1
            }
        };
        &mut self.0[index].value
    }

    pub fn normalize_for_write(&mut self) -> bool {
        let mut changed = false;
        for attribute in &mut self.0 {
            changed |=
                crate::dynamodb_limits::normalize_attribute_value_for_write(&mut attribute.value);
        }
        changed
    }

    /// Complete an item with its physically addressed key and reject rows
    /// whose stored key attributes disagree with that address.
    pub fn with_verified_keys(mut self, key: &KeyAttributes) -> StorageResult<Self> {
        if verify_key_attributes(key, |name| Ok(self.get(name).cloned()))? {
            return Ok(self);
        }
        for (name, value) in key.iter() {
            if !self.contains_key(name) {
                self.insert(name, normalize_key_attribute_value_for_write(value));
            }
        }
        Ok(self)
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|attribute| attribute.name.as_str())
    }

    pub fn values(&self) -> impl Iterator<Item = &AttributeValue> {
        self.0.iter().map(|attribute| &attribute.value)
    }

    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut AttributeValue> {
        self.0.iter_mut().map(|attribute| &mut attribute.value)
    }

    #[must_use]
    pub fn to_hashmap(&self) -> HashMap<String, AttributeValue> {
        self.iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    #[must_use]
    pub fn into_hashmap(self) -> HashMap<String, AttributeValue> {
        self.0
            .into_iter()
            .map(|attribute| (attribute.name, attribute.value))
            .collect()
    }

    /// Retain entries in their existing wire order without rebuilding the
    /// map through `insert`, which would rescan earlier names.
    pub fn retain<F>(&mut self, mut keep: F)
    where F: FnMut(&str, &AttributeValue) -> bool {
        self.0
            .retain(|entry| keep(entry.name.as_str(), &entry.value));
    }

    pub(crate) fn order_single_table_attributes(&mut self, indexers: &[crate::EntityIndexer]) {
        self.0.sort_unstable_by(|left, right| {
            let priority = |name: &str| {
                let ordinal = indexers
                    .iter()
                    .find(|indexer| indexer.attribute_name() == name)
                    .map(|indexer| usize::from(indexer.ordinal()));
                crate::wire_attribute_priority(name, ordinal)
            };
            priority(&left.name)
                .cmp(&priority(&right.name))
                .then_with(|| left.name.cmp(&right.name))
        });
    }
}

// VecMap already enforces unique names; conversion need not re-scan them.
impl From<crate::VecMap<&str, AttributeValue>> for AttributeMap {
    fn from(value: crate::VecMap<&str, AttributeValue>) -> Self {
        Self(
            value
                .into_iter()
                .map(|(name, value)| AttributeMapEntry {
                    name: name.to_owned(),
                    value,
                })
                .collect(),
        )
    }
}

impl From<HashMap<String, AttributeValue>> for AttributeMap {
    fn from(value: HashMap<String, AttributeValue>) -> Self {
        let attributes = value
            .into_iter()
            .map(|(name, value)| AttributeMapEntry { name, value })
            .collect();
        Self(attributes)
    }
}

impl From<&HashMap<String, AttributeValue>> for AttributeMap {
    fn from(value: &HashMap<String, AttributeValue>) -> Self {
        value
            .iter()
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect()
    }
}

impl From<&KeyAttributes> for AttributeMap {
    fn from(value: &KeyAttributes) -> Self {
        value
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }
}

impl From<AttributeMap> for HashMap<String, AttributeValue> {
    fn from(value: AttributeMap) -> Self {
        value.into_hashmap()
    }
}

impl IntoIterator for AttributeMap {
    type IntoIter = std::vec::IntoIter<AttributeMapEntry>;
    type Item = AttributeMapEntry;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl AttributeValueLookup for AttributeMap {
    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue> {
        self.get(name)
    }

    fn attribute_count(&self) -> usize {
        self.len()
    }
}
