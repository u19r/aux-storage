use std::collections::HashMap;

use base64::{Engine as _, engine::general_purpose::URL_SAFE};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    AttributeDefinition, AttributeValue, AttributeValueLookup, IndexName, KeyAttributeType,
    KeyAttributes, KeySchemaElement, KeyType, StorageError, StoredTableInfo, TableName,
    err_context,
};

#[derive(Debug, Error, Clone)]
pub enum ItemKeyEnum {
    #[error("Item key not a number")]
    Serialization(String),
    #[error("Item key not a number")]
    Deserialization(String),
    #[error("Item key validation error: {0}")]
    Validation(String),
}

err_context!(ItemKeyError, ItemKeyEnum);

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct TableKey {
    pub table_name: TableName,
    pub hash_key: AttributeValue,
    pub range_key: Option<AttributeValue>,
}

impl TableKey {
    #[must_use]
    pub fn new(
        table_name: TableName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
    ) -> Self {
        Self {
            table_name,
            hash_key,
            range_key,
        }
    }

    pub fn from_key_schema(
        table_name: TableName,
        key_schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
    ) -> Result<Self, ItemKeyError> {
        let (hash_key, range_key) = keys_for_schema(key_schema, item)?;
        Ok(Self::new(table_name, hash_key.clone(), range_key.cloned()))
    }

    pub fn validate_dynamodb_key(&self) -> Result<(), StorageError> {
        crate::dynamodb_limits::validate_table_key(self)
    }

    /// NOTE: Not sorted! Use for page token only
    pub fn hash_range_key_part(&self) -> Result<Vec<u8>, ItemKeyError> {
        hash_range_key_part_for_values(&self.hash_key, self.range_key.as_ref())
    }
}

/// Ordered values of a secondary index. Partition values precede sort values;
/// their positions correspond to the index schema within each key type.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(try_from = "IndexKeyComponents")]
pub struct IndexKeyValues {
    partition: Vec<AttributeValue>,
    sort: Vec<AttributeValue>,
}

#[derive(Deserialize)]
struct IndexKeyComponents {
    partition: Vec<AttributeValue>,
    sort: Vec<AttributeValue>,
}

impl TryFrom<IndexKeyComponents> for IndexKeyValues {
    type Error = ItemKeyError;

    fn try_from(components: IndexKeyComponents) -> Result<Self, Self::Error> {
        Self::try_new(components.partition, components.sort)
    }
}

impl IndexKeyValues {
    pub fn try_new(
        partition: Vec<AttributeValue>,
        sort: Vec<AttributeValue>,
    ) -> Result<Self, ItemKeyError> {
        if !(1..=4).contains(&partition.len()) || sort.len() > 4 {
            return Err(ItemKeyEnum::Validation(
                "Index keys require one to four partition and zero to four sort values".into(),
            )
            .into());
        }
        Ok(Self { partition, sort })
    }

    pub(super) fn from_single(hash: AttributeValue, range: Option<AttributeValue>) -> Self {
        Self {
            partition: vec![hash],
            sort: range.into_iter().collect(),
        }
    }

    #[must_use]
    pub fn partition(&self) -> &[AttributeValue] {
        &self.partition
    }

    #[must_use]
    pub fn sort(&self) -> &[AttributeValue] {
        &self.sort
    }

    pub fn from_key_schema(
        schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
    ) -> Result<Self, ItemKeyError> {
        let mut partition = Vec::new();
        let mut sort = Vec::new();
        for entry in crate::schema_key_values(schema, item) {
            let (field, value) = entry.map_err(|missing| {
                ItemKeyEnum::Validation(format!("Missing key attribute: {}", missing.name))
            })?;
            match field.key_type {
                KeyType::Hash => partition.push(value.clone()),
                KeyType::Range => sort.push(value.clone()),
            }
        }
        Self::try_new(partition, sort)
    }

    fn token_bytes(&self) -> Result<Vec<u8>, ItemKeyError> {
        let mut bytes = Vec::new();
        for value in self.partition.iter().chain(&self.sort) {
            ItemKey::append_length_prefixed_key(&mut bytes, scalar_key_str(value)?.as_bytes())?;
        }
        Ok(bytes)
    }
}

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct IndexKey {
    pub table_name: TableName,
    pub index_id: IndexName,
    pub values: IndexKeyValues,
    pub table_key: TableKey,
}

impl IndexKey {
    #[must_use]
    pub fn new(
        table_name: TableName,
        index_id: IndexName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
        table_key: TableKey,
    ) -> Self {
        Self {
            table_name,
            index_id,
            values: IndexKeyValues::from_single(hash_key, range_key),
            table_key,
        }
    }

    pub fn from_key_schema_for_index(
        table_name: TableName,
        table_key_schema: &[KeySchemaElement],
        index_id: &IndexName,
        index_key_schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
    ) -> Result<Option<Self>, ItemKeyError> {
        let Ok(values) = IndexKeyValues::from_key_schema(index_key_schema, item) else {
            return Ok(None);
        };
        let table_key = TableKey::from_key_schema(table_name.clone(), table_key_schema, item)?;
        Ok(Some(Self {
            table_name,
            index_id: index_id.clone(),
            values,
            table_key,
        }))
    }

    /// NOTE: Not sorted! Use for page token only
    pub fn hash_range_key_part(&self) -> Result<Vec<u8>, ItemKeyError> {
        let mut parts = self.values.token_bytes()?;
        parts.extend(self.table_key.hash_range_key_part()?);
        Ok(parts)
    }
}

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct IndexKeyPrefix {
    pub table_name: TableName,
    pub index_id: IndexName,
    pub(crate) values: IndexKeyValues,
    pub(crate) sort_key_count: usize,
}

impl IndexKeyPrefix {
    #[must_use]
    pub fn new(
        table_name: TableName,
        index_id: IndexName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
    ) -> Self {
        let sort_key_count = usize::from(range_key.is_some());
        Self {
            table_name,
            index_id,
            values: IndexKeyValues::from_single(hash_key, range_key),
            sort_key_count,
        }
    }

    pub fn try_from_values(
        table_name: TableName,
        index_id: IndexName,
        values: IndexKeyValues,
        sort_key_count: usize,
    ) -> Result<Self, ItemKeyError> {
        if sort_key_count > 4 || sort_key_count < values.sort.len() {
            return Err(
                ItemKeyEnum::Validation("Index prefix exceeds the sort schema".into()).into(),
            );
        }
        Ok(Self {
            table_name,
            index_id,
            values,
            sort_key_count,
        })
    }

    /// NOTE: Not sorted! Use for page token only
    pub fn hash_range_key_part(&self) -> Result<Vec<u8>, ItemKeyError> {
        self.values.token_bytes()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub enum ItemKey {
    Table(TableKey),
    Index(IndexKey),
    IndexPrefix(IndexKeyPrefix),
}

impl From<TableKey> for ItemKey {
    fn from(value: TableKey) -> Self {
        Self::Table(value)
    }
}

impl From<IndexKey> for ItemKey {
    fn from(value: IndexKey) -> Self {
        Self::Index(value)
    }
}

impl From<IndexKeyPrefix> for ItemKey {
    fn from(value: IndexKeyPrefix) -> Self {
        Self::IndexPrefix(value)
    }
}

impl ItemKey {
    #[must_use]
    pub fn table_key(
        table_name: TableName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
    ) -> Self {
        TableKey::new(table_name, hash_key, range_key).into()
    }

    #[must_use]
    pub fn index_key(
        table_name: TableName,
        index_id: IndexName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
        table_key: TableKey,
    ) -> Self {
        IndexKey::new(table_name, index_id, hash_key, range_key, table_key).into()
    }

    #[must_use]
    pub fn index_prefix(
        table_name: TableName,
        index_id: IndexName,
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
    ) -> Self {
        IndexKeyPrefix::new(table_name, index_id, hash_key, range_key).into()
    }

    pub fn from_key_schema(
        table_name: TableName,
        key_schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
    ) -> Result<Self, ItemKeyError> {
        TableKey::from_key_schema(table_name, key_schema, item).map(ItemKey::Table)
    }

    pub fn from_key_schema_for_index(
        table_name: TableName,
        table_key_schema: &[KeySchemaElement],
        index_id: &IndexName,
        index_key_schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
    ) -> Result<Option<Self>, ItemKeyError> {
        IndexKey::from_key_schema_for_index(
            table_name,
            table_key_schema,
            index_id,
            index_key_schema,
            item,
        )
        .map(|key| key.map(ItemKey::Index))
    }

    #[must_use]
    pub fn table_name(&self) -> &TableName {
        match self {
            ItemKey::Table(key) => &key.table_name,
            ItemKey::Index(key) => &key.table_name,
            ItemKey::IndexPrefix(key) => &key.table_name,
        }
    }

    #[must_use]
    pub fn index_id(&self) -> Option<&IndexName> {
        match self {
            ItemKey::Index(key) => Some(&key.index_id),
            ItemKey::IndexPrefix(key) => Some(&key.index_id),
            ItemKey::Table(_) => None,
        }
    }

    #[must_use]
    pub fn hash_key(&self) -> &AttributeValue {
        match self {
            ItemKey::Table(key) => &key.hash_key,
            ItemKey::Index(key) => &key.values.partition[0],
            ItemKey::IndexPrefix(key) => &key.values.partition[0],
        }
    }

    #[must_use]
    pub fn range_key(&self) -> Option<&AttributeValue> {
        match self {
            ItemKey::Table(key) => key.range_key.as_ref(),
            ItemKey::Index(key) => key.values.sort.first(),
            ItemKey::IndexPrefix(key) => key.values.sort.first(),
        }
    }

    #[must_use]
    pub fn table_key_ref(&self) -> Option<&TableKey> {
        match self {
            ItemKey::Index(key) => Some(&key.table_key),
            ItemKey::Table(_) | ItemKey::IndexPrefix(_) => None,
        }
    }

    /// Recover Dynamo key fields for a page boundary from its table schema.
    /// GSI boundaries carry both index and table key fields.
    pub fn key_attributes(&self, table: &StoredTableInfo) -> Result<KeyAttributes, StorageError> {
        if !table.matches_table_name(self.table_name()) {
            return Err(StorageError::internal("page key belongs to another table"));
        }
        let mut attributes = KeyAttributes::new();
        match self {
            Self::Table(key) => {
                insert_schema_values(
                    &mut attributes,
                    &table.key_schema,
                    &key.hash_key,
                    key.range_key.as_ref(),
                );
            }
            Self::Index(key) => {
                insert_schema_values(
                    &mut attributes,
                    &table.key_schema,
                    &key.table_key.hash_key,
                    key.table_key.range_key.as_ref(),
                );
                let schema = table
                    .global_secondary_indexes
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .find(|index| index.index_name == key.index_id)
                    .ok_or_else(|| {
                        StorageError::internal("page index is absent from table metadata")
                    })?;
                insert_index_schema_values(&mut attributes, &schema.key_schema, &key.values);
            }
            Self::IndexPrefix(key) => {
                let schema = table
                    .global_secondary_indexes
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .find(|index| index.index_name == key.index_id)
                    .ok_or_else(|| {
                        StorageError::internal("page index is absent from table metadata")
                    })?;
                insert_index_schema_values(&mut attributes, &schema.key_schema, &key.values);
            }
        }
        Ok(attributes)
    }

    /// NOTE: Not sorted! Use for page token only
    pub fn hash_range_key_part(&self) -> Result<Vec<u8>, ItemKeyError> {
        match self {
            ItemKey::Table(key) => key.hash_range_key_part(),
            ItemKey::Index(key) => key.hash_range_key_part(),
            ItemKey::IndexPrefix(key) => key.hash_range_key_part(),
        }
    }

    pub fn next_page_token(&self) -> Result<String, ItemKeyError> {
        let parts = self.hash_range_key_part()?;
        Ok(URL_SAFE.encode(parts))
    }

    pub fn item_key_from_next_page_token(
        next_page_token: &str,
        table_info: &StoredTableInfo,
        index_name: &Option<IndexName>,
    ) -> Result<Option<Self>, ItemKeyError> {
        let decoded = URL_SAFE.decode(next_page_token).map_err(|_error| {
            ItemKeyEnum::Deserialization("Invalid next page token".to_string())
        })?;
        let decoded_parts = split_next_token_to_keys(&decoded)?;

        let mut keys = KeyAttributes::new();

        if let Some(index_name) = index_name {
            let index_key_schema = table_info
                .global_secondary_indexes
                .as_ref()
                .and_then(|indexes| indexes.iter().find(|index| index.index_name == *index_name))
                .map(|index| index.key_schema.as_slice())
                .ok_or_else(invalid_token)?;
            let fields = KeySchemaElement::ordered(index_key_schema)
                .chain(KeySchemaElement::ordered(&table_info.key_schema));
            if decoded_parts.len() != index_key_schema.len() + table_info.key_schema.len() {
                return Err(invalid_token());
            }
            for (field, part) in fields.zip(&decoded_parts) {
                let value = token_part_str(part)?;
                insert_attribute_string_to_map(
                    &mut keys,
                    value,
                    field,
                    &table_info.attribute_definitions,
                );
            }
            Self::from_key_schema_for_index(
                table_info.table_name.clone(),
                &table_info.key_schema,
                index_name,
                index_key_schema,
                &keys,
            )
        } else {
            // For table, expect 1-2 parts: hash_key, optional range_key
            if decoded_parts.is_empty() || decoded_parts.len() > 2 {
                return Err(invalid_token());
            }

            // Table hash key (first part)
            let hash_schema = table_info
                .key_schema
                .iter()
                .find(|k| k.key_type == KeyType::Hash)
                .ok_or_else(|| {
                    ItemKeyEnum::Validation("Missing table hash key schema".to_string())
                })?;
            let hash_string = token_part_str(&decoded_parts[0])?;
            insert_attribute_string_to_map(
                &mut keys,
                hash_string,
                hash_schema,
                &table_info.attribute_definitions,
            );

            // Table range key (second part, if present)
            let range_schema = table_info
                .key_schema
                .iter()
                .find(|k| k.key_type == KeyType::Range);
            if let Some(range_schema) = range_schema {
                if decoded_parts.len() < 2 {
                    return Err(invalid_token());
                }
                let range_string = token_part_str(&decoded_parts[1])?;
                insert_attribute_string_to_map(
                    &mut keys,
                    range_string,
                    range_schema,
                    &table_info.attribute_definitions,
                );
            }

            let item_key = Self::from_key_schema(
                table_info.table_name.clone(),
                &table_info.key_schema,
                &keys,
            )?;
            Ok(Some(item_key))
        }
    }

    pub fn last_evaluated_key_from_last_item(
        last_item: &HashMap<String, AttributeValue>,
        table_info: &StoredTableInfo,
        index_name: &Option<IndexName>,
    ) -> Result<Option<String>, ItemKeyError> {
        if let Some(index_name) = index_name {
            let index_key_schema = table_info
                .global_secondary_indexes
                .as_ref()
                .and_then(|indexes| indexes.iter().find(|i| i.index_name == *index_name))
                .map_or(&table_info.key_schema, |idx| &idx.key_schema);

            let Ok(Some(key)) = IndexKey::from_key_schema_for_index(
                TableName::new(""),
                &table_info.key_schema,
                index_name,
                index_key_schema,
                last_item,
            ) else {
                return Ok(None);
            };

            Ok(Some(URL_SAFE.encode(key.hash_range_key_part()?)))
        } else {
            let Ok(key) =
                TableKey::from_key_schema(TableName::new(""), &table_info.key_schema, last_item)
            else {
                return Ok(None);
            };

            // For table, encode up to 2 parts: hash_key, optional range_key
            let mut parts = Vec::new();

            // Add hash key
            let hash_string = scalar_key_str(&key.hash_key)?;
            let hash_bytes = hash_string.as_bytes();
            Self::append_length_prefixed_key(&mut parts, hash_bytes)?;

            // Add range key if present
            if let Some(range_key) = &key.range_key {
                let range_string = scalar_key_str(range_key)?;
                let range_bytes = range_string.as_bytes();
                Self::append_length_prefixed_key(&mut parts, range_bytes)?;
            }

            let base64_encoded = URL_SAFE.encode(&parts);
            Ok(Some(base64_encoded))
        }
    }
}

fn hash_range_key_part_for_values(
    hash_key: &AttributeValue,
    range_key: Option<&AttributeValue>,
) -> Result<Vec<u8>, ItemKeyError> {
    let mut parts = Vec::new();

    let hash_string = scalar_key_str(hash_key)?;
    let hash_bytes = hash_string.as_bytes();
    ItemKey::append_length_prefixed_key(&mut parts, hash_bytes)?;

    if let Some(range_key) = range_key {
        let range_string = scalar_key_str(range_key)?;
        let range_bytes = range_string.as_bytes();
        ItemKey::append_length_prefixed_key(&mut parts, range_bytes)?;
    }

    Ok(parts)
}

fn scalar_key_str(value: &AttributeValue) -> Result<&str, ItemKeyError> {
    value.inner_str().map_err(|err| {
        ItemKeyEnum::Validation(format!("Key attribute must be scalar: {err}")).into()
    })
}

fn token_part_str(value: &[u8]) -> Result<&str, ItemKeyError> {
    std::str::from_utf8(value).map_err(|_| invalid_token())
}

pub(crate) fn keys_for_schema<'a>(
    key_schema: &[KeySchemaElement],
    item: &'a impl AttributeValueLookup,
) -> Result<(&'a AttributeValue, Option<&'a AttributeValue>), ItemKeyError> {
    let mut hash_key = None;
    let mut range_key = None;
    for entry in crate::schema_key_values(key_schema, item) {
        let (element, value) = entry.map_err(|missing| {
            ItemKeyEnum::Validation(format!("Missing key attribute: {}", missing.name))
        })?;
        match element.key_type {
            KeyType::Hash => hash_key = Some(value),
            KeyType::Range => range_key = Some(value),
        }
    }
    let hash_key =
        hash_key.ok_or_else(|| ItemKeyEnum::Validation("Missing hash key schema".to_string()))?;
    Ok((hash_key, range_key))
}

pub(crate) fn split_next_token_to_keys(mut key: &[u8]) -> Result<Vec<Vec<u8>>, ItemKeyError> {
    let mut parts = Vec::new();
    while !key.is_empty() {
        let (prefix, rest) = key.split_at_checked(2).ok_or_else(invalid_token)?;
        let length = usize::from(u16::from_be_bytes([prefix[0], prefix[1]]));
        let (part, rest) = rest.split_at_checked(length).ok_or_else(invalid_token)?;
        parts.push(part.to_vec());
        key = rest;
    }
    Ok(parts)
}

fn insert_schema_values(
    attributes: &mut KeyAttributes,
    schema: &[KeySchemaElement],
    hash: &AttributeValue,
    range: Option<&AttributeValue>,
) {
    for element in schema {
        let value = match element.key_type {
            KeyType::Hash => Some(hash),
            KeyType::Range => range,
        };
        if let Some(value) = value {
            attributes.insert(element.attribute_name.clone(), value.clone());
        }
    }
}

pub(crate) fn string_to_attribute_value(
    s: &str,
    attribute_type: &KeyAttributeType,
) -> AttributeValue {
    match attribute_type {
        crate::KeyAttributeType::S => AttributeValue::S(s.to_string()),
        crate::KeyAttributeType::N => AttributeValue::N(s.to_string()),
        crate::KeyAttributeType::B => AttributeValue::B(s.to_string()),
    }
}

pub(crate) fn insert_attribute_string_to_map(
    map: &mut KeyAttributes,
    value: &str,
    key_schema: &KeySchemaElement,
    attribute_definitions: &[AttributeDefinition],
) {
    let attribute_type = attribute_definitions
        .iter()
        .find(|def| def.attribute_name == key_schema.attribute_name)
        .map_or(&KeyAttributeType::S, |def| &def.attribute_type); // Default to S if not found

    let attribute_value = string_to_attribute_value(value, attribute_type);
    map.insert(key_schema.attribute_name.clone(), attribute_value);
}

pub(crate) fn invalid_token() -> ItemKeyError {
    ItemKeyEnum::Deserialization("Invalid next page token".to_string()).into()
}

fn insert_index_schema_values(
    attributes: &mut KeyAttributes,
    schema: &[KeySchemaElement],
    values: &IndexKeyValues,
) {
    let mut partition = values.partition.iter();
    let mut sort = values.sort.iter();
    for field in schema {
        let value = match field.key_type {
            KeyType::Hash => partition.next(),
            KeyType::Range => sort.next(),
        };
        if let Some(value) = value {
            attributes.insert(field.attribute_name.clone(), value.clone());
        }
    }
}
