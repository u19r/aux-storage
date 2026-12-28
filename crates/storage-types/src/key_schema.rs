use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{AttributeDefinition, KeyAttributeType, KeyType};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct KeySchemaElement {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,

    #[serde(rename = "KeyType")]
    pub key_type: KeyType,
}

impl KeySchemaElement {
    /// Physical key order is HASH then RANGE, independent of request field
    /// order.
    pub fn ordered(schema: &[Self]) -> impl Iterator<Item = &Self> {
        [KeyType::Hash, KeyType::Range]
            .into_iter()
            .flat_map(move |kind| {
                schema
                    .iter()
                    .filter(move |element| element.key_type == kind)
            })
    }
}

/// One deduplicated key column resolved against attribute definitions.
/// Backends map [`PlannedKeyColumn::attribute_type`] to their column type and
/// emit their own dialect; the ordering and deduplication below is shared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedKeyColumn {
    pub attribute_name: String,
    pub attribute_type: KeyAttributeType,
}

impl From<&AttributeDefinition> for PlannedKeyColumn {
    fn from(definition: &AttributeDefinition) -> Self {
        Self {
            attribute_name: definition.attribute_name.clone(),
            attribute_type: definition.attribute_type,
        }
    }
}

/// Ordered, deduplicated key columns across the table key schema followed by
/// the given GSI schemas, resolved against attribute definitions. Keys
/// without definitions are skipped. Callers planning one GSI table pass its
/// schema (plus the table schema for `table_`-prefixed columns) as separate
/// calls to avoid cross-table deduplication.
pub fn planned_key_columns<'a>(
    table_key_schema: &'a [KeySchemaElement],
    gsi_key_schemas: impl IntoIterator<Item = &'a [KeySchemaElement]>,
    attribute_definitions: &'a [AttributeDefinition],
) -> Vec<PlannedKeyColumn> {
    let mut planned = Vec::new();
    let mut seen = HashSet::new();
    for key_element in table_key_schema
        .iter()
        .chain(gsi_key_schemas.into_iter().flatten())
    {
        if !seen.insert(key_element.attribute_name.clone()) {
            continue;
        }
        if let Some(definition) = attribute_definitions
            .iter()
            .find(|definition| definition.attribute_name == key_element.attribute_name)
        {
            planned.push(definition.into());
        }
    }
    planned
}

/// A secondary index schema with complete, ordered and typed components.
/// Base tables retain their separate one-partition/optional-sort contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GsiKeySchema {
    partition: Vec<AttributeDefinition>,
    sort: Vec<AttributeDefinition>,
}

impl GsiKeySchema {
    pub fn try_new(
        schema: &[KeySchemaElement],
        definitions: &[AttributeDefinition],
    ) -> Result<Self, String> {
        Self::try_new_with_error_definitions(schema, definitions, definitions)
    }

    /// Resolve merged definitions while reporting missing keys against the
    /// request's list.
    pub fn try_new_with_error_definitions(
        schema: &[KeySchemaElement],
        definitions: &[AttributeDefinition],
        error_definitions: &[AttributeDefinition],
    ) -> Result<Self, String> {
        let partition_count = schema
            .iter()
            .filter(|field| field.key_type == KeyType::Hash)
            .count();
        let sort_count = schema.len() - partition_count;
        if partition_count > 4 {
            return Err(
                "One or more parameter values were invalid: The KeySchema exceeds the maximum \
                 allowed number of HASH key attributes"
                    .into(),
            );
        }
        if !(1..=4).contains(&partition_count) || sort_count > 4 {
            return Err(
                "GSI KeySchema requires one to four HASH and zero to four RANGE attributes".into(),
            );
        }
        let mut partition = Vec::with_capacity(partition_count);
        let mut sort = Vec::with_capacity(sort_count);
        for (position, field) in schema.iter().enumerate() {
            if schema[..position]
                .iter()
                .any(|previous| previous.attribute_name == field.attribute_name)
            {
                return Err("GSI KeySchema has duplicate attributes".into());
            }
            let definition = definitions
                .iter()
                .find(|definition| definition.attribute_name == field.attribute_name)
                .ok_or_else(|| crate::undefined_index_keys_message(schema, error_definitions))?;
            match field.key_type {
                KeyType::Hash => {
                    if !sort.is_empty() {
                        return Err("One or more parameter values were invalid: All HASH key \
                                    attributes must precede RANGE key attributes in the \
                                    KeySchema"
                            .into());
                    }
                    partition.push(definition.clone());
                }
                KeyType::Range => sort.push(definition.clone()),
            }
        }
        Ok(Self { partition, sort })
    }

    #[must_use]
    pub fn partition(&self) -> &[AttributeDefinition] {
        &self.partition
    }

    #[must_use]
    pub fn sort(&self) -> &[AttributeDefinition] {
        &self.sort
    }
}
