//! Bounded physical reads of complete secondary-index partition tuples.

use storage_types::{
    AttributeValue, BoundTableInfo, GlobalSecondaryIndex, IndexKeyPrefix, IndexKeyValues, ItemKey,
    KeyType, StorageError, StorageResult, condition::Condition,
};

use super::key_layout::{PhysicalSpan, find_sort_condition, hash_equality};
use crate::{
    catalog::table_id_from_history,
    gsi::{ordered_projection_prefix, ordered_projection_suffix},
    range::prefix_upper_bound,
    table_key_layout::{TableSubFamily, table_prefix},
};

pub(super) fn index_condition_span(
    table: &BoundTableInfo,
    index: &GlobalSecondaryIndex,
    index_id: u16,
    condition: &Condition,
) -> StorageResult<PhysicalSpan> {
    let partition = index
        .key_schema
        .iter()
        .filter(|field| field.key_type == KeyType::Hash)
        .map(|field| {
            hash_equality(condition, &field.attribute_name)
                .cloned()
                .ok_or_else(|| {
                    StorageError::internal("validated index query lacks a partition equality")
                })
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let mut keys = IndexQueryKeys {
        table,
        index,
        index_id,
        partition,
        sort: Vec::new(),
    };
    for field in index
        .key_schema
        .iter()
        .filter(|field| field.key_type == KeyType::Range)
    {
        let Some(comparison) = find_sort_condition(condition, &field.attribute_name) else {
            break;
        };
        match comparison {
            Condition::Equal { value, .. } => keys.sort.push(value.clone()),
            _ => return keys.condition_span(comparison),
        }
    }
    keys.equal_span()
}

struct IndexQueryKeys<'a> {
    table: &'a BoundTableInfo,
    index: &'a GlobalSecondaryIndex,
    index_id: u16,
    partition: Vec<AttributeValue>,
    sort: Vec<AttributeValue>,
}

impl IndexQueryKeys<'_> {
    fn encode_prefix(
        &self,
        value: Option<&AttributeValue>,
        is_scalar_prefix: bool,
    ) -> StorageResult<Vec<u8>> {
        let mut sort = self.sort.clone();
        sort.extend(value.cloned());
        let values = IndexKeyValues::try_new(self.partition.clone(), sort)?;
        let sort_key_count = self
            .index
            .key_schema
            .iter()
            .filter(|field| field.key_type == KeyType::Range)
            .count();
        let key: ItemKey = IndexKeyPrefix::try_from_values(
            self.table.table_name.clone(),
            self.index.index_name.clone(),
            values,
            sort_key_count,
        )?
        .into();
        let mut encoded = table_prefix(
            table_id_from_history(self.table.history_id)?,
            TableSubFamily::GsiEntry,
        )
        .to_vec();
        encoded.extend_from_slice(&self.index_id.to_be_bytes());
        encoded.extend_from_slice(&if is_scalar_prefix {
            ordered_projection_prefix(&key)?
        } else {
            ordered_projection_suffix(&key)?
        });
        Ok(encoded)
    }

    fn equal_span(&self) -> StorageResult<PhysicalSpan> {
        let begin = self.encode_prefix(None, false)?;
        let end = upper_bound(&begin)?;
        Ok(PhysicalSpan { begin, end })
    }

    fn condition_span(&self, condition: &Condition) -> StorageResult<PhysicalSpan> {
        let mut span = self.equal_span()?;
        let exact = |value: &AttributeValue| self.encode_prefix(Some(value), false);
        match condition {
            Condition::LessThan { value, .. } => span.end = exact(value)?,
            Condition::LessThanEqual { value, .. } => span.end = upper_bound(&exact(value)?)?,
            Condition::GreaterThan { value, .. } => span.begin = upper_bound(&exact(value)?)?,
            Condition::GreaterThanEqual { value, .. } => span.begin = exact(value)?,
            Condition::Between { min, max, .. } => {
                span.begin = exact(min)?;
                span.end = upper_bound(&exact(max)?)?;
            }
            Condition::BeginsWith { prefix, .. } => {
                span.begin = self.encode_prefix(Some(prefix), true)?;
                span.end = upper_bound(&span.begin)?;
            }
            _ => {
                return Err(StorageError::internal(
                    "validated index query has an unsupported sort comparison",
                ));
            }
        }
        Ok(span)
    }
}

fn upper_bound(prefix: &[u8]) -> StorageResult<Vec<u8>> {
    prefix_upper_bound(prefix)
        .ok_or_else(|| StorageError::internal("index query prefix has no upper bound"))
}
