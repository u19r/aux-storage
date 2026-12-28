use sha2::{Digest as _, Sha256};
use storage_types::{
    BoundTableInfo, ItemKey, KeyAttributes, KeySchemaElement, KeyType, StorageError, StorageResult,
};

pub(crate) const PRIMARY_KEY_COLUMN: &str = "__aux-primary-key";
pub(crate) const PARTITION_KEY_COLUMN: &str = "__aux-partition-key";

pub(crate) struct PrimaryAddress {
    pub ordered: Vec<u8>,
    pub identity: Vec<u8>,
    pub partition: Vec<u8>,
}

pub(crate) fn primary_address(
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<PrimaryAddress> {
    let mut ordered = Vec::new();
    let mut partition_end = 0;
    for field in KeySchemaElement::ordered(&table.key_schema) {
        let value = key
            .get(&field.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        ItemKey::append_framed_ordered_value(&mut ordered, value, false)?;
        if field.key_type == KeyType::Hash {
            partition_end = ordered.len();
        }
    }
    Ok(PrimaryAddress {
        identity: Sha256::digest(&ordered).to_vec(),
        partition: Sha256::digest(&ordered[..partition_end]).to_vec(),
        ordered,
    })
}

pub(crate) fn primary_ordered_write(
    table: &BoundTableInfo,
    key: &KeyAttributes,
    size: Option<storage_types::LogicalItemSize>,
) -> StorageResult<crate::ordered_index::OrderedWrite> {
    let address = primary_address(table, key)?;
    Ok(crate::ordered_index::OrderedWrite {
        scope: crate::ordered_index::OrderedScope {
            history: table.history_id,
            incarnation: Vec::new(),
        },
        key: address.ordered,
        value: size.map(|_| Vec::new()),
        evaluated_bytes: size.map_or(0, u64::from),
    })
}

pub(crate) fn query_partition_digest(
    table: &BoundTableInfo,
    condition: &storage_types::condition::Condition,
) -> StorageResult<Vec<u8>> {
    fn equality<'a>(
        condition: &'a storage_types::condition::Condition,
        field: &str,
    ) -> Option<&'a storage_types::AttributeValue> {
        use storage_types::condition::Condition;
        match condition {
            Condition::Equal { field: name, value } if name.top_level() == Some(field) => {
                Some(value)
            }
            Condition::And { conditions } => conditions
                .iter()
                .find_map(|condition| equality(condition, field)),
            _ => None,
        }
    }
    let field = table
        .key_schema
        .iter()
        .find(|field| field.key_type == KeyType::Hash)
        .ok_or_else(|| StorageError::internal("primary schema has no partition attribute"))?;
    let value = equality(condition, &field.attribute_name)
        .ok_or_else(|| StorageError::internal("checked primary query has no partition equality"))?;
    let mut bytes = Vec::new();
    ItemKey::append_framed_ordered_value(&mut bytes, value, false)?;
    Ok(Sha256::digest(bytes).to_vec())
}
