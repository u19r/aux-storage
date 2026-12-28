//! Discover candidate partitions in one index snapshot without reading item
//! images.

use std::sync::Arc;

use storage_types::{
    BoundTableInfo, GlobalSecondaryIndex, IndexName, KeyAttributeType, MAX_PARTITION_KEY_BYTES,
    MAX_SORT_KEY_BYTES, StorageError, StorageResult, TableName,
};

use crate::{DynamoPort, ItemReadAttempt, dynamo_operation_port::read_operation};

pub(crate) async fn find_index_partitions<P: DynamoPort>(
    port: &P,
    table_name: TableName,
    index_name: IndexName,
    partitions: Arc<[String]>,
    upper: Option<String>,
) -> StorageResult<Option<u64>> {
    if partitions.is_empty()
        || partitions.len() > u64::BITS as usize
        || partitions.iter().enumerate().any(|(i, key)| {
            key.is_empty() || key.len() > MAX_PARTITION_KEY_BYTES || partitions[..i].contains(key)
        })
        || upper
            .as_ref()
            .is_some_and(|key| key.is_empty() || key.len() > MAX_SORT_KEY_BYTES)
    {
        return Err(StorageError::validation(
            "invalid index partition selection",
        ));
    }
    let state = Arc::new((table_name, index_name, partitions, upper));
    read_operation(
        port,
        crate::constants::RANGE_READ,
        move |attempt, session| {
            Box::pin(async move {
                let (name, index_name, partitions, upper) = state.as_ref();
                let (table, publication) = session.resolve_table(attempt, name).await?;
                table.require_data_readable()?;
                let index = require_string_index(&table, index_name)?;
                attempt.require_gsi_queryable(&table, index_name).await?;
                let found = attempt
                    .find_index_partitions(&table, index, partitions, upper.as_deref())
                    .await?;
                Ok((found, publication))
            })
        },
    )
    .await
}

fn require_string_index<'a>(
    table: &'a BoundTableInfo,
    name: &IndexName,
) -> StorageResult<&'a GlobalSecondaryIndex> {
    let index = table
        .info
        .global_secondary_indexes
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|index| index.index_name == *name))
        .ok_or_else(|| StorageError::validation("requested index does not exist"))?;
    let keys = &index.key_schema;
    if keys.len() != 2
        || keys[0].key_type == keys[1].key_type
        || !keys.iter().all(|key| {
            table.info.attribute_definitions.iter().any(|definition| {
                definition.attribute_name == key.attribute_name
                    && definition.attribute_type == KeyAttributeType::S
            })
        })
    {
        return Err(StorageError::validation(
            "index discovery requires one string partition key and one string sort key",
        ));
    }
    Ok(index)
}
