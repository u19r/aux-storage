use storage_types::{
    AllOld, AttributeMap, AttributeValue, PutItemResponse, StorageError, StorageResult, TableName,
    TryIntoWireItem, UpdateItemResponse,
};

use super::{
    constants::{OCC_CREATE_CONDITION, OCC_UPDATE_CONDITION, OCC_VERSION_ATTR, OCC_VERSION_NAME},
    core::DatabaseManager,
    models::{PutItemEntityEncodeInput, PutItemInput, UpdateItemInput},
};

fn occ_version_expression_names() -> storage_types::VecMap<String, String> {
    [(OCC_VERSION_NAME.to_string(), OCC_VERSION_ATTR.to_string())]
        .into_iter()
        .collect()
}

fn entity_indexer_names<T>() -> Vec<String>
where T: storage_types::single_table_entity::SingleTableEntity {
    T::INDEXERS
        .iter()
        .map(|indexer| indexer.attribute_name().to_string())
        .collect()
}

impl DatabaseManager {
    pub async fn put_item_encode<T>(
        &self,
        table_name: TableName,
        item: &T,
        condition_expression: Option<String>,
        expression_attribute_names: Option<storage_types::VecMap<String, String>>,
        expression_attribute_values: Option<storage_types::AttributeMap>,
        return_values: Option<AllOld>,
    ) -> StorageResult<PutItemResponse>
    where
        T: TryIntoWireItem,
    {
        let item = item.try_into_wire_item()?;
        self.put_item(PutItemInput {
            table_name,
            item: item.into(),
            indexers: None,
            condition_expression,
            expression_attribute_names,
            expression_attribute_values,
            return_values,
            return_old_on_condition_failure: false,
        })
        .await
    }

    pub async fn put_item_entity_encode<T>(
        &self,
        input: PutItemEntityEncodeInput<'_, T>,
    ) -> StorageResult<PutItemResponse>
    where
        T: storage_types::single_table_entity::SingleTableEntity + TryIntoWireItem,
    {
        self.put_item(self.entity_put_input(input, false)?).await
    }

    /// Include the protected incumbent in a failed condition so callers can
    /// compare it without racing a later replacement or deletion.
    pub async fn put_item_entity_encode_returning_conflict<T>(
        &self,
        input: PutItemEntityEncodeInput<'_, T>,
    ) -> StorageResult<PutItemResponse>
    where
        T: storage_types::single_table_entity::SingleTableEntity + TryIntoWireItem,
    {
        self.put_item(self.entity_put_input(input, true)?).await
    }

    fn entity_put_input<T>(
        &self,
        input: PutItemEntityEncodeInput<'_, T>,
        return_old_on_condition_failure: bool,
    ) -> StorageResult<PutItemInput>
    where
        T: storage_types::single_table_entity::SingleTableEntity + TryIntoWireItem,
    {
        let entity = storage_types::single_table_entity::to_wire_entity(input.item)
            .map_err(|_| StorageError::internal("entity wire encode failed"))?;
        let (mut item, indexers) = entity.into_write_parts();
        // Single-table mode stamps `u_at` with the table in `put_item_request`,
        // in the same rewrite.
        if !self.single_table_mode_enabled() {
            crate::entity_envelope_apply::stamp_put(
                &mut item,
                crate::entity_envelope_apply::PutEnvelope {
                    table: None,
                    updated_at_ms: Some(crate::entity_envelope_apply::current_updated_at_ms()),
                },
            )?;
        }
        Ok(PutItemInput {
            table_name: input.table_name,
            item: item.into(),
            indexers,
            condition_expression: input.condition_expression,
            expression_attribute_names: input.expression_attribute_names,
            expression_attribute_values: input.expression_attribute_values,
            return_values: input.return_values,
            return_old_on_condition_failure,
        })
    }

    pub async fn put_new_entity_encode<T>(
        &self,
        table_name: TableName,
        item: &T,
    ) -> StorageResult<PutItemResponse>
    where
        T: storage_types::single_table_entity::SingleTableEntity + TryIntoWireItem,
    {
        self.put_item_entity_encode(
            PutItemEntityEncodeInput::builder()
                .table_name(table_name)
                .item(item)
                .condition_expression(Some(
                    "attribute_not_exists(pk) AND attribute_not_exists(sk)".to_string(),
                ))
                .build(),
        )
        .await
    }

    pub async fn update_item_entity<T>(
        &self,
        mut input: UpdateItemInput,
    ) -> StorageResult<UpdateItemResponse>
    where
        T: storage_types::single_table_entity::SingleTableEntity,
    {
        input.indexers = Some(entity_indexer_names::<T>());
        self.update_item(input).await
    }

    /// Put a brand new item with `_v = 0` (overwriting any supplied value). An
    /// existing item, versioned or not, fails with a conditional check error.
    pub async fn put_new(
        &self,
        mut item: AttributeMap,
        table_name: TableName,
    ) -> StorageResult<PutItemResponse> {
        item.insert(
            OCC_VERSION_ATTR.to_string(),
            AttributeValue::N("0".to_string()),
        );
        let table = self.resolve_table_info(&table_name).await?;
        let mut names = storage_types::VecMap::with_capacity(table.key_schema.len());
        let mut condition = Vec::with_capacity(table.key_schema.len());
        for (index, key) in table.key_schema.iter().enumerate() {
            let name = format!("#k{index}");
            condition.push(format!("attribute_not_exists({name})"));
            names.insert(name, key.attribute_name.clone());
        }
        self.put_item(
            PutItemInput::builder()
                .table_name(table_name)
                .item(item)
                .condition_expression(condition.join(" AND "))
                .expression_attribute_names(names)
                .build(),
        )
        .await
    }

    /// Update (or create-if-missing) with optimistic concurrency control.
    ///
    /// `expected_v` semantics:
    /// - Some(v): condition `attribute_not_exists(#v) OR #v = :v`; stored item
    ///   gets `_v = v+1`. This allows idempotent create if two writers race
    ///   where the first wins (no version yet) and later updates require
    ///   matching version.
    /// - None: bootstrap/admin paths. Sets `_v = 0` when the stored item has no
    ///   `_v`; a versioned item fails the condition.
    pub async fn put_update(
        &self,
        mut item: AttributeMap,
        table_name: TableName,
        expected_v: Option<u64>,
    ) -> StorageResult<PutItemResponse> {
        let next_v = match expected_v {
            Some(v) => v
                .checked_add(1)
                .ok_or_else(|| StorageError::validation("item version would overflow"))?,
            None => 0,
        };
        item.insert(
            OCC_VERSION_ATTR.to_string(),
            AttributeValue::N(next_v.to_string()),
        );
        let condition = match expected_v {
            Some(_) => OCC_UPDATE_CONDITION,
            None => OCC_CREATE_CONDITION,
        };
        let values = expected_v.map(|v| {
            [(":v".to_string(), AttributeValue::N(v.to_string()))]
                .into_iter()
                .collect::<AttributeMap>()
        });
        let mut input = PutItemInput::builder()
            .table_name(table_name)
            .item(item)
            .condition_expression(condition.to_string())
            .expression_attribute_names(occ_version_expression_names())
            .build();
        input.expression_attribute_values = values;
        self.put_item(input).await
    }
}
