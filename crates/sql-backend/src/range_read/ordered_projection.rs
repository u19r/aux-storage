use storage_provider::{BoundRangeReadPage, BoundRangeReadPlan, RangeAdmission, RangeReadPage};
use storage_types::{
    BoundTableInfo, ItemKey, KeyAttributes, LogicalItemSize, MaterializedItemRecord, StorageError,
    StorageResult,
};

use super::projection::{RangeContent, RangeProjection};
use crate::{SqlLayout, SqlQueryPage, SqlRow};

pub(super) fn decode_projection_page<P: RangeProjection>(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    page: &BoundRangeReadPage<'_>,
    fetched: SqlQueryPage,
) -> StorageResult<RangeReadPage<P::Item>> {
    let index = bound
        .index
        .as_ref()
        .ok_or_else(|| StorageError::internal("ordered projection page has no GSI"))?;
    let fetched = crate::ordered_index::decode_page(engine, fetched)?;
    let mut result = RangeReadPage::<P::Item>::default();
    let mut fields = index
        .key_schema
        .iter()
        .chain(&table.key_schema)
        .map(|key| key.attribute_name.as_str())
        .collect::<Vec<_>>();
    fields.sort_unstable();
    fields.dedup();
    for row in fetched.rows {
        if result.progress.evaluated_count >= page.budget.max_items {
            return result.finish_with_more();
        }
        let stored = MaterializedItemRecord::decode(
            &row.value,
            table.history_id,
            MaterializedItemRecord::encoded_length_bound(),
        )?
        .into_stored(table.max_indexers)?;
        let mut attributes = KeyAttributes::with_capacity(fields.len());
        for (field, value) in fields
            .iter()
            .zip(stored.item.select_attribute_values(&fields)?)
        {
            attributes.insert(
                *field,
                value.ok_or_else(|| {
                    StorageError::internal("ordered projection image lacks a key attribute")
                })?,
            );
        }
        let key = ItemKey::from_key_schema_for_index(
            table.table_name.clone(),
            &table.key_schema,
            &index.index_name,
            &index.key_schema,
            &attributes,
        )?
        .ok_or_else(|| StorageError::internal("ordered projection has no complete key"))?;
        if crate::ordered_index::index_key(&key)? != row.key {
            return Err(StorageError::internal(
                "ordered projection image differs from its physical key",
            ));
        }
        let size = LogicalItemSize::try_from(
            i64::try_from(row.evaluated_bytes)
                .map_err(|_| StorageError::internal("ordered projection size overflows SQL"))?,
        )?;
        if stored.item.logical_size()? != size {
            return Err(StorageError::internal(
                "ordered projection image differs from its stored logical size",
            ));
        }
        if page.budget.admit(&mut result.progress, key, size)? == RangeAdmission::Stop {
            return result.finish_with_more();
        }
        result.items.push(P::decode(
            table,
            RangeContent {
                row: SqlRow::new(Vec::new()),
                stored: Box::new(stored),
            },
            0,
            result.progress.last_evaluated_key.as_ref(),
        )?);
    }
    if fetched.more {
        result.finish_with_more()
    } else {
        result.finish()
    }
}

pub(super) fn uses_ordered_projection(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
) -> bool {
    bound.index.as_ref().is_some_and(|index| {
        table
            .binding
            .gsi(&index.index_name)
            .is_some_and(|binding| binding.columns.is_empty())
    })
}

pub(super) fn strip_primary_key_evidence(
    engine: impl SqlLayout,
    input: &super::sql_statements::RangeStatementInput<'_, '_>,
    page: &mut SqlQueryPage,
) -> StorageResult<()> {
    for row in &mut page.rows {
        let mut values = std::mem::replace(row, SqlRow::new(Vec::new())).into_values();
        if values.is_empty() {
            return Err(StorageError::internal("ordered primary row is empty"));
        }
        let crate::SqlValue::Blob(physical) = values.remove(0) else {
            return Err(StorageError::internal("ordered primary traversal failed"));
        };
        *row = SqlRow::new(values);
        let (key, _) = super::decode::decode_row_key(engine, input, row)?;
        let address = crate::primary_key_layout::primary_address(
            input.table,
            &key.key_attributes(&input.table.info)?,
        )?;
        if address.ordered != physical {
            return Err(StorageError::internal(
                "ordered primary key differs from stored identity",
            ));
        }
    }
    Ok(())
}
