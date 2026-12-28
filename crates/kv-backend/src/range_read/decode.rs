//! Decode one physical KV range entry and preserve shared page evidence.

use storage_provider::BoundRangeReadPlan;
use storage_types::{
    BoundTableInfo, ItemKey, LogicalItemSize, StorageError, StorageResult, WireItem,
};

use super::projection::RangeContent;
use crate::constants::{GSI_PROJECTION_KEY_PREFIX_BYTES, PRIMARY_ITEM_KEY_PREFIX_BYTES};

pub(super) fn decode_range_entry(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    physical: &[u8],
    content: RangeContent,
) -> StorageResult<(WireItem, ItemKey, LogicalItemSize)> {
    let wire = match content {
        RangeContent::Primary(primary) if bound.index.is_none() => primary.stored.item,
        RangeContent::Projection(projection) if bound.index.is_some() => projection.item,
        _ => {
            return Err(StorageError::internal(
                "Range content differs from selected native view",
            ));
        }
    };
    let (key, size) = range_evidence(table, bound, physical, &wire)?;
    Ok((wire, key, size))
}

pub(super) fn range_evidence(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    physical: &[u8],
    wire: &WireItem,
) -> StorageResult<(ItemKey, LogicalItemSize)> {
    let offset = if bound.index.is_some() {
        GSI_PROJECTION_KEY_PREFIX_BYTES
    } else {
        PRIMARY_ITEM_KEY_PREFIX_BYTES
    };
    let suffix = physical
        .get(offset..)
        .ok_or_else(|| StorageError::internal("native range key is truncated"))?;
    let (key, size) = if let Some(index) = bound.index.as_ref() {
        // The image supplies the partition digest preimage. The caller checks
        // the complete native ordered key, including the primary-key tie.
        // Decode only the table and index key attributes.
        let mut fields = Vec::with_capacity(4);
        for element in table.key_schema.iter().chain(&index.key_schema) {
            let name = element.attribute_name.as_str();
            if !fields.contains(&name) {
                fields.push(name);
            }
        }
        let (size, values) = wire.logical_size_with_attributes(&fields)?;
        let attributes = fields
            .iter()
            .zip(values)
            .filter_map(|(name, value)| value.map(|value| ((*name).to_owned(), value)))
            .collect::<storage_types::AttributeMap>();
        let key = ItemKey::from_key_schema_for_index(
            table.table_name.clone(),
            &table.key_schema,
            &index.index_name,
            &index.key_schema,
            &attributes,
        )?
        .ok_or_else(|| StorageError::internal("KV GSI image lacks an index key"))?;
        storage_types::require_key_values(
            &key.key_attributes(&table.info)?,
            |name| Ok(attributes.get(name).cloned()),
            "KV range image differs from physical key",
        )?;
        (key, size)
    } else {
        let decoded = crate::primary_key_layout::decode_suffix(suffix, table.key_schema.len() > 1)?;
        let key = ItemKey::from_sorted_storage_suffix(&table.info, None, &decoded)?;
        let size = wire.verify_keys_and_size(
            &key.key_attributes(&table.info)?,
            "KV range image differs from physical key",
        )?;
        (key, size)
    };
    Ok((key, size))
}
