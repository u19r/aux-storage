use storage_backfill::GsiProjectionWriteBatch;
use storage_types::{BoundTableInfo, MaterializedItemRecord, StorageError, StorageResult};

use super::{OrderedScope, OrderedWrite, index_key};

/// Bind shared projection decisions to the current physical index generation.
pub(crate) fn projection_writes(
    table: &BoundTableInfo,
    writes: GsiProjectionWriteBatch,
) -> StorageResult<Vec<OrderedWrite>> {
    writes
        .into_iter()
        .filter(|write| !write.key.index_name.is_ttl_index())
        .map(|write| {
            let scope = projection_scope(table, &write.key.index_name)?;
            let key = index_key(&write.key.item_key(&table.info)?)?;
            let (value, evaluated_bytes) = match write.row {
                Some(row) => {
                    let image = row.projected_image()?;
                    let bytes = u64::from(image.logical_size()?);
                    (
                        Some(MaterializedItemRecord::encode(
                            table.history_id,
                            &image,
                            &row.indexers,
                        )?),
                        bytes,
                    )
                }
                None => (None, 0),
            };
            Ok(OrderedWrite {
                scope,
                key,
                value,
                evaluated_bytes,
            })
        })
        .collect()
}

pub(crate) fn projection_scope(
    table: &BoundTableInfo,
    index: &storage_types::IndexName,
) -> StorageResult<OrderedScope> {
    let binding = table
        .binding
        .gsi(index)
        .ok_or_else(|| StorageError::internal("ordered projection has no bound index"))?;
    Ok(OrderedScope {
        history: table.history_id,
        incarnation: binding.build.as_ref().to_vec(),
    })
}
