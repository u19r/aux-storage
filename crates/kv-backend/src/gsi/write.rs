//! Apply shared projection decisions to KV GSI rows.

use std::collections::BTreeMap;

use storage_backfill::{GsiProjectionKey, GsiProjectionWriteBatch};
use storage_types::{BoundTableInfo, StorageError, StorageResult, StoredWireItem};

use super::key_layout::{entry_key, projection_suffix};
use crate::catalog::table_id_from_history;

#[derive(Default)]
pub(crate) struct ProjectionChanges {
    rows: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
}

impl ProjectionChanges {
    pub(crate) fn into_mutations(self) -> StorageResult<Vec<crate::KvMutation>> {
        let mut mutations = storage_types::try_vec_with_capacity(self.rows.len())?;
        for (key, value) in self.rows {
            mutations.push(match value {
                Some(value) => crate::KvMutation::Put { key, value },
                None => crate::KvMutation::Delete { key },
            });
        }
        Ok(mutations)
    }
}

pub(crate) struct GsiWriteInput<'a> {
    pub table: &'a BoundTableInfo,
    pub writes: GsiProjectionWriteBatch,
    pub prepared: &'a mut Vec<PreparedGsiWrite>,
}

/// Encode effects derived from the source observed in this native attempt.
pub(crate) fn prepare_gsi_writes<A: crate::KvAttempt>(
    catalog: &mut crate::catalog::KvCatalogAttempt<'_, A>,
    input: GsiWriteInput<'_>,
) -> StorageResult<()> {
    infrastructure_provider::with_physical_record_attempt!(catalog, catalog, sync {
        for row in bind_gsi_writes(input)? {
            row.store(&mut catalog.projection_changes);
        }
        Ok(())
    })
}

fn bind_gsi_writes(input: GsiWriteInput<'_>) -> StorageResult<Vec<BoundGsiWrite>> {
    let mut rows = Vec::new();
    let writes = input.writes.into_iter();
    rows.try_reserve_exact(writes.len())
        .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
    for write in writes {
        let prepared = if write.row.is_some() {
            input
                .prepared
                .iter()
                .position(|put| put.history_id == input.table.history_id && put.key == write.key)
        } else {
            None
        };
        let prepared = match prepared {
            Some(position) => input.prepared.swap_remove(position),
            None => PreparedGsiWrite::try_new(input.table, &write.key, write.row.as_ref())?,
        };
        rows.push(prepared.bind(input.table)?);
    }
    Ok(rows)
}

/// A prepared projection put or clear bound to the catalog index identity.
pub(crate) struct PreparedGsiWrite {
    pub(crate) history_id: storage_types::TableHistoryId,
    pub(crate) key: GsiProjectionKey,
    suffix: Vec<u8>,
    image: Option<Vec<u8>>,
}

impl PreparedGsiWrite {
    pub(crate) fn try_new(
        table: &BoundTableInfo,
        key: &GsiProjectionKey,
        row: Option<&storage_backfill::GsiProjectedRow>,
    ) -> StorageResult<Self> {
        let image = row
            .map(|row| {
                let image = row.projected_image()?;
                storage_types::MaterializedItemRecord::encode_with_prefix(
                    table.history_id,
                    &image,
                    &row.indexers,
                    &[crate::constants::GSI_PROJECTION_FORMAT],
                )
            })
            .transpose()?;
        Ok(Self {
            history_id: table.history_id,
            key: key.clone(),
            suffix: projection_suffix(table, key)?,
            image,
        })
    }

    pub(super) fn bind(self, table: &BoundTableInfo) -> StorageResult<BoundGsiWrite> {
        let index = table
            .binding
            .gsi(&self.key.index_name)
            .ok_or_else(|| StorageError::internal("GSI projection has no bound index"))?;
        Ok(BoundGsiWrite {
            key: entry_key(
                table_id_from_history(table.history_id)?,
                index.index_id,
                &self.suffix,
            )?,
            image: self.image,
        })
    }
}

pub(super) struct BoundGsiWrite {
    key: Vec<u8>,
    image: Option<Vec<u8>>,
}

impl BoundGsiWrite {
    pub(super) fn store(self, changes: &mut ProjectionChanges) {
        changes.rows.insert(self.key, self.image);
    }
}

pub(super) fn decode_projection(
    table: &BoundTableInfo,
    value: &[u8],
) -> StorageResult<StoredWireItem> {
    let (&format, image) = value
        .split_first()
        .ok_or_else(|| StorageError::internal("GSI envelope is empty"))?;
    if format != crate::constants::GSI_PROJECTION_FORMAT {
        return Err(StorageError::internal("GSI envelope format is invalid"));
    }
    storage_types::MaterializedItemRecord::decode(
        image,
        table.history_id,
        storage_types::MaterializedItemRecord::encoded_length_bound(),
    )?
    .into_stored(table.info.max_indexers)
}
