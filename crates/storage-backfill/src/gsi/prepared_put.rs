//! New-image projection prepared independently of transactional observations.

use std::sync::Arc;

use storage_types::{AttributeValue, StorageError, StorageResult, StoredTableInfo, WireItem};

use super::{
    GsiProjectedRow, GsiProjectionKey, GsiProjectionLifecycle, GsiProjectionWrite,
    GsiProjectionWriteBatch, GsiWriteAction,
    lifecycle::projection_key,
    projection::{
        gsi_projection_fields, plan_selected_gsi_write_actions, selected_attribute,
        validate_gsi_key_values,
    },
};

#[derive(Default)]
pub struct PreparedGsiPut {
    writes: Vec<PreparedProjection>,
}

struct PreparedProjection {
    key: GsiProjectionKey,
    row: GsiProjectedRow,
    comparison: Option<Vec<Option<AttributeValue>>>,
}

impl PreparedGsiPut {
    pub fn rows(&self) -> impl Iterator<Item = &GsiProjectedRow> {
        self.writes.iter().map(|put| &put.row)
    }

    pub fn try_new(
        table: &StoredTableInfo,
        item: &Arc<WireItem>,
        indexers: &storage_types::IndexerDeclaration,
    ) -> StorageResult<Self> {
        let indexes = table
            .global_secondary_indexes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .filter(|index| !index.index_name.is_ttl_index())
            .collect::<Vec<_>>();
        if indexes.is_empty() {
            return Ok(Self::default());
        }
        let fields = gsi_projection_fields(table, &indexes);
        let values = item.select_attribute_values(&fields)?;
        validate_gsi_key_values(table, &fields, &values)?;
        let writes =
            plan_selected_gsi_write_actions(table, &indexes, &fields, None, Some((item, &values)))?
                .into_iter()
                .map(|action| {
                    let row = PreparedProjection::try_new(action, item, indexers)?;
                    Ok(row.compared_by(&fields, &values))
                })
                .collect::<StorageResult<Vec<_>>>()?;
        Ok(Self { writes })
    }

    pub fn finish(
        self,
        lifecycle: &GsiProjectionLifecycle,
        table: &StoredTableInfo,
        old: Option<&WireItem>,
    ) -> StorageResult<GsiProjectionWriteBatch> {
        self.finish_with_indexers(lifecycle, table, old, None)
    }

    /// Skip an unchanged projection only when its previous declaration is
    /// known.
    pub fn finish_with_indexers(
        self,
        lifecycle: &GsiProjectionLifecycle,
        table: &StoredTableInfo,
        old: Option<&WireItem>,
        old_indexers: Option<&[String]>,
    ) -> StorageResult<GsiProjectionWriteBatch> {
        let mut deletes = lifecycle.plan_deletes(table, old)?;
        let mut writes = Vec::with_capacity(self.writes.len() + deletes.len());
        for put in self.writes {
            if !lifecycle.writable_targets().iter().any(|target| {
                target.table_name == table.table_name && target.index_name == put.key.index_name
            }) {
                continue;
            }
            let previous = deletes.iter().position(|delete| delete.key == put.key);
            if let Some(position) = previous {
                deletes.swap_remove(position);
                if old_indexers == Some(put.row.indexers.names()) && put.has_same_projection(old)? {
                    continue;
                }
            }
            writes.push(GsiProjectionWrite {
                key: put.key,
                row: Some(put.row),
            });
        }
        deletes.extend(writes);
        Ok(GsiProjectionWriteBatch(deletes))
    }
}

impl PreparedProjection {
    fn try_new(
        action: GsiWriteAction<'_>,
        item: &Arc<WireItem>,
        indexers: &storage_types::IndexerDeclaration,
    ) -> StorageResult<Self> {
        let GsiWriteAction::Put {
            index,
            gsi_key,
            table_key,
            projection,
        } = action
        else {
            return Err(StorageError::internal(
                "new-only GSI plan contains a delete",
            ));
        };
        let key = projection_key(index, gsi_key, table_key);
        Ok(Self {
            row: GsiProjectedRow {
                key: key.clone(),
                source_item: Arc::clone(item),
                projection,
                indexers: indexers.clone(),
            },
            key,
            comparison: None,
        })
    }

    /// Keep the projected values already selected from the new image.
    fn compared_by(mut self, fields: &[&str], values: &[Option<AttributeValue>]) -> Self {
        self.comparison = self.row.projection.field_names().map(|names| {
            names
                .iter()
                .map(|name| selected_attribute(fields, values, name).cloned())
                .collect()
        });
        self
    }

    fn has_same_projection(&self, old: Option<&WireItem>) -> StorageResult<bool> {
        let Some(old) = old else {
            return Ok(false);
        };
        let Some(values) = &self.comparison else {
            return Ok(false);
        };
        Ok(self.row.projection.select_values(old)?.as_ref() == Some(values))
    }
}
