//! Protected KV item observations for a native write.

use storage_backfill::GsiProjectionLifecycle;
use storage_common::{TtlIndexWrite, TtlIndexWriteBatch};
use storage_provider::{
    AcceptedDeleteItem, AcceptedUpsert, BoundPutItem, ItemWriteAttempt, ItemWriteObservation,
    ItemWriteObservationRead, LiveItemMetadata, combine_write_observations,
    lifecycle_tables_for_writes,
};
use storage_types::{BoundTableInfo, StorageError, StorageResult};

use crate::{
    KvAttempt, KvMutation,
    catalog::{KvCatalogAttempt, table_id_from_history},
    expiration::key_layout::{TtlIndexScope, encode_index_key},
    item_read::{decode_primary_items, primary_item_key},
    write_preparation::KvPreparedWrites,
};

impl<A: KvAttempt> ItemWriteAttempt for KvCatalogAttempt<'_, A> {
    async fn read_item_write_prerequisites(
        &mut self,
        _table: &BoundTableInfo,
        prerequisites: storage_provider::ItemWritePrerequisites,
    ) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            if prerequisites.needs_history
                && catalog.attempt.root_attempt().writer_routes().is_none()
            {
                return Err(StorageError::internal("KV writer routes were not prepared"));
            }
            Ok(())
        })
    }

    async fn observe_for_writes(
        &mut self,
        reads: &[ItemWriteObservationRead<'_>],
    ) -> StorageResult<storage_types::Exact<(ItemWriteObservation, GsiProjectionLifecycle)>> {
        let result = infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let lifecycle_tables = lifecycle_tables_for_writes(reads)?;
            // Paired write targets read their marker in the same native call
            // (no new wave).
            let marker_reads: Vec<_> = reads
                .iter()
                .enumerate()
                .filter_map(|(index, read)| read.reads_marker().then_some(index))
                .collect();
            // A TransactWriteItems receipt joins the first item wave.
            let receipt_key = catalog.receipt_read.take_key();
            let mut keys = storage_types::try_vec_with_capacity(
                reads.len() + marker_reads.len() + usize::from(receipt_key.is_some()),
            )?;
            for read in reads {
                let (table, key) = read.target();
                keys.push(primary_item_key(
                    table_id_from_history(table.history_id)?,
                    table,
                    key,
                )?);
            }
            for &index in &marker_reads {
                let (table, key) = reads[index].target();
                keys.push(crate::regional::regional_marker_key(
                    table_id_from_history(table.history_id)?,
                    table,
                    key,
                )?);
            }
            let reads_receipt = receipt_key.is_some();
            keys.extend(receipt_key);
            let expected = keys.len();
            let mut values = catalog
                .attempt
                .get_batch_primary_layouts(keys, &mut catalog.primary_layouts)
                .await?;
            if values.len() != expected {
                return Err(StorageError::internal(
                    "KV write observation returned the wrong count",
                ));
            }
            // The receipt answers before the tables are confirmed, so it
            // outlives a moved version that discards the items.
            if reads_receipt {
                catalog.receipt_read.install(values.pop().flatten())?;
            }
            if catalog
                .attempt
                .root_attempt()
                .native_pipelined_version_moved()
            {
                return Ok(None);
            }
            let (images, markers) = values.split_at(reads.len());
            let hydrated = decode_primary_items(
                reads
                    .iter()
                    .zip(images)
                    .map(|(read, value)| (read.target().0, value.as_deref())),
                reads
                    .len()
                    .checked_mul(storage_types::MaterializedItemRecord::encoded_length_bound())
                    .ok_or_else(|| StorageError::internal("Primary observation bound overflow"))?,
            )?;
            for (read, item) in reads.iter().zip(&hydrated) {
                if let Some(item) = item {
                    item.stored.item.require_physical_keys(
                        read.target().1,
                        "KV observation content differs from physical key",
                    )?;
                }
            }
            let mut items: Vec<ItemWriteObservation> = hydrated
                .into_iter()
                .map(|item| match item {
                    None => ItemWriteObservation::Absent,
                    Some(item) => ItemWriteObservation::Live {
                        stored: Box::new(item.stored),
                        provenance: item.provenance,
                        ttl_epoch: item.ttl_epoch,
                    },
                })
                .collect();
            for (index, value) in marker_reads.into_iter().zip(markers) {
                let marker = value
                    .as_deref()
                    .map(storage_types::RegionalMarker::decode)
                    .transpose()?;
                items[index].attach_marker(marker)?;
            }
            drop(values);
            // GSI phases come from the confirmed catalog binding.
            let lifecycles = lifecycle_tables
                .into_iter()
                .map(|table| {
                    (
                        table.info.table_name.clone(),
                        GsiProjectionLifecycle::from_binding(table),
                    )
                })
                .collect();
            combine_write_observations(
                reads,
                storage_types::Exact::try_new(reads.len(), items)?,
                lifecycles,
            )
            .map(Some)
        });
        match result? {
            Some(observations) => Ok(observations),
            None => Err(crate::catalog::pipelined_version_moved()),
        }
    }

    async fn prepare_primary_upsert(
        &mut self,
        item: &AcceptedUpsert,
        effects: &LiveItemMetadata<'_>,
        writes: TtlIndexWriteBatch,
    ) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let mut prepared = std::mem::replace(
                &mut catalog.pending_items().prepared,
                Ok(Default::default()),
            )?;
            let image = match prepared.primary.take(item) {
                Some(image) => image,
                None => crate::write_preparation::PreparedPrimaryWrite::try_new(item.into())?,
            };
            catalog.pending_items().prepared = Ok(prepared);
            let table_id = table_id_from_history(item.table.history_id)?;
            let mut changes = image.prepare(table_id, effects)?;
            let ttl = ttl_index_mutations(TtlIndexScope::for_table(&item.table)?, writes)?;
            changes
                .try_reserve(ttl.len())
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
            changes.extend(ttl);
            catalog.append_dynamo_mutations(changes)?;
            Ok(())
        })
    }

    fn stage_primary_delete(
        &mut self,
        item: &AcceptedDeleteItem,
        writes: TtlIndexWriteBatch,
    ) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, sync {
            let table_id = table_id_from_history(item.table.history_id)?;
            let ttl = ttl_index_mutations(TtlIndexScope::for_table(&item.table)?, writes)?;
            let mut changes = Vec::new();
            changes
                .try_reserve(ttl.len() + 1)
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
            changes.push(crate::KvMutation::Delete {
                key: crate::item_read::primary_item_key(table_id, &item.table, &item.key)?,
            });
            changes.extend(ttl);
            catalog.append_dynamo_mutations(changes)?;
            Ok(())
        })
    }

    type PreparedWrites = KvPreparedWrites;
    fn install_prepared_writes(&mut self, writes: StorageResult<Self::PreparedWrites>) {
        if let Err(error) = &writes {
            self.attempt.root_attempt().settlement().reject_error(error);
        }
        self.pending_items().prepared = writes;
    }

    fn prepare_put_items(&mut self, items: &[&BoundPutItem]) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, sync {
            catalog.pending_items().prepared = Ok(Default::default());
            KvPreparedWrites::try_new(items).map(|writes| {
                catalog.pending_items().prepared = Ok(writes);
            })
        })
    }
}

pub(crate) async fn apply_ttl_index_writes<A: KvAttempt>(
    attempt: &mut A,
    scope: Option<TtlIndexScope>,
    writes: impl IntoIterator<Item = TtlIndexWrite>,
) -> StorageResult<()> {
    attempt.stage(ttl_index_mutations(scope, writes)?)
}

/// `scope` is absent only for a table without a TTL policy, which has no
/// index write.
pub(crate) fn ttl_index_mutations(
    scope: Option<TtlIndexScope>,
    writes: impl IntoIterator<Item = TtlIndexWrite>,
) -> StorageResult<Vec<KvMutation>> {
    let mut mutations = Vec::new();
    for write in writes {
        let (upsert, key) = match write {
            TtlIndexWrite::Delete(key) => (false, key),
            TtlIndexWrite::Upsert(key) => (true, key),
        };
        let scope =
            scope.ok_or_else(|| StorageError::internal("KV TTL write has no bound TTL index"))?;
        let key = encode_index_key(scope, &key)?;
        mutations
            .try_reserve(1)
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        // Empty markers never hold chunks.
        mutations.push(if upsert {
            KvMutation::PutUnchunked {
                key,
                value: Vec::new(),
            }
        } else {
            KvMutation::DeleteUnchunked { key }
        });
    }
    Ok(mutations)
}
