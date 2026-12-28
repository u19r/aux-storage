//! Primary item reads over the shared ordered KV key/value format.

use storage_provider::{
    BoundRangeReadPage, BoundRangeReadPlan, ItemReadAttempt, RangeReadItem, RangeReadPage,
};
use storage_types::{
    BoundTableInfo, ItemProvenance, KeyAttributes, StorageError, StorageResult, StoredWireItem,
    TableKey, WireItem,
};

use crate::{
    KvAttempt,
    catalog::{KvCatalogAttempt, table_id_from_history},
    item_codec::PrimaryItemEnvelope,
    range_read::{PublicImage, RangeReadInput},
};

impl<A: KvAttempt> ItemReadAttempt for KvCatalogAttempt<'_, A> {
    fn has_immediate_gsi_consistency(&self) -> bool {
        true
    }

    fn map_query_get(
        &mut self,
        plan: Option<storage_provider::MappedQueryGet>,
    ) -> StorageResult<()> {
        self.attempt.native_map_query_get(plan)
    }

    async fn read_primary_item(
        &mut self,
        table: &BoundTableInfo,
        key: &KeyAttributes,
    ) -> StorageResult<Option<WireItem>> {
        self.read_primary_pairs(&[(table, key)])
            .await?
            .into_single()
            .ok_or_else(|| StorageError::internal("Missing primary point-read result"))
    }

    async fn read_primary_pairs(
        &mut self,
        reads: &[(&BoundTableInfo, &KeyAttributes)],
    ) -> StorageResult<storage_types::Exact<Option<WireItem>>> {
        let result = infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let mut physical = storage_types::try_vec_with_capacity(reads.len())?;
            for (table, key) in reads {
                physical.push(primary_item_key(
                    table_id_from_history(table.history_id)?,
                    table,
                    key,
                )?);
            }
            let values = catalog
                .attempt
                .get_batch_exact(physical, catalog.protection)
                .await?;
            if catalog
                .attempt
                .root_attempt()
                .native_pipelined_version_moved()
            {
                return Ok(None);
            }
            let requests = reads.iter().map(|(table, _)| *table).zip(values);
            let bound = reads
                .len()
                .checked_mul(storage_types::MaterializedItemRecord::encoded_length_bound())
                .ok_or_else(|| StorageError::internal("Primary batch bound overflow"))?;
            let results = storage_types::MaterializedItemRecord::decode_batch(
                requests,
                bound,
                |table, value, budget| {
                    let envelope = PrimaryItemEnvelope::decode(&value)?;
                    let start = value.len() - envelope.image.len();
                    let provenance = envelope.decode_provenance();
                    let item = storage_types::MaterializedItemRecord::decode_owned_within(
                        value,
                        start,
                        table.history_id,
                        budget,
                        table.info.max_indexers,
                    )?;
                    // Malformed content precedes a provenance error in this
                    // row.
                    provenance?;
                    Ok(item)
                },
            )?;
            for (item, (_, key)) in results.iter().zip(reads) {
                if let Some(item) = item {
                    item.require_physical_keys(
                        key,
                        "KV primary content differs from physical key",
                    )?;
                }
            }
            storage_types::Exact::try_new(reads.len(), results).map(Some)
        });
        match result? {
            Some(items) => Ok(items),
            None => Err(crate::catalog::pipelined_version_moved()),
        }
    }

    async fn find_index_partitions(
        &mut self,
        table: &BoundTableInfo,
        index: &storage_types::GlobalSecondaryIndex,
        partitions: &[String],
        upper: Option<&str>,
    ) -> StorageResult<Option<u64>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog
                .read_index_partition_mask(table, index, partitions, upper)
                .await
                .map(Some)
        })
    }

    async fn read_range_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> StorageResult<RangeReadPage<RangeReadItem>> {
        let result = infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog
                .read_projected_range::<PublicImage>(RangeReadInput { table, bound, page })
                .await
        });
        match result? {
            Some(page) => Ok(page),
            None => Err(crate::catalog::pipelined_version_moved()),
        }
    }
}

pub(crate) fn primary_item_key(
    table_id: u32,
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<Vec<u8>> {
    TableKey::encode_ordered_parts(&table.info.key_schema, key, |length, partition, sort| {
        crate::primary_key_layout::encode_item(table_id, &[&length, partition], sort)
    })
}

pub(crate) fn item_key_from_suffix(table_id: u32, suffix: &[u8]) -> StorageResult<Vec<u8>> {
    let (partition, sort) = crate::primary_key_layout::split_suffix(suffix)?;
    crate::primary_key_layout::encode_item(table_id, &[partition], sort)
}

/// Verified primary content and live row metadata.
pub(crate) struct HydratedPrimaryItem {
    pub stored: StoredWireItem,
    pub provenance: ItemProvenance,
    pub ttl_epoch: Option<i64>,
}

pub(crate) fn decode_primary_items<'a>(
    reads: impl ExactSizeIterator<Item = (&'a BoundTableInfo, Option<&'a [u8]>)>,
    maximum: usize,
) -> StorageResult<Vec<Option<HydratedPrimaryItem>>> {
    storage_types::MaterializedItemRecord::decode_batch(reads, maximum, decode_primary_item)
}

pub(crate) fn decode_primary_page(
    table: &BoundTableInfo,
    page: &crate::KvRangePage,
) -> StorageResult<Vec<HydratedPrimaryItem>> {
    storage_types::MaterializedItemRecord::decode_ordered_batch(
        page.entries.iter().map(|entry| entry.value.as_slice()),
        crate::constants::PAGE_READ_BYTES.get(),
        |value, budget| decode_primary_item(table, value, budget),
    )
}

fn decode_primary_item(
    table: &BoundTableInfo,
    value: &[u8],
    budget: &mut storage_types::PageByteBudget,
) -> StorageResult<HydratedPrimaryItem> {
    let envelope = PrimaryItemEnvelope::decode(value)?;
    let record = decode_primary_image(table, &envelope)?;
    Ok(HydratedPrimaryItem {
        stored: record.into_stored_within(budget, table.info.max_indexers)?,
        provenance: envelope.decode_provenance()?,
        ttl_epoch: envelope.ttl_epoch,
    })
}

pub(crate) fn select_primary_prefix(
    table: &storage_types::BoundTableInfo,
    page: &mut crate::KvRangePage,
) -> StorageResult<()> {
    storage_types::PageByteBudget::try_new(crate::constants::PAGE_READ_BYTES.get())?.limit_records(
        &mut page.entries,
        &mut page.more,
        |entry| {
            let envelope = PrimaryItemEnvelope::decode(&entry.value)?;
            Ok(decode_primary_image(table, &envelope)?.decoded_bytes())
        },
    )
}

fn decode_primary_image<'a>(
    table: &BoundTableInfo,
    envelope: &PrimaryItemEnvelope<'a>,
) -> StorageResult<storage_types::MaterializedItemRecord<'a>> {
    storage_types::MaterializedItemRecord::decode(
        envelope.image,
        table.history_id,
        storage_types::MaterializedItemRecord::encoded_length_bound(),
    )
}
