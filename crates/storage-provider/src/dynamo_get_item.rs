//! One GetItem decision over a native SQL or KV read attempt.

use std::future::Future;

use storage_types::{
    AttributeProjection, BoundTableInfo, CatalogVersion, Exact, GetItemRequest, GetItemResponse,
    IndexName, KeyAttributes, StorageError, StorageResult, WireItem, read_key_validation_error,
    validate_transact_key,
};

use crate::{
    BoundRangeReadPage, BoundRangeReadPlan, CachePublication, CatalogAttempt, CatalogStamp,
    GsiReadinessSnapshot, RangeReadItem, RangeReadPage, TableMetadataCache,
    dynamo_pipelined_authority::{begin_pipelined_authority, observe_catalog_authority},
    read_range_observation_default,
};

/// Borrowed metadata whose authority still needs confirmation.
#[derive(Clone, Copy)]
pub struct TableReadCandidate<'a> {
    pub table: &'a BoundTableInfo,
    pub stamp: CatalogStamp,
    pub catalog_version: Option<CatalogVersion>,
}

pub struct PrimaryReadBatch<'a> {
    pub tables: &'a [TableReadCandidate<'a>],
    pub reads: &'a [(&'a BoundTableInfo, &'a KeyAttributes)],
}

pub struct ReadObservationResult<T> {
    pub catalog_version: Option<CatalogVersion>,
    pub stamps: Option<Exact<Option<CatalogStamp>>>,
    pub result: StorageResult<T>,
}

/// A hint bound to candidate table incarnations. The normal Get still
/// resolves its table and constructs the only key allowed to match.
pub struct MappedQueryGet {
    pub source_history_id: storage_types::TableHistoryId,
    pub target_history_id: storage_types::TableHistoryId,
    pub index_name: Option<IndexName>,
    pub indexer: u8,
    pub sort: Option<String>,
    /// A second direct Get in the same partition, at a distinct fixed sort.
    pub sibling_sort: Option<String>,
}

/// Only physical point lookup belongs to the SQL or KV family.
///
/// The family lowerer checks index publication and reads a bounded physical
/// page. It does not parse Dynamo expressions or shape the API response.
pub trait ItemReadAttempt: CatalogAttempt {
    /// Whether every committed primary write is visible in its active indexes
    /// at this attempt's snapshot.
    fn has_immediate_gsi_consistency(&self) -> bool;

    /// Supplies an optional physical read plan without performing I/O.
    fn map_query_get(&mut self, _plan: Option<MappedQueryGet>) -> StorageResult<()> {
        Ok(())
    }

    /// Last physical read of a complete operation. KV settles with its caller.
    fn finish_primary_read(
        &mut self,
        batch: PrimaryReadBatch<'_>,
    ) -> impl Future<Output = StorageResult<ReadObservationResult<Exact<Option<WireItem>>>>> + Send
    {
        finish_primary_read_default(self, batch)
    }

    fn read_primary_item(
        &mut self,
        table: &BoundTableInfo,
        key: &KeyAttributes,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>> + Send;

    /// Batch point reads across tables on one native snapshot. The returned
    /// positions match the supplied pairs exactly.
    fn read_primary_pairs(
        &mut self,
        reads: &[(&BoundTableInfo, &KeyAttributes)],
    ) -> impl Future<Output = StorageResult<Exact<Option<WireItem>>>> + Send;

    fn read_gsi_readiness(
        &mut self,
        table: &BoundTableInfo,
        index: Option<&IndexName>,
    ) -> impl Future<Output = StorageResult<GsiReadinessSnapshot>> + Send {
        async move { crate::gsi_readiness_from_catalog(table, index) }
    }

    fn require_gsi_queryable(
        &mut self,
        table: &BoundTableInfo,
        index: &IndexName,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        async move {
            self.read_gsi_readiness(table, Some(index))
                .await?
                .require_queryable(index)
        }
    }

    /// Bit i covers the i-th partition, up to the inclusive sort bound. A
    /// backend without a bounded physical lookup returns None. It must never
    /// report a missing partition based on an incomplete observation.
    fn find_index_partitions(
        &mut self,
        _table: &BoundTableInfo,
        _index: &storage_types::GlobalSecondaryIndex,
        _partitions: &[String],
        _upper: Option<&str>,
    ) -> impl Future<Output = StorageResult<Option<u64>>> + Send {
        std::future::ready(Ok(None))
    }

    /// Observe actual authority and read only the matching candidate. A missing
    /// range represents a provisional binding error, never a synthetic target.
    fn read_range_observation(
        &mut self,
        candidate: crate::TableReadCandidate<'_>,
        range: Option<(&BoundRangeReadPlan<'_>, &BoundRangeReadPage<'_>)>,
    ) -> impl Future<
        Output = StorageResult<crate::ReadObservationResult<Option<RangeReadPage<RangeReadItem>>>>,
    > + Send {
        read_range_observation_default(self, candidate, range)
    }

    /// Native stores with independent logical lengths can skip reading images.
    fn read_statistics_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> impl Future<Output = StorageResult<crate::table_statistics::StatisticsPage>> + Send {
        crate::table_statistics::read_image_sizes(self, table, bound, page)
    }

    fn read_range_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> impl Future<Output = StorageResult<RangeReadPage<RangeReadItem>>> + Send;
}

/// Bind metadata and the item within one coherent native read attempt.
/// Projection and response shaping remain shared Dynamo policy.
pub async fn get_item_in_attempt<A: ItemReadAttempt>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    request: &GetItemRequest,
) -> StorageResult<(GetItemResponse, Option<CachePublication>)> {
    let (table, publication) = bindings
        .resolve_table(attempt, cache, &request.table_name)
        .await?;
    table.require_data_readable()?;
    let response = get_item_from_table(attempt, &table, request).await?;
    Ok((response, publication))
}

/// Execute against metadata already resolved in the caller's native snapshot.
/// The caller owns the request's table binding; item decisions stay shared.
pub async fn get_item_from_table<A: ItemReadAttempt>(
    attempt: &mut A,
    table: &BoundTableInfo,
    request: &GetItemRequest,
) -> StorageResult<GetItemResponse> {
    validate_get_key(table, request)?;
    finish_get_item(
        attempt.read_primary_item(table, &request.key).await?,
        request,
    )
}

fn validate_get_key(table: &BoundTableInfo, request: &GetItemRequest) -> StorageResult<()> {
    if request.key.len() != table.info.key_schema.len() {
        return Err(StorageError::raw_validation(
            "The provided key element does not match the schema",
        ));
    }
    validate_transact_key(&table.info, &request.key).map_err(read_key_validation_error)?;
    Ok(())
}

fn finish_get_item(
    item: Option<WireItem>,
    request: &GetItemRequest,
) -> StorageResult<GetItemResponse> {
    let Some(projection) = AttributeProjection::new(
        request.projection_expression.as_deref(),
        request.attributes_to_get.as_deref(),
        request.expression_attribute_names.as_ref(),
    ) else {
        return Ok(GetItemResponse {
            item,
            consumed_capacity: None,
        });
    };
    let item = item
        .map(|item| projection.project_wire(&item))
        .transpose()?;
    Ok(GetItemResponse {
        item,
        consumed_capacity: None,
    })
}

impl PrimaryReadBatch<'_> {
    pub fn check_pairs(&self) -> StorageResult<()> {
        for (slot, candidate) in self.tables.iter().enumerate() {
            if candidate.stamp.history_id != candidate.table.history_id
                || self.tables[..slot].iter().any(|previous| {
                    previous.table.info.table_name == candidate.table.info.table_name
                })
            {
                return Err(StorageError::internal(
                    "point-read candidate identity differs or repeats",
                ));
            }
        }
        for (table, _) in self.reads {
            if !self
                .tables
                .iter()
                .any(|candidate| std::ptr::eq(candidate.table, *table))
            {
                return Err(StorageError::internal("point-read table has no candidate"));
            }
        }
        Ok(())
    }
}

pub(crate) async fn finish_get_item_in_attempt<A: ItemReadAttempt>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    request: &GetItemRequest,
) -> StorageResult<(GetItemResponse, Vec<crate::CachePublication>)> {
    use crate::dynamo_read_execution::confirm_read_observation;
    let (candidate, generation) = cache.candidate(&request.table_name);
    let Some(candidate) = candidate else {
        let (response, publication) =
            get_item_in_attempt(attempt, cache, bindings, request).await?;
        return Ok((response, publication.into_iter().collect()));
    };
    let prepared = validate_get_key(&candidate.table, request);
    let tables = [candidate.read_candidate()];
    let reads = [(&*candidate.table, &request.key)];
    let result = attempt
        .finish_primary_read(PrimaryReadBatch {
            tables: &tables,
            reads: if prepared.is_ok() { &reads } else { &[] },
        })
        .await?;
    let (items, publications) =
        confirm_read_observation(cache, bindings, &[(candidate, generation)], result)?;
    prepared?;
    let item = items
        .into_single()
        .ok_or_else(|| StorageError::internal("point-read produced no item slot"))?;
    let response = finish_get_item(item, request)?;
    Ok((response, publications))
}

/// Version-aware authority and item loading for engines without early
/// settlement.
pub async fn finish_primary_read_default<A: ItemReadAttempt + ?Sized>(
    attempt: &mut A,
    batch: PrimaryReadBatch<'_>,
) -> StorageResult<ReadObservationResult<Exact<Option<WireItem>>>> {
    batch.check_pairs()?;
    let candidates = batch
        .tables
        .iter()
        .map(|candidate| (&candidate.table.info.table_name, Some(*candidate)));
    let initial = if begin_pipelined_authority(
        attempt,
        batch
            .tables
            .iter()
            .map(|candidate| candidate.catalog_version),
    )? {
        Some(attempt.read_primary_pairs(batch.reads).await)
    } else {
        None
    };
    let observation = observe_catalog_authority(attempt, candidates, initial).await?;
    Ok(observation
        .read(
            || attempt.read_primary_pairs(batch.reads),
            || Err(StorageError::internal("unconfirmed point-read authority")),
        )
        .await)
}
