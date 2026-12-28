//! The complete local DynamoDB data and table operation surface.
//!
//! SQL and KV stores implement `DynamoPort`; one shared blanket implementation
//! owns their attempt-scoped Dynamo lifecycle. Remote forwarding can implement
//! this public trait directly without a local native transaction.

use std::sync::Arc;

use async_trait::async_trait;
use storage_types::{
    BatchGetItemRequest, BatchGetItemResponse, BatchWriteItemRequest, BatchWriteItemResponse,
    CreateTableRequest, CreateTableResponse, DeleteItemRequest, DeleteItemResponse,
    DeleteTableRequest, DeleteTableResponse, DescribeTableRequest, DescribeTableResponse,
    DescribeTimeToLiveRequest, DescribeTimeToLiveResponse, GetItemRequest, GetItemResponse,
    GetStreamRecordsRequest, GetStreamRecordsResponse, IndexName, ListStreamsRequest,
    ListStreamsResponse, ListTablesRequest, ListTablesResponse, PutItemRequest, PutItemResponse,
    QueryRequest, QueryResponse, ReadSequenceRequest, ReadSequenceResponse, ScanRequest,
    ScanResponse, StorageResult, StoredTableInfo, TableName, TransactGetItemsRequest,
    TransactGetItemsResponse, TransactWriteItemsRequest, TransactWriteItemsResponse,
    UpdateItemRequest, UpdateItemResponse, UpdateTableRequest, UpdateTableResponse,
    UpdateTimeToLiveRequest, UpdateTimeToLiveResponse,
};

/// One public operation is one native attempt per try, including all required
/// metadata, condition, item, index, TTL, stream, and receipt effects.
///
/// ReadSequence may make several native requests within that attempt. Its
/// shared executor owns the graph and response semantics; backend capabilities
/// may combine independent steps without changing the public result.
#[async_trait]
pub trait DynamoOperations: Send + Sync {
    async fn describe_system_stream(
        &self,
        _request: storage_types::DescribeSystemStreamRequest,
    ) -> StorageResult<storage_types::DescribeSystemStreamResponse> {
        Err(storage_types::StorageError::unsupported(
            "remote system stream discovery is unavailable",
        ))
    }

    async fn get_table_info(&self, table_name: TableName) -> StorageResult<Arc<StoredTableInfo>>;
    async fn create_table(&self, request: CreateTableRequest)
    -> StorageResult<CreateTableResponse>;
    /// AWS endpoint creation keeps its initial state until durable maintenance
    /// completes.
    async fn create_table_endpoint(
        &self,
        request: CreateTableRequest,
    ) -> StorageResult<CreateTableResponse> {
        self.create_table(request).await
    }
    async fn delete_table_endpoint(
        &self,
        request: DeleteTableRequest,
    ) -> StorageResult<DeleteTableResponse> {
        self.delete_table(request).await
    }
    async fn list_tables(&self, request: ListTablesRequest) -> StorageResult<ListTablesResponse>;
    async fn delete_table(&self, request: DeleteTableRequest)
    -> StorageResult<DeleteTableResponse>;
    async fn describe_table(
        &self,
        request: DescribeTableRequest,
    ) -> StorageResult<DescribeTableResponse>;
    async fn update_table(&self, request: UpdateTableRequest)
    -> StorageResult<UpdateTableResponse>;

    async fn put_item(&self, request: PutItemRequest) -> StorageResult<PutItemResponse>;
    async fn get_item(&self, request: GetItemRequest) -> StorageResult<GetItemResponse>;
    async fn update_item(&self, request: UpdateItemRequest) -> StorageResult<UpdateItemResponse>;
    async fn delete_item(&self, request: DeleteItemRequest) -> StorageResult<DeleteItemResponse>;
    async fn query(&self, request: QueryRequest) -> StorageResult<QueryResponse>;
    /// A local index occupancy hint. Remote services can omit this extension.
    async fn find_index_partitions(
        &self,
        _table: TableName,
        _index: IndexName,
        _partitions: Arc<[String]>,
        _upper: Option<String>,
    ) -> StorageResult<Option<u64>> {
        Ok(None)
    }
    /// Internal bounded Query retains source accounting before projection.
    async fn query_page(
        &self,
        request: storage_types::QueryTableRequest,
    ) -> StorageResult<crate::RangeReadPage<storage_types::WireItem>>;
    /// Aux extension: query items together with decoded table/index storage
    /// keys. Response projection still applies to items; keys remain separate.
    /// AWS DynamoDB does not implement the remote QuerySourcePage target.
    async fn query_source_page(
        &self,
        _request: storage_types::QueryTableRequest,
    ) -> StorageResult<crate::RangeReadPage<crate::RangeReadItem>> {
        Err(storage_types::StorageError::unsupported(
            "physical range source addresses unavailable",
        ))
    }
    async fn scan(&self, request: ScanRequest) -> StorageResult<ScanResponse>;
    async fn batch_get_item(
        &self,
        request: BatchGetItemRequest,
    ) -> StorageResult<BatchGetItemResponse>;
    async fn batch_write_item(
        &self,
        request: BatchWriteItemRequest,
    ) -> StorageResult<BatchWriteItemResponse>;
    async fn transact_get_items(
        &self,
        request: TransactGetItemsRequest,
    ) -> StorageResult<TransactGetItemsResponse>;
    async fn transact_write_items(
        &self,
        request: TransactWriteItemsRequest,
    ) -> StorageResult<TransactWriteItemsResponse>;
    /// Whether `transact_write_items_from_caller` uses the caller identity. A
    /// provider that forwards the request cannot, so a wrapper must not add
    /// anything to a tokenized request that differs between retries.
    fn accepts_caller_identity(&self) -> bool {
        false
    }
    /// `transact_write_items` for a request its wrapper rewrote; `identity`
    /// is what the caller sent.
    async fn transact_write_items_from_caller(
        &self,
        request: TransactWriteItemsRequest,
        _identity: Option<crate::CallerRequestIdentity>,
    ) -> StorageResult<TransactWriteItemsResponse> {
        self.transact_write_items(request).await
    }
    /// Commits destination effects, their replay receipt, and the current
    /// scheduled-job authority check in one native transaction.
    async fn transact_write_job_effect(
        &self,
        _request: TransactWriteItemsRequest,
        _authority: scheduled_bg_jobs::JobEffectAuthority,
    ) -> StorageResult<TransactWriteItemsResponse> {
        Err(storage_types::StorageError::unsupported(
            "atomic scheduled-job effects unavailable",
        ))
    }
    /// Finds a committed logical effect without reapplying it. The caller token
    /// must bind the immutable business operation, including tenant and target.
    /// Receipt identity excludes replaceable claim generations. None proves no
    /// commit was observed; it does not authorize a subsequent effect.
    async fn find_job_effect_receipt(
        &self,
        _token: &str,
        _authority: scheduled_bg_jobs::JobEffectAuthority,
    ) -> StorageResult<Option<TransactWriteItemsResponse>> {
        Err(storage_types::StorageError::unsupported(
            "scheduled-job receipt lookup unavailable",
        ))
    }
    /// Publishes terminal status with a protected common lifecycle observation.
    /// This cannot authorize execution of a cancelled or dead-lettered job.
    async fn transact_write_job_projection(
        &self,
        _request: crate::JobTerminalProjection,
        _authority: scheduled_bg_jobs::JobTerminalAuthority,
    ) -> StorageResult<TransactWriteItemsResponse> {
        Err(storage_types::StorageError::unsupported(
            "atomic scheduled-job projections unavailable",
        ))
    }
    async fn read_sequence(
        &self,
        request: ReadSequenceRequest,
    ) -> StorageResult<ReadSequenceResponse>;

    async fn update_time_to_live(
        &self,
        request: UpdateTimeToLiveRequest,
    ) -> StorageResult<UpdateTimeToLiveResponse>;
    async fn describe_time_to_live(
        &self,
        request: DescribeTimeToLiveRequest,
    ) -> StorageResult<DescribeTimeToLiveResponse>;
    async fn describe_stream(
        &self,
        request: storage_types::DescribeStreamRequest,
    ) -> StorageResult<storage_types::DescribeStreamResponse>;
    async fn get_shard_iterator(
        &self,
        request: storage_types::GetShardIteratorRequest,
    ) -> StorageResult<storage_types::GetShardIteratorResponse>;
    async fn get_records(
        &self,
        request: storage_types::GetRecordsRequest,
    ) -> StorageResult<storage_types::GetRecordsResponse>;
    async fn get_stream_records(
        &self,
        request: GetStreamRecordsRequest,
    ) -> StorageResult<GetStreamRecordsResponse>;
    async fn table_stream_checkpoint(
        &self,
        target: storage_types::TableHistoryTarget,
    ) -> StorageResult<storage_types::TableStreamCheckpoint>;
    async fn list_streams(&self, request: ListStreamsRequest)
    -> StorageResult<ListStreamsResponse>;

    /// Readiness records of the named indexes of one table.
    async fn read_gsi_readiness_records(
        &self,
        table_name: &TableName,
        index_names: &[IndexName],
    ) -> StorageResult<Vec<crate::GsiReadinessRecord>>;

    async fn read_gsi_index_readiness(
        &self,
        table_name: &TableName,
        index_names: &[IndexName],
    ) -> StorageResult<Vec<(IndexName, crate::GsiIndexReadiness)>> {
        crate::GsiReadinessSnapshot::from(
            self.read_gsi_readiness_records(table_name, index_names)
                .await?,
        )
        .select(index_names)
    }
}
