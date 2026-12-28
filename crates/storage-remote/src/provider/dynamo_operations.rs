//! Dynamo operations forwarded to a remote Dynamo endpoint.
//!
//! The remote service owns each operation, including the complete ReadSequence
//! graph and its native snapshot.

use std::sync::Arc;

use async_trait::async_trait;
use storage_provider::DynamoOperations;
use storage_types::{
    CreateTableRequest, CreateTableResponse, DeleteTableRequest, DeleteTableResponse,
    DescribeTableRequest, DescribeTableResponse, GetStreamRecordsRequest, GetStreamRecordsResponse,
    IndexName, StorageError, StorageResult, StoredTableInfo, TableName, UpdateTableRequest,
    UpdateTableResponse, WireItem,
};

use super::RemoteStorageProvider;

macro_rules! forward_dynamo_operations {
    ($(
        $action:ident: $target:literal,
        $remote:ident, $manager:ident, $request:ident, $response:ident,
        $decoder:ident, $metric:literal, $replay:ident, $admission:ident;
    )+) => {
        #[async_trait]
        impl DynamoOperations for RemoteStorageProvider {
            async fn describe_system_stream(
                &self,
                request: storage_types::DescribeSystemStreamRequest,
            ) -> StorageResult<storage_types::DescribeSystemStreamResponse> {
                self.invoke("DynamoDB_20120810.DescribeSystemStream", &request).await
            }

            $(async fn $remote(
                    &self,
                    request: storage_types::$request,
                ) -> StorageResult<storage_types::$response> {
                    self.invoke($target, &request).await
                })+

            async fn get_table_info(&self, table_name: TableName) -> StorageResult<Arc<StoredTableInfo>> {
                self.get_table_info_inner(&table_name).await.map(Arc::new)
            }

            async fn table_stream_checkpoint(
                &self,
                _target: storage_types::TableHistoryTarget,
            ) -> StorageResult<storage_types::TableStreamCheckpoint> {
                Err(StorageError::unsupported(
                    "remote table stream tail is unavailable",
                ))
            }

            async fn get_stream_records(
                &self,
                request: GetStreamRecordsRequest,
            ) -> StorageResult<GetStreamRecordsResponse> {
                self.invoke("DynamoDB_20120810.GetStreamRecords", &request)
                    .await
            }

            async fn create_table(
                &self,
                request: CreateTableRequest,
            ) -> StorageResult<CreateTableResponse> {
                let table_name = request.table_name.clone();
                let response = self.create_table_endpoint(request).await?;
                if !Self::should_enforce_managed_table_controls(&table_name)
                    && response.table_description.table_status != storage_types::TableStatus::Active
                {
                    self.wait_for_table_active(&table_name, Some(&response.table_description.table_id))
                        .await?;
                }
                self.enable_managed_table_controls(&table_name, &response.table_description.table_id)
                    .await?;
                Ok(response)
            }

            async fn create_table_endpoint(
                &self,
                request: CreateTableRequest,
            ) -> StorageResult<CreateTableResponse> {
                self.invoke("DynamoDB_20120810.CreateTable", &request).await
            }

            async fn delete_table(
                &self,
                request: DeleteTableRequest,
            ) -> StorageResult<DeleteTableResponse> {
                let table_name = request.table_name.clone();
                let response = self.delete_table_endpoint(request).await?;
                self.wait_for_table_absent(&table_name, &response.table_description.table_id)
                    .await?;
                Ok(response)
            }

            async fn update_table(
                &self,
                request: UpdateTableRequest,
            ) -> StorageResult<UpdateTableResponse> {
                self.invoke("DynamoDB_20120810.UpdateTable", &request).await
            }

            async fn query_page(
                &self,
                request: storage_types::QueryTableRequest,
            ) -> StorageResult<storage_provider::RangeReadPage<WireItem>> {
                self.query_table_page(&request).await
            }

            async fn query_source_page(
                &self,
                request: storage_types::QueryTableRequest,
            ) -> StorageResult<storage_provider::RangeReadPage<storage_provider::RangeReadItem>> {
                let page: storage_provider::RangeReadPage<storage_provider::RangeReadItem> = self
                    .invoke("DynamoDB_20120810.QuerySourcePage", &request)
                    .await?;
                page.finish()
            }

            async fn read_gsi_readiness_records(
                &self,
                table_name: &TableName,
                index_names: &[IndexName],
            ) -> StorageResult<Vec<storage_provider::GsiReadinessRecord>> {
                let response: DescribeTableResponse = self
                    .invoke(
                        "DynamoDB_20120810.DescribeTable",
                        &DescribeTableRequest {
                            table_name: table_name.clone(),
                        },
                    )
                    .await?;
                let indexes = response.table.global_secondary_indexes.unwrap_or_default();
                Ok(
                    super::provider_helpers::gsi_index_readiness(&indexes, index_names)?
                        .into_iter()
                        .map(
                            |(index_name, readiness)| storage_provider::GsiReadinessRecord {
                                table_name: table_name.clone(),
                                index_name,
                                readiness,
                            },
                        )
                        .collect(),
                )
            }
        }
    };
}

storage_types::dynamo_operation_contract!(forward_dynamo_operations);
