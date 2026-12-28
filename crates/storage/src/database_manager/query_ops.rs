use std::sync::Arc;

use storage_provider::{RangeReadItem, RangeReadPage};
use storage_types::{
    IndexName, QueryTableRequest, StorageResult, StoredEntity, TableName, TryFromWireItem,
    WireItem, single_table_entity::SingleTableEntity,
};

#[cfg(feature = "fault-injection")]
use crate::database_manager::fault_plan::FaultPoint;
use crate::{
    QueryIndexInput, QueryTableInput,
    database_manager::{
        DatabaseManager, record_storage_operation,
        table_stamp_check::{project_table_stamp, verify_read_items},
    },
};

impl DatabaseManager {
    pub async fn query_table_map(
        &self,
        input: QueryTableInput,
    ) -> StorageResult<RangeReadPage<storage_types::AttributeMap>> {
        self.query_table_request(input.into())
            .await?
            .try_map(|item| item.to_attribute_map())
    }

    pub async fn query_table(
        &self,
        input: QueryTableInput,
    ) -> StorageResult<RangeReadPage<WireItem>> {
        self.query_table_request(input.into()).await
    }

    /// Queries a table this manager reads but never writes, such as an
    /// application's own source table: its writer does not stamp, so items
    /// skip the table stamp check (see `table_stamp_check`). Never use it for
    /// a table this manager writes.
    pub async fn query_unstamped_table(
        &self,
        input: QueryTableInput,
    ) -> StorageResult<RangeReadPage<WireItem>> {
        self.fetch_query_page(input.into()).await
    }

    pub async fn query_table_decode<T>(
        &self,
        input: QueryTableInput,
    ) -> StorageResult<RangeReadPage<T>>
    where
        T: TryFromWireItem,
    {
        self.query_table(input)
            .await?
            .try_map(T::try_from_wire_item)
    }

    /// Admit complete entities only when their persisted identity agrees with
    /// the independently observed physical table/key.
    pub async fn query_table_stored_entity<T>(
        &self,
        input: QueryTableInput,
    ) -> StorageResult<RangeReadPage<T>>
    where
        T: StoredEntity + SingleTableEntity,
    {
        let request: QueryTableRequest = input.into();
        let table = request.table_name.clone();
        self.query_source_page(request).await?.try_map(|source| {
            let entity = T::try_from_stored_item(&source.item)?;
            entity.validate_stored_identity(&source.item)?;
            entity.validate_addressed_identity(&table, &source.key)?;
            Ok(entity)
        })
    }

    /// Bit i is set when partition i may contain a row at or below the
    /// inclusive sort bound. Accepts 1 to 64 distinct string partitions.
    /// None means the provider needs ordinary per-partition queries. The
    /// result covers one index observation only and cannot authorize writes.
    pub async fn find_index_partitions(
        &self,
        table: TableName,
        index: IndexName,
        partitions: Arc<[String]>,
        upper: Option<String>,
    ) -> StorageResult<Option<u64>> {
        self.run_dynamo_admitted(
            "default",
            crate::admission::AdmissionClass::RangeRead,
            |dynamo| {
                record_storage_operation("find_index_partitions", async move {
                    dynamo
                        .find_index_partitions(table, index, partitions, upper)
                        .await
                })
            },
        )
        .await
    }

    pub async fn query_index_map(
        &self,
        input: QueryIndexInput,
    ) -> StorageResult<RangeReadPage<storage_types::AttributeMap>> {
        self.query_table_request(input.into())
            .await?
            .try_map(|item| item.to_attribute_map())
    }

    pub async fn query_index(
        &self,
        input: QueryIndexInput,
    ) -> StorageResult<RangeReadPage<WireItem>> {
        self.query_table_request(input.into()).await
    }

    pub async fn query_index_decode<T>(
        &self,
        input: QueryIndexInput,
    ) -> StorageResult<RangeReadPage<T>>
    where
        T: TryFromWireItem,
    {
        self.query_index(input)
            .await?
            .try_map(T::try_from_wire_item)
    }

    /// Aux extension: query items with a separate decoded storage key per item.
    /// Uses the same query rules as `query_table`, including response
    /// projection. Keys are logical table/index addresses, not raw backend
    /// bytes or row IDs. Prefer `query_table_stored_entity` for automatic
    /// entity identity checks.
    pub async fn query_source_page(
        &self,
        mut request: QueryTableRequest,
    ) -> StorageResult<RangeReadPage<RangeReadItem>> {
        let table = self.stamped_query_table(&mut request);
        let mut page = self
            .run_dynamo_admitted(
                "default",
                crate::admission::AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("query_source_page", async move {
                        let page = dynamo.query_source_page(request).await?;
                        let bytes = page
                            .items
                            .iter()
                            .map(|row| row.item.payload_len() as u64)
                            .sum();
                        storage_common::record_read_cost(
                            "query_source_page",
                            "query",
                            page.items.len(),
                            bytes,
                        );
                        Ok(page)
                    })
                },
            )
            .await?;
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Query) {
            Self::check_items(
                plan,
                FaultPoint::Query,
                page.items.iter().map(|source| &source.item),
            )?;
        }
        if let Some(table) = &table {
            verify_read_items(table, page.items.iter_mut().map(|source| &mut source.item))?;
        }
        Ok(page)
    }

    async fn query_table_request(
        &self,
        mut request: QueryTableRequest,
    ) -> StorageResult<RangeReadPage<WireItem>> {
        let table = self.stamped_query_table(&mut request);
        let mut page = self.fetch_query_page(request).await?;
        if let Some(table) = &table {
            verify_read_items(table, &mut page.items)?;
        }
        Ok(page)
    }

    /// The admitted range read under every query page entry; the caller owns
    /// the table stamp decision.
    async fn fetch_query_page(
        &self,
        request: QueryTableRequest,
    ) -> StorageResult<RangeReadPage<WireItem>> {
        let operation = if request.index_name.is_some() {
            "query_index"
        } else {
            "query_table"
        };
        let page = self
            .run_dynamo_admitted(
                "default",
                crate::admission::AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation(operation, async move {
                        let page = dynamo.query_page(request).await?;
                        super::item_cost::returned_items(operation, "query", &page.items);
                        Ok(page)
                    })
                },
            )
            .await?;
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::Query) {
            Self::check_items(plan, FaultPoint::Query, page.items.iter())?;
        }
        Ok(page)
    }

    /// In single-table mode, the queried table, with the stamp added to the
    /// request's projection.
    fn stamped_query_table(&self, request: &mut QueryTableRequest) -> Option<TableName> {
        let table = self.stamped_table(&request.table_name)?;
        project_table_stamp(
            &mut request.projection_expression,
            None,
            request.expression_attribute_names.as_ref(),
        );
        Some(table)
    }
}
