use futures::{FutureExt, TryFutureExt, future};
use storage_types::{
    BatchGetItemRequest, BatchGetItemResponse, GetItemRequest, GetStreamRecordsRequest,
    GetStreamRecordsResponse, KeyAttributes, StorageError, StorageResult, TableName,
    TryFromWireItem, WireItem,
};

use crate::database_manager::{
    DatabaseManager, ResolvedGetItem, record_storage_operation,
    table_stamp_check::{project_table_stamp, verify_read_items, verify_stamped_map},
};

impl DatabaseManager {
    pub fn get_item<K>(
        &self,
        table_name: TableName,
        key: K,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>>
    where
        K: Into<KeyAttributes>,
    {
        self.get_item_with_consistent_read(table_name, key, true)
    }

    pub fn get_item_with_consistent_read<K>(
        &self,
        table_name: TableName,
        key: K,
        consistent_read: bool,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>>
    where
        K: Into<KeyAttributes>,
    {
        self.get_item_from_table_name(table_name, key.into(), consistent_read)
    }

    /// Consistent point read of a table this manager reads but never writes,
    /// such as an application's own source table: its writer does not stamp,
    /// so the item skips the table stamp check (see `table_stamp_check`).
    /// Never use it for a table this manager writes.
    pub fn get_unstamped_item<K>(
        &self,
        table_name: TableName,
        key: K,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>>
    where
        K: Into<KeyAttributes>,
    {
        let key = key.into();
        if key.is_empty() {
            return future::err(StorageError::invalid_or_missing_key()).left_future();
        }
        let mut request = GetItemRequest::new(table_name, key);
        request.consistent_read = Some(true);
        self.fetch_item(request)
            .map_ok(|response| response.item)
            .right_future()
    }

    pub fn get_item_with_resolved_operation(
        &self,
        resolved: ResolvedGetItem,
        consistent_read: bool,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>> {
        let ResolvedGetItem { operation, key } = resolved;
        self.get_item_from_table_name(operation.logical_table_name, key, consistent_read)
    }

    fn get_item_from_table_name(
        &self,
        table_name: TableName,
        key: KeyAttributes,
        consistent_read: bool,
    ) -> impl Future<Output = StorageResult<Option<WireItem>>> {
        if key.is_empty() {
            return future::err(StorageError::invalid_or_missing_key()).left_future();
        }
        let mut request = GetItemRequest::new(table_name, key);
        request.consistent_read = Some(consistent_read);
        self.get_item_request(request)
            .map_ok(|response| response.item)
            .right_future()
    }

    pub fn get_item_decode<K, T>(
        &self,
        table_name: TableName,
        key: K,
    ) -> impl Future<Output = StorageResult<Option<T>>>
    where
        K: Into<KeyAttributes>,
        T: TryFromWireItem,
    {
        self.get_item_decode_with_consistent_read(table_name, key, true)
    }

    /// The read future is the same type for every key and entity, so each
    /// entity adds only its decode.
    pub fn get_item_decode_with_consistent_read<K, T>(
        &self,
        table_name: TableName,
        key: K,
        consistent_read: bool,
    ) -> impl Future<Output = StorageResult<Option<T>>>
    where
        K: Into<KeyAttributes>,
        T: TryFromWireItem,
    {
        // Map the read in place. Capturing the already-built future in an
        // async block reserves space for both the capture and its await.
        self.get_item_from_table_name(table_name, key.into(), consistent_read)
            .map(|item| item?.as_ref().map(T::try_from_wire_item).transpose())
    }

    pub async fn batch_get_item(
        &self,
        request: BatchGetItemRequest,
    ) -> StorageResult<BatchGetItemResponse> {
        self.batch_get_item_retaining(request, ())
            .await
            .map(|(response, ())| response)
    }

    pub(crate) async fn batch_get_item_retaining<R: Send + 'static>(
        &self,
        mut request: BatchGetItemRequest,
        reservation: R,
    ) -> StorageResult<(BatchGetItemResponse, R)> {
        let is_single_table = self.single_table_mode_enabled();
        if is_single_table {
            for (_, keys) in request.request_items.iter_mut() {
                project_table_stamp(
                    &mut keys.projection_expression,
                    keys.attributes_to_get.as_mut(),
                    keys.expression_attribute_names.as_ref(),
                );
            }
        }
        let (mut response, reservation) = self
            .run_dynamo_admitted(
                "default",
                crate::admission::AdmissionClass::RangeRead,
                |dynamo| async move {
                    let response = record_storage_operation("batch_get_item", async move {
                        let response = dynamo.batch_get_item(request).await?;
                        super::item_cost::batch_get("batch_get_item", &response);
                        Ok(response)
                    })
                    .await?;
                    // Detached task output destroys the payload before its
                    // reservation. Only the response contributes profiling
                    // bytes.
                    Ok((response, reservation))
                },
            )
            .await?;
        if is_single_table {
            for (table, items) in response
                .responses
                .iter_mut()
                .flat_map(|tables| tables.iter_mut())
            {
                verify_read_items(table, items)?;
            }
        }
        Ok((response, reservation))
    }

    pub async fn get_stream_records_for_table_name(
        &self,
        table_name: &TableName,
        page_token: Option<&str>,
        limit: Option<u32>,
    ) -> StorageResult<GetStreamRecordsResponse> {
        let request = GetStreamRecordsRequest::table(
            table_name.clone(),
            page_token.map(str::to_owned),
            limit,
        );
        let mut response = self
            .run_dynamo_admitted(
                "default",
                crate::admission::AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("get_stream_records", async move {
                        let response = dynamo.get_stream_records(request).await?;
                        super::item_cost::stream_records("get_stream_records", &response);
                        Ok(response)
                    })
                },
            )
            .await?;
        if self.single_table_mode_enabled() {
            let stamp = storage_types::table_stamp::TableStamp::of(table_name);
            for item in response
                .records_mut()
                .iter_mut()
                .filter_map(|record| record.item.as_mut())
            {
                verify_stamped_map(table_name, stamp, item)?;
            }
        }
        Ok(response)
    }
}
