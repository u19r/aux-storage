use storage_types::{
    BatchWriteItemEncodeRequest, BatchWriteItemRequest, BatchWriteItemResponse, StorageResult,
    TableName, TransactWriteItemsEncodeRequest, TransactWriteItemsResponse, VecMap, WriteRequest,
};

use crate::{
    admission::AdmissionClass,
    database_manager::{DatabaseManager, record_storage_operation},
    entity_envelope_apply::{PutEnvelope, current_updated_at_ms, stamp_put},
};

impl DatabaseManager {
    /// In single-table mode, stamps each put with its own table and `u_at`.
    /// `UnprocessedItems` still echoes what the caller sent.
    pub async fn batch_write_item(
        &self,
        mut request: BatchWriteItemRequest,
    ) -> StorageResult<BatchWriteItemResponse> {
        let updated_at_ms = current_updated_at_ms();
        // What stamping appended to each put, for the echo.
        let mut appended = Vec::new();
        if self.single_table_mode_enabled() {
            for (table, write_requests) in request.request_items.iter_mut() {
                for put in write_requests
                    .iter_mut()
                    .filter_map(|write_request| write_request.put_request.as_mut())
                {
                    if let Some(bytes) =
                        stamp_put(&mut put.item, batch_envelope(table, updated_at_ms))?
                    {
                        appended.push((put.item.payload_len(), bytes));
                    }
                }
            }
        }
        let mut response = self
            .run_dynamo_admitted("default", AdmissionClass::Write, |dynamo| {
                record_storage_operation("batch_write_item", async move {
                    let submitted = storage_common::WriteCostTally::batch(
                        request.request_items.values().flatten(),
                    );
                    let response = dynamo.batch_write_item(request).await?;
                    let completed = match &response.unprocessed_items {
                        Some(pending) => submitted.subtract(
                            &storage_common::WriteCostTally::batch(pending.values().flatten()),
                        ),
                        None => submitted,
                    };
                    completed.emit("batch_write_item");
                    Ok(response)
                })
            })
            .await?;
        if let Some(pending) = response
            .unprocessed_items
            .as_mut()
            .filter(|pending| !pending.is_empty())
        {
            restore_caller_items(pending, &appended);
        }
        Ok(response)
    }

    pub async fn batch_write_item_encode(
        &self,
        request: BatchWriteItemEncodeRequest,
    ) -> StorageResult<BatchWriteItemResponse> {
        self.batch_write_item(request.try_into()?).await
    }

    pub async fn transact_write_items_encode(
        &self,
        request: TransactWriteItemsEncodeRequest,
    ) -> StorageResult<TransactWriteItemsResponse> {
        self.transact_write_items(request.try_into()?).await
    }
}

fn batch_envelope(table: &TableName, updated_at_ms: i64) -> PutEnvelope<'_> {
    PutEnvelope {
        table: Some(table),
        updated_at_ms: Some(updated_at_ms),
    }
}

/// Removes from each unprocessed put what stamping appended. The provider
/// echoes the bytes it was sent, so length and ending identify a stamped put.
fn restore_caller_items(
    pending: &mut VecMap<TableName, Vec<WriteRequest>>,
    appended: &[(usize, Vec<u8>)],
) {
    for put in pending
        .iter_mut()
        .flat_map(|(_, writes)| writes)
        .filter_map(|write| write.put_request.as_mut())
    {
        let length = put.item.payload_len();
        appended
            .iter()
            .filter(|(stamped, _)| *stamped == length)
            .any(|(_, bytes)| put.item.remove_appended(bytes));
    }
}
