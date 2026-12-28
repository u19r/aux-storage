use storage_types::{StorageResult, TransactGetItemsRequest, TransactGetItemsResponse};

#[cfg(feature = "fault-injection")]
use crate::database_manager::fault_plan::FaultPoint;
use crate::{
    admission::AdmissionClass,
    database_manager::{
        DatabaseManager, ROUTED_DEFAULT_CONNECTION_ID, record_storage_operation,
        table_stamp_check::{project_table_stamp, verify_read_items},
    },
};

/// The encoded length of an item with no attributes.
const EMPTY_ITEM_BYTES: usize = "{}".len();

impl DatabaseManager {
    /// In single-table mode, checks response item `i` against get `i`'s table.
    pub async fn transact_get_items(
        &self,
        mut request: TransactGetItemsRequest,
    ) -> StorageResult<TransactGetItemsResponse> {
        let is_single_table = self.single_table_mode_enabled();
        let mut tables = Vec::new();
        if is_single_table {
            tables.reserve(request.transact_items.len());
            for item in &mut request.transact_items {
                project_table_stamp(
                    &mut item.get.projection_expression,
                    None,
                    item.get.expression_attribute_names.as_ref(),
                );
                tables.push(item.get.table_name.clone());
            }
        }
        let mut response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("transact_get_items", async move {
                        let response = dynamo.transact_get_items(request).await?;
                        let mut count = 0;
                        let mut bytes = 0;
                        for item in response
                            .responses
                            .iter()
                            .filter_map(|entry| entry.item.as_ref())
                        {
                            count += 1;
                            bytes += item.payload_len() as u64;
                        }
                        storage_common::record_read_cost("transact_get_items", "get", count, bytes);
                        Ok(response)
                    })
                },
            )
            .await?;
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::TransactGet) {
            Self::check_items(
                plan,
                FaultPoint::TransactGet,
                response
                    .responses
                    .iter()
                    .filter_map(|entry| entry.item.as_ref()),
            )?;
        }
        for (table, item) in tables.iter().zip(&mut response.responses) {
            verify_read_items(table, item.item.iter_mut())?;
            // A projection that matched only the stamp leaves the slot empty,
            // as one matching nothing does.
            item.item
                .take_if(|item| item.payload_len() == EMPTY_ITEM_BYTES);
        }
        Ok(response)
    }
}
