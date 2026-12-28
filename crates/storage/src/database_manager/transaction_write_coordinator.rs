use storage_provider::CallerRequestIdentity;
use storage_types::{
    StorageResult, TableName, TransactWriteItem, TransactWriteItemsRequest,
    TransactWriteItemsResponse,
};

#[cfg(feature = "fault-injection")]
use crate::database_manager::fault_plan::FaultPoint;
use crate::{
    admission::AdmissionClass,
    database_manager::{
        DatabaseManager, ROUTED_DEFAULT_CONNECTION_ID, record_storage_operation,
        table_stamp_check::verify_error_images,
    },
    entity_envelope_apply::{
        PutEnvelope, UpdateEnvelope, UpdateTarget, apply_update_envelope, current_updated_at_ms,
        stamp_put,
    },
};

/// Which envelope parts a transaction entry adds (see
/// `entity_envelope_apply`).
#[derive(Clone, Copy)]
struct TransactionEnvelope {
    format_version: bool,
    updated_at: bool,
}

impl DatabaseManager {
    /// Performs one atomic destination write under a common runtime claim.
    /// Entity owners supply their metadata, and `u_at` is not stamped, so this
    /// replayable intent is unchanged. The format version and table stamp are
    /// deterministic, so they are recorded.
    pub async fn transact_write_job_effect(
        &self,
        mut request: TransactWriteItemsRequest,
        authority: scheduled_bg_jobs::JobEffectAuthority,
    ) -> StorageResult<TransactWriteItemsResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::TransactWrite) {
            self.check_transaction(plan, &request.transact_items)
                .await?;
        }
        let tables = self.stamp_transaction(
            &mut request.transact_items,
            TransactionEnvelope {
                format_version: true,
                updated_at: false,
            },
        )?;
        let response = self
            .run_dynamo_admitted("default", AdmissionClass::Write, |dynamo| {
                record_storage_operation("transact_write_job_effect", async move {
                    let cost = storage_common::WriteCostTally::transaction(&request.transact_items);
                    let response = dynamo.transact_write_job_effect(request, authority).await?;
                    cost.emit("transact_write_job_effect");
                    Ok(response)
                })
            })
            .await;
        verify_transaction_response(&tables, response)
    }

    /// Reconciles a logical destination effect from its durable native receipt.
    /// Include every immutable business identity in the caller token. A missing
    /// receipt does not establish rollback or grant current execution
    /// authority.
    pub async fn find_job_effect_receipt(
        &self,
        token: &str,
        authority: scheduled_bg_jobs::JobEffectAuthority,
    ) -> StorageResult<Option<TransactWriteItemsResponse>> {
        let token = token.to_owned();
        self.run_dynamo_admitted("default", AdmissionClass::PointRead, |dynamo| {
            record_storage_operation("find_job_effect_receipt", async move {
                dynamo.find_job_effect_receipt(&token, authority).await
            })
        })
        .await
    }

    /// Publishes application terminal status atomically with common lifecycle
    /// authority and its canonical replay receipt.
    pub async fn transact_write_job_projection(
        &self,
        mut request: storage_provider::JobTerminalProjection,
        authority: scheduled_bg_jobs::JobTerminalAuthority,
    ) -> StorageResult<TransactWriteItemsResponse> {
        let tables = self.stamp_transaction(
            request.items_mut(),
            TransactionEnvelope {
                format_version: true,
                updated_at: false,
            },
        )?;
        let response = self
            .run_dynamo_admitted("default", AdmissionClass::Write, |dynamo| {
                record_storage_operation("transact_write_job_projection", async move {
                    let cost = storage_common::WriteCostTally::transaction(request.items_mut());
                    let response = dynamo
                        .transact_write_job_projection(request, authority)
                        .await?;
                    cost.emit("transact_write_job_projection");
                    Ok(response)
                })
            })
            .await;
        verify_transaction_response(&tables, response)
    }

    /// Library entry: also records the entity format version on single-table
    /// entity updates.
    pub async fn transact_write_items(
        &self,
        request: TransactWriteItemsRequest,
    ) -> StorageResult<TransactWriteItemsResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::TransactWrite) {
            self.check_transaction(plan, &request.transact_items)
                .await?;
        }
        self.stamp_and_write(request, true).await
    }

    /// Wire entry for the HTTP front door. Stamps `u_at` and the table in
    /// single-table mode.
    pub async fn transact_write_items_request(
        &self,
        request: TransactWriteItemsRequest,
    ) -> StorageResult<TransactWriteItemsResponse> {
        #[cfg(feature = "fault-injection")]
        if let Some(plan) = self.watching_fault_plan(FaultPoint::TransactWrite) {
            self.check_transaction(plan, &request.transact_items)
                .await?;
        }
        self.stamp_and_write(request, false).await
    }

    /// Stamps a public transaction and runs it under the token identity of the
    /// request as the caller sent it: `u_at` differs between retries.
    async fn stamp_and_write(
        &self,
        mut request: TransactWriteItemsRequest,
        format_version: bool,
    ) -> StorageResult<TransactWriteItemsResponse> {
        let carries_identity = self
            .connection(ROUTED_DEFAULT_CONNECTION_ID)?
            .dynamo
            .accepts_caller_identity();
        let identity = if carries_identity {
            CallerRequestIdentity::try_for_token(&request)?
        } else {
            None
        };
        // A forwarding provider hashes what it receives, so a tokenized
        // request leaves `u_at` to the service that owns the receipt.
        let updated_at = carries_identity || request.client_request_token.is_none();
        let tables = self.stamp_transaction(
            &mut request.transact_items,
            TransactionEnvelope {
                format_version,
                updated_at,
            },
        )?;
        self.run_transact_write_items(request, identity, tables)
            .await
    }

    /// A plain function, not `async`, so callers' futures stay one level
    /// shallower; deep billing call graphs hit the compiler's recursion limit.
    fn run_transact_write_items(
        &self,
        request: TransactWriteItemsRequest,
        identity: Option<CallerRequestIdentity>,
        tables: Vec<Option<TableName>>,
    ) -> impl std::future::Future<Output = StorageResult<TransactWriteItemsResponse>> + Send + '_
    {
        self.run_dynamo_admitted("default", AdmissionClass::Write, |dynamo| {
            record_storage_operation("transact_write_items", async move {
                let cost = storage_common::WriteCostTally::transaction(&request.transact_items);
                let result = dynamo
                    .transact_write_items_from_caller(request, identity)
                    .await;
                if result.is_ok() {
                    cost.emit("transact_write_items");
                }
                verify_transaction_response(&tables, result)
            })
        })
    }

    /// Adds the envelope to each member. In single-table mode, returns each
    /// member's table so condition-failure images can be checked.
    fn stamp_transaction(
        &self,
        items: &mut [TransactWriteItem],
        envelope: TransactionEnvelope,
    ) -> StorageResult<Vec<Option<TableName>>> {
        let is_single_table = self.single_table_mode_enabled();
        let updated_at_ms = (is_single_table && envelope.updated_at).then(current_updated_at_ms);
        let mut tables = Vec::new();
        for item in items {
            if let Some(put) = item.put.as_mut()
                && is_single_table
            {
                stamp_put(
                    &mut put.item,
                    PutEnvelope {
                        table: Some(&put.table_name),
                        updated_at_ms,
                    },
                )?;
            }
            // A blank expression stays blank so validation rejects it.
            if let Some(update) = item.update.as_mut()
                && !update.update_expression.trim().is_empty()
            {
                apply_update_envelope(
                    UpdateTarget {
                        table: &update.table_name,
                        key: &update.key,
                        expression: &mut update.update_expression,
                        names: &mut update.expression_attribute_names,
                        values: &mut update.expression_attribute_values,
                    },
                    UpdateEnvelope {
                        format_version: envelope.format_version,
                        table_stamp: is_single_table,
                        updated_at_ms,
                    },
                )?;
            }
            if is_single_table {
                tables.push(member_table(item).cloned());
            }
        }
        Ok(tables)
    }
}

fn member_table(item: &TransactWriteItem) -> Option<&TableName> {
    item.put
        .as_ref()
        .map(|put| &put.table_name)
        .or_else(|| item.update.as_ref().map(|update| &update.table_name))
        .or_else(|| item.delete.as_ref().map(|delete| &delete.table_name))
        .or_else(|| item.condition_check.as_ref().map(|check| &check.table_name))
}

/// Checks the old images a cancelled transaction returns for its members.
fn verify_transaction_response(
    tables: &[Option<TableName>],
    response: StorageResult<TransactWriteItemsResponse>,
) -> StorageResult<TransactWriteItemsResponse> {
    if tables.is_empty() {
        return response;
    }
    response.map_err(|error| {
        verify_error_images(error, |index| tables.get(index).and_then(Option::as_ref))
    })
}
