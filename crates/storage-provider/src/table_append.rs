//! Table appends check catalog authority and write one stream row atomically.

use async_trait::async_trait;
use infrastructure_provider::physical_attempt::PhysicalRecordOperation;
use storage_types::{
    BoundTableInfo, StorageError, StorageResult, StreamItemId, TableHistoryTarget,
};
use stream_provider::{StreamAppendAllocation, StreamOperations, StreamPort, UserStreamAppend};

use crate::{CatalogAttempt, constants::TABLE_APPEND};

#[async_trait]
pub trait TableAppendOperations: Send + Sync {
    async fn append_table_item(
        &self,
        target: TableHistoryTarget,
        data: Vec<u8>,
    ) -> StorageResult<StreamItemId>;
}

/// Native service bundles expose both capabilities as one coherent object.
pub trait StorageStreamOperations: StreamOperations + TableAppendOperations {}
impl<T: StreamOperations + TableAppendOperations> StorageStreamOperations for T {}

#[async_trait]
impl<P: StreamPort> TableAppendOperations for P
where for<'native> P::Attempt<'native>: CatalogAttempt
{
    async fn append_table_item(
        &self,
        target: TableHistoryTarget,
        data: Vec<u8>,
    ) -> StorageResult<StreamItemId> {
        let append = UserStreamAppend::try_new(data, None, self.now())
            .map_err(|error| StorageError::from(error.into_storage_enum()))?;
        let result = storage_common::retry::retry_tries(
            self,
            self.attempt_deadlines(),
            TABLE_APPEND,
            |attempt_request, _| {
                let target = target.clone();
                let append = append.clone();
                StreamPort::with_committed_stream_attempt(self, attempt_request, move |attempt| {
                    Box::pin(async move { execute_table_append(attempt, target, append).await })
                })
            },
        )
        .await;
        let (staged, stamp) = result.map_err(qualify_append_error)?;
        staged
            .resolve(stamp.versionstamp)
            .map_err(qualify_append_error)
    }
}

async fn execute_table_append<A>(
    attempt: &mut A,
    target: TableHistoryTarget,
    append: UserStreamAppend,
) -> StorageResult<StreamAppendAllocation>
where
    A: stream_provider::StreamAttempt + CatalogAttempt,
{
    let mut operation = PhysicalRecordOperation::new(attempt);
    let attempt = operation.as_mut();
    let result = async {
        let table = resolve_append_table(attempt, &target).await?;
        let row = append.into_row(table.history_id.append_stream_name());
        attempt.append_stream_row(row).await
    }
    .await;
    operation.complete(result)
}

async fn resolve_append_table<A: CatalogAttempt>(
    attempt: &mut A,
    target: &TableHistoryTarget,
) -> StorageResult<std::sync::Arc<BoundTableInfo>> {
    let stamp = attempt
        .read_catalog_stamp(&target.table_name)
        .await?
        .filter(|stamp| stamp.history_id == target.history_id)
        .ok_or_else(|| StorageError::table_not_found(&target.table_name))?;
    attempt.read_table_at_stamp(&target.table_name, stamp).await
}

fn qualify_append_error(error: StorageError) -> StorageError {
    if error.is_commit_unknown() {
        return StorageError::commit_unknown("table append commit outcome is unresolved");
    }
    error
}
