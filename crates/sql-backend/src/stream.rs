//! One SQL stream attempt shared by catalog and row operations.

use std::{future::Future, sync::Arc};

use futures::future::BoxFuture;
use storage_types::{AttemptRequest, StorageResult};
use stream_provider::{StreamAttempt, StreamItem, StreamPartitioningSupport, StreamPort};

use crate::{
    SqlAttempt, SqlBackend, SqlLayout, SqlStore, catalog::SqlCatalogAttempt, stream_history,
    stream_read, stream_split, stream_write,
};

impl<A: SqlAttempt, L: SqlLayout> StreamAttempt for SqlCatalogAttempt<'_, A, L> {
    stream_provider::stream_attempt_methods!([infrastructure_provider::impl_native_attempt_methods][crate, engine]);

    fn read_system_split_state(
        &mut self,
        parent: &storage_types::SystemStreamLineageId,
        operation_id: &stream_provider::SystemStreamSplitOperationId,
    ) -> impl Future<
        Output = StorageResult<(
            stream_provider::SystemStreamHistory,
            Option<stream_provider::SystemStreamSplitReceipt>,
        )>,
    > + Send {
        stream_split::read_split_state(self.attempt, self.engine, parent, operation_id)
    }

    fn store_user_item(
        &mut self,
        row: StreamItem,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        stream_write::store_user_item(self.attempt, self.engine, row)
    }

    async fn load_table_history_states(
        &mut self,
        histories: &[storage_types::TableHistoryId],
    ) -> StorageResult<Vec<Option<storage_types::TableHistoryState>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            stream_read::load_history_table_states(
                catalog.attempt,
                catalog.engine,
                catalog.protection,
                histories,
            )
            .await
        })
    }

    async fn load_system_retired_frontiers(
        &mut self,
        origins: &[storage_types::SystemStreamPosition],
    ) -> StorageResult<storage_types::Exact<Option<storage_types::SystemStreamPosition>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            crate::stream_allocation::load_retired_offsets(
                catalog.attempt,
                catalog.engine,
                origins.iter(),
            )
            .await
        })
    }

    fn store_system_retired_frontiers(
        &mut self,
        frontiers: &[storage_types::SystemStreamPosition],
    ) -> impl Future<Output = StorageResult<()>> + Send {
        crate::stream_allocation::store_retired_offsets(self.attempt, self.engine, frontiers)
    }

    fn read_system_page_start(
        &mut self,
    ) -> impl Future<Output = StorageResult<stream_provider::SystemStreamHistory>> + Send {
        // The SQL history read is already a snapshot read.
        stream_history::read_history(self.attempt, self.engine)
    }

    fn apply_trim_page(
        &mut self,
        _selected: &[stream_provider::SystemStreamTrimRecord],
        frontiers: &[storage_types::SystemStreamPosition],
        receipt: &stream_provider::SystemStreamTrimPageReceipt,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        crate::stream_trim::apply_page(self.attempt, self.engine, frontiers, receipt)
    }
}

impl<B: SqlBackend + 'static> StreamPort for SqlStore<B> {
    type Attempt<'native>
        = SqlCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn partitioning_support(&self) -> StreamPartitioningSupport {
        StreamPartitioningSupport::NormalizeToSingle
    }

    fn with_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<R>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let request = request.with_default_scope(storage_types::AttemptScope::Data);
        let backend = Arc::clone(&self.backend);
        let engine = backend.engine();
        let attempt = async move {
            backend
                .with_attempt(request, move |native| {
                    Box::pin(async move {
                        let mut attempt = SqlCatalogAttempt::new(native, engine, request);
                        let result = step(&mut attempt).await?;
                        Ok(result)
                    })
                })
                .await
        };
        self.admission.settle(request, attempt)
    }
}
