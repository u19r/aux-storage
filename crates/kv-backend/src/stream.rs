//! One KV stream attempt shared by catalog and row operations.

use std::future::Future;

use futures::future::BoxFuture;
use storage_types::{AttemptRequest, StorageResult};
use stream_provider::{StreamAttempt, StreamItem, StreamPartitioningSupport, StreamPort};

use crate::{
    KvAttempt, KvBackend, KvStore, catalog::KvCatalogAttempt, stream_read, stream_split,
    stream_write,
};

impl<A: KvAttempt> StreamAttempt for KvCatalogAttempt<'_, A> {
    stream_provider::stream_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate]
    );

    fn read_system_split_state(
        &mut self,
        _parent: &storage_types::SystemStreamLineageId,
        operation_id: &stream_provider::SystemStreamSplitOperationId,
    ) -> impl Future<
        Output = StorageResult<(
            stream_provider::SystemStreamHistory,
            Option<stream_provider::SystemStreamSplitReceipt>,
        )>,
    > + Send {
        stream_split::read_split_state(self.attempt, operation_id)
    }

    async fn store_user_item(&mut self, row: StreamItem) -> StorageResult<()> {
        stream_write::store_user_item(self.attempt, row)
    }

    async fn load_table_history_states(
        &mut self,
        histories: &[storage_types::TableHistoryId],
    ) -> StorageResult<Vec<Option<storage_types::TableHistoryState>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let keys = histories
                .iter()
                .map(|history| {
                    crate::catalog::table_id_from_history(*history)
                        .map(crate::catalog::history_state_key)
                })
                .collect::<StorageResult<Vec<_>>>()?;
            let records = catalog.attempt.get_batch(keys, catalog.protection).await?;
            if records.len() != histories.len() {
                return Err(storage_types::StorageError::internal(
                    "Invalid table history catalog read",
                ));
            }
            records
                .into_iter()
                .zip(histories)
                .map(|(record, history)| {
                    record
                        .map(|bytes| crate::catalog::decode_table_history_state(&bytes, *history))
                        .transpose()
                        .map(Option::flatten)
                })
                .collect()
        })
    }

    fn read_retained_history(
        &mut self,
    ) -> impl Future<
        Output = StorageResult<(
            stream_provider::SystemStreamHistory,
            Vec<storage_types::SystemStreamPosition>,
        )>,
    > + Send {
        stream_read::read_retained_history(self.attempt, self.protection)
    }

    async fn load_system_retired_frontiers(
        &mut self,
        origins: &[storage_types::SystemStreamPosition],
    ) -> StorageResult<storage_types::Exact<Option<storage_types::SystemStreamPosition>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            stream_read::load_retired_positions(catalog.attempt, catalog.protection, origins).await
        })
    }

    async fn store_system_retired_frontiers(
        &mut self,
        frontiers: &[storage_types::SystemStreamPosition],
    ) -> StorageResult<()> {
        crate::stream_trim::raise_frontiers(self.attempt, frontiers)
    }

    async fn raise_system_retired_frontiers(
        &mut self,
        frontiers: Vec<storage_types::SystemStreamPosition>,
    ) -> StorageResult<()> {
        if crate::stream_history::is_versionstamped(self.attempt) {
            return crate::stream_trim::raise_frontiers(self.attempt, &frontiers);
        }
        stream_provider::compare_and_raise_frontiers(self, frontiers).await
    }

    fn read_system_page_start(
        &mut self,
    ) -> impl Future<Output = StorageResult<stream_provider::SystemStreamHistory>> + Send {
        crate::stream_history::read_page_start(self.attempt, self.protection)
    }

    fn read_system_page_start_snapshot(
        &mut self,
    ) -> impl Future<Output = StorageResult<stream_provider::SystemStreamHistory>> + Send {
        crate::stream_history::read_page_start_snapshot(self.attempt, self.protection)
    }

    fn apply_trim_page(
        &mut self,
        selected: &[stream_provider::SystemStreamTrimRecord],
        frontiers: &[storage_types::SystemStreamPosition],
        receipt: &stream_provider::SystemStreamTrimPageReceipt,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        crate::stream_trim::apply_page(self.attempt, selected, frontiers, receipt)
    }
}

impl<B: KvBackend + 'static> StreamPort for KvStore<B> {
    type Attempt<'native>
        = KvCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn partitioning_support(&self) -> StreamPartitioningSupport {
        StreamPartitioningSupport::KeyOrdered
    }

    fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        self.with_committed_catalog_attempt(request, step)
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
        self.with_catalog_attempt(request, step)
    }
}
