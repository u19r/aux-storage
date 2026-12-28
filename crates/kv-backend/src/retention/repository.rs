//! One KV retention repository over the same native attempt used by streams.

use std::future::Future;

use storage_provider::maintenance::{RetentionStateWrite, StreamRetentionPort};
use storage_types::StorageResult;

use super::write;
use crate::{KvAttempt, catalog::KvCatalogAttempt};

impl<A: KvAttempt> StreamRetentionPort for KvCatalogAttempt<'_, A> {
    storage_provider::stream_retention_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][super]
    );

    fn store_stream_trim_states(
        &mut self,
        states: Vec<RetentionStateWrite>,
    ) -> impl Future<Output = StorageResult<()>> {
        std::future::ready(write::store_stream_trim_states(self.attempt, states))
    }

    async fn load_table_history_retention(
        &mut self,
        table: &storage_types::BoundTableInfo,
        protection: storage_types::ReadProtection,
    ) -> StorageResult<Option<storage_provider::StreamTrimState>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            load_table_retention(&*catalog.attempt, table, protection).await
        })
    }

    async fn read_table_history_start(
        &mut self,
        table: &storage_types::BoundTableInfo,
    ) -> StorageResult<(
        stream_provider::SystemStreamHistory,
        Option<storage_provider::StreamTrimState>,
    )> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let attempt = &*catalog.attempt;
            futures::try_join!(
                crate::stream_history::read_page_start(attempt, catalog.protection),
                load_table_retention(attempt, table, storage_types::ReadProtection::Snapshot),
            )
        })
    }
}

async fn load_table_retention<A: KvAttempt>(
    attempt: &A,
    table: &storage_types::BoundTableInfo,
    protection: storage_types::ReadProtection,
) -> StorageResult<Option<storage_provider::StreamTrimState>> {
    let scope = storage_provider::StreamTrimScope::table(
        storage_provider::table_retention_scope_id(table.history_id),
        table.table_name.clone(),
    );
    crate::retention::load_stream_trim_states(attempt, &[scope], protection)
        .await
        .map(|states| states.into_iter().next().flatten())
}
