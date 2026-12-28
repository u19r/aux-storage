//! One SQL retention repository over the same native attempt used by streams.

use std::future::Future;

use storage_provider::maintenance::{RetentionStateWrite, StreamRetentionPort};
use storage_types::StorageResult;

use super::write;
use crate::{SqlAttempt, SqlLayout, catalog::SqlCatalogAttempt};

impl<A: SqlAttempt, L: SqlLayout> StreamRetentionPort for SqlCatalogAttempt<'_, A, L> {
    storage_provider::stream_retention_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][super, engine]
    );

    fn store_stream_trim_states(
        &mut self,
        states: Vec<RetentionStateWrite>,
    ) -> impl Future<Output = StorageResult<()>> {
        write::store_stream_trim_states(self.attempt, self.engine, states)
    }

    async fn load_table_history_retention(
        &mut self,
        table: &storage_types::BoundTableInfo,
        protection: storage_types::ReadProtection,
    ) -> StorageResult<Option<storage_provider::StreamTrimState>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let scope = storage_provider::StreamTrimScope::table(
                storage_provider::table_retention_scope_id(table.history_id),
                table.table_name.clone(),
            );
            crate::retention::load_stream_trim_states(
                catalog.attempt,
                catalog.engine,
                &[scope],
                protection,
            )
            .await
            .map(|states| states.into_iter().next().flatten())
        })
    }
}
