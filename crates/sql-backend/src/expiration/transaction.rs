//! Physical expiration index and task-progress operations inside a SQL catalog
//! attempt.

use storage_common::TtlIndexWrite;
use storage_provider::maintenance::{ExpirationIndexLocator, ExpirationPort, ExpirationScanRead};
use storage_types::{BoundTableInfo, StorageResult};

use super::read::read_expiration_index;
use crate::{SqlAttempt, SqlLayout, catalog::SqlCatalogAttempt};

impl<A: SqlAttempt, L: SqlLayout> ExpirationPort for SqlCatalogAttempt<'_, A, L> {
    async fn scan_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        read: &ExpirationScanRead,
    ) -> StorageResult<(Vec<ExpirationIndexLocator>, bool)> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            read_expiration_index(
                catalog.attempt,
                catalog.engine,
                &read.into(),
                table.history_id,
            )
            .await
        })
    }

    async fn delete_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        writes: impl Iterator<Item = TtlIndexWrite> + Send,
    ) -> StorageResult<()> {
        // The primary partial index has no independently stale SQL entry.
        // Never clear metadata here: the current item may have been renewed.
        let _ = (table, writes);
        Ok(())
    }

    storage_provider::receipt_cleanup_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate, engine]
    );
}

impl<A: SqlAttempt, L: SqlLayout> storage_provider::TtlProjectionScanAttempt
    for SqlCatalogAttempt<'_, A, L>
{
    async fn scan_ttl_projections(
        &mut self,
        scan: &storage_provider::TtlProjectionScan,
    ) -> StorageResult<storage_provider::TtlProjectionPage> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let (rows, more) = read_expiration_index(
                catalog.attempt,
                catalog.engine,
                scan.read(),
                scan.table().history_id,
            )
            .await?;
            scan.finish_native(rows, more)
        })
    }
}
