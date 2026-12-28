//! Physical expiration index and task-progress operations inside a KV catalog
//! attempt.

use storage_common::TtlIndexWrite;
use storage_provider::maintenance::{ExpirationIndexLocator, ExpirationPort, ExpirationScanRead};
use storage_types::{BoundTableInfo, StorageResult};

use super::{key_layout::TtlIndexScope, read::read_expiration_index};
use crate::{KvAttempt, catalog::KvCatalogAttempt, item_write::apply_ttl_index_writes};

impl<A: KvAttempt> ExpirationPort for KvCatalogAttempt<'_, A> {
    async fn scan_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        read: &ExpirationScanRead,
    ) -> StorageResult<(Vec<ExpirationIndexLocator>, bool)> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            read_expiration_index(catalog.attempt, table, &read.into()).await
        })
    }

    async fn delete_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        writes: impl Iterator<Item = TtlIndexWrite> + Send,
    ) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let scope = TtlIndexScope::for_table(table)?;
            apply_ttl_index_writes(catalog.attempt, scope, writes).await
        })
    }

    storage_provider::receipt_cleanup_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate]
    );
}

impl<A: KvAttempt> storage_provider::TtlProjectionScanAttempt for KvCatalogAttempt<'_, A> {
    async fn scan_ttl_projections(
        &mut self,
        scan: &storage_provider::TtlProjectionScan,
    ) -> StorageResult<storage_provider::TtlProjectionPage> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let (rows, more) =
                read_expiration_index(catalog.attempt, scan.table(), scan.read()).await?;
            scan.finish_native(rows, more)
        })
    }
}
