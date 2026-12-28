//! Physical record lowering reuses the catalog's caller-owned SQL attempt.

use infrastructure_provider::{
    batch::RecordBatch,
    limits::InfrastructureLimits,
    page::{RecordPage, RecordPageRequest},
    physical_attempt::PhysicalRecordAttempt,
    record::{ConditionalWriteResult, DurableRecord, DurableRecordKey},
};
use storage_types::{ReadProtection, StorageResult};

use super::{read, write};
use crate::{SqlAttempt, SqlLayout, catalog::SqlCatalogAttempt};

impl<A: SqlAttempt, L: SqlLayout> PhysicalRecordAttempt for SqlCatalogAttempt<'_, A, L> {
    fn read_protection(&self) -> ReadProtection {
        self.protection
    }

    fn reject_settlement(&mut self) {
        self.attempt.reject_settlement();
    }

    fn reject_settlement_error(&mut self, error: &storage_types::StorageError) {
        self.attempt.reject_settlement_error(error);
    }

    async fn has_records_in_namespace(
        &mut self,
        namespace: &str,
        protection: ReadProtection,
    ) -> StorageResult<bool> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let statement = super::sql_statements::existing_namespace_record(
                catalog.engine.engine(),
                namespace,
            )?;
            let page = catalog
                .attempt
                .query(statement, protection, std::num::NonZeroUsize::MIN)
                .await?;
            Ok(!page.rows.is_empty() || page.more)
        })
    }

    async fn find_record_generation(
        &mut self,
        resource_of: &DurableRecordKey,
        minimum: u64,
        protection: ReadProtection,
    ) -> StorageResult<Option<u64>> {
        infrastructure_provider::with_physical_record_attempt!(
            self,
            catalog,
            await read::find_record_generation(catalog, resource_of, minimum, protection)
        )
    }

    async fn load_records(
        &mut self,
        keys: &[DurableRecordKey],
        protection: ReadProtection,
        limits: InfrastructureLimits,
    ) -> StorageResult<Vec<Option<DurableRecord>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            read::load_records(catalog, keys, protection, limits).await
        })
    }

    async fn scan_records(
        &mut self,
        request: RecordPageRequest,
        limits: InfrastructureLimits,
    ) -> StorageResult<RecordPage> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            read::scan_records(catalog, limits, request).await
        })
    }

    async fn store_records(
        &mut self,
        batch: &RecordBatch<'_>,
    ) -> StorageResult<ConditionalWriteResult> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            write::store_records(catalog, batch).await
        })
    }
}
