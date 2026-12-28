use storage_types::{BoundTableInfo, StorageResult, StoredWireItem};

use super::write::decode_projection;
use crate::{KvAttempt, catalog::KvCatalogAttempt};

pub(crate) async fn read_projection_page<A: KvAttempt>(
    catalog: &mut KvCatalogAttempt<'_, A>,
    table: &BoundTableInfo,
    range: crate::KvRange,
) -> StorageResult<(crate::KvRangePage, Vec<StoredWireItem>)> {
    infrastructure_provider::with_physical_record_attempt!(catalog, catalog, {
        let page = catalog.attempt.scan(range, catalog.protection).await?;
        let images = page
            .entries
            .iter()
            .map(|entry| decode_projection(table, &entry.value))
            .collect::<StorageResult<Vec<_>>>()?;
        Ok((page, images))
    })
}
