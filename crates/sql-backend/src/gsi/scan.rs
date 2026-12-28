//! Protected SQL base-table scan for one GSI build page.

use storage_backfill::{GsiScanPageEnd, GsiScanSourcePage, GsiScannedSourceItem};
use storage_provider::{CATALOG_READ_BYTES, maintenance::GsiScanSource};
use storage_types::{
    BoundTableInfo, KeyAttributes, StorageError, StorageResult, StoredWireItem, storage_serde,
};

use super::sql_statements;
use crate::{ReadProtection, SqlAttempt, SqlLayout, SqlQueryPage, SqlRow, SqlValue};

pub(crate) async fn read_scan_source_page<A: SqlAttempt, L: SqlLayout>(
    catalog: &mut crate::catalog::SqlCatalogAttempt<'_, A, L>,
    source: GsiScanSource<'_>,
) -> StorageResult<GsiScanSourcePage<Vec<u8>>> {
    let engine = catalog.engine;
    let GsiScanSource {
        table,
        target: _,
        after,
        limit,
    } = source;
    let start = after
        .map(|bytes| storage_serde::from_bytes::<KeyAttributes>(bytes))
        .transpose()?;
    let mut page = catalog
        .attempt
        .query(
            sql_statements::scan_source_statement(engine, table, start.as_ref(), limit)?,
            if engine.engine() == crate::SqlEngine::Postgres {
                ReadProtection::Snapshot
            } else {
                ReadProtection::Conflict
            },
            CATALOG_READ_BYTES,
        )
        .await?;
    let mut ordered_keys = Vec::new();
    if engine.engine() == crate::SqlEngine::Postgres {
        for row in &mut page.rows {
            ordered_keys.push(decode_ordered_source_row(row)?);
        }
    }
    let count = usize::try_from(u32::from(limit))
        .map_err(|_| StorageError::internal("GSI scan limit exceeds platform capacity"))?;
    let (items, next, more) = decode_scan_page(catalog, table, page, count, ordered_keys)?;
    // A completing page changes the binding phase under the exclusive catalog
    // lock. Leave that to a separate empty page: a page that holds FOR UPDATE
    // row locks must not wait for the exclusive lock behind a writer that
    // waits for one of those rows.
    let end = if more || !items.is_empty() {
        GsiScanPageEnd::Continue(
            next.ok_or_else(|| StorageError::internal("SQL GSI scan page has no cursor"))?,
        )
    } else {
        GsiScanPageEnd::Complete(())
    };
    Ok(GsiScanSourcePage {
        table: table.info.clone(),
        expected_after: after.cloned(),
        end,
        items,
    })
}

pub(super) fn decode_ordered_source_row(row: &mut SqlRow) -> StorageResult<Vec<u8>> {
    let mut values = std::mem::replace(row, SqlRow::new(Vec::new())).into_values();
    if values.is_empty() {
        return Err(StorageError::internal("ordered source row is empty"));
    }
    let SqlValue::Blob(key) = values.remove(0) else {
        return Err(StorageError::internal("ordered source traversal failed"));
    };
    // READ COMMITTED traversal can see an ordered entry whose primary row is
    // deleted while FOR UPDATE waits. Restart the whole attempt so traversal
    // and its checkpoint use fresh observations; never complete an empty page.
    if matches!(values.first(), Some(SqlValue::Null))
        && values.iter().all(|value| matches!(value, SqlValue::Null))
    {
        return Err(StorageError::logical_conflict(
            "GSI source changed during backfill",
        ));
    }
    *row = SqlRow::new(values);
    Ok(key)
}

type ScanRows = (Vec<GsiScannedSourceItem>, Option<Vec<u8>>, bool);

fn decode_scan_page<A: SqlAttempt, L: SqlLayout>(
    catalog: &crate::catalog::SqlCatalogAttempt<'_, A, L>,
    table: &BoundTableInfo,
    mut page: SqlQueryPage,
    count: usize,
    ordered_keys: Vec<Vec<u8>>,
) -> StorageResult<ScanRows> {
    page.more |= page.rows.len() > count;
    page.rows.truncate(count);
    let hydrated = crate::item_read::decode_image_page(
        catalog,
        table,
        &mut page,
        0,
        CATALOG_READ_BYTES.get(),
    )?;
    let more = page.more;
    let mut items = Vec::with_capacity(page.rows.len().min(count));
    let mut next = None;
    let mut ordered_keys = ordered_keys.into_iter();
    for (row, stored) in page.rows.into_iter().zip(hydrated) {
        let (item, key) = decode_scan_row(
            catalog.engine,
            table,
            row,
            stored.ok_or_else(|| StorageError::internal("Missing GSI source content"))?,
        )?;
        if let Some(physical) = ordered_keys.next()
            && crate::primary_key_layout::primary_address(table, &key)?.ordered != physical
        {
            return Err(StorageError::internal(
                "ordered source differs from physical identity",
            ));
        }
        next = Some(storage_serde::to_bytes(&key)?);
        items.push(item);
    }
    Ok((items, next, more))
}

fn decode_scan_row(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    row: SqlRow,
    stored: StoredWireItem,
) -> StorageResult<(GsiScannedSourceItem, KeyAttributes)> {
    let values = row.into_values();
    if values.len() != 1 + table.key_schema.len() {
        return Err(StorageError::internal(
            "SQL GSI source row has invalid width",
        ));
    }
    let physical = crate::item_read::decode_primary_key_columns(engine, table, &values[1..])?;
    stored.item.require_physical_keys(
        &physical,
        "SQL GSI source content differs from physical key",
    )?;
    let key = table.info.table_key_from_wire(&stored.item)?;
    Ok((
        GsiScannedSourceItem {
            item: stored.item,
            indexers: stored.indexers,
        },
        key,
    ))
}
