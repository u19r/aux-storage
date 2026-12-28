//! Ordered stream reads on the caller's SQL attempt.
use storage_types::{StorageError, StorageResult, StreamItemId, StreamName};
use stream_provider::{
    StreamItem, StreamPartitioningMode, StreamReadRequest, StreamRowPage, SystemStreamHistoryRead,
    SystemStreamHistoryReadPage,
};

use super::{row, sql_statements};
use crate::{
    ReadProtection, SqlAttempt, SqlLayout, catalog::SqlCatalogAttempt, constants::STREAM_READ_BYTES,
};

pub(crate) async fn read_system_history_pages<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    reads: &[SystemStreamHistoryRead],
) -> StorageResult<Vec<SystemStreamHistoryReadPage>> {
    let retired = crate::stream_allocation::load_retired_offsets(
        attempt,
        engine,
        reads.iter().map(|read| &read.after),
    )
    .await?;
    let statements = reads
        .iter()
        .map(|read| sql_statements::read_history(engine, read))
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = attempt
        .query_batch_exact(
            statements,
            protection,
            crate::constants::SYSTEM_STREAM_PAGE_READ_BYTES,
        )
        .await?;
    let mut result = Vec::with_capacity(reads.len());
    let mut histories = std::collections::HashSet::new();
    for ((mut page, read), retired_through) in pages.into_iter().zip(reads).zip(retired) {
        let more = page.more || page.rows.len() > read.limit as usize;
        page.rows.truncate(read.limit as usize);
        let records = page
            .rows
            .into_iter()
            .map(|row| row::decode_entry_row(row).map(|record| (record, None)))
            .collect::<StorageResult<Vec<_>>>()?;
        histories.extend(records.iter().map(|(record, _)| record.history_id));
        result.push(SystemStreamHistoryReadPage {
            records,
            more,
            retired_through,
        });
    }
    let mut histories = histories.into_iter().collect::<Vec<_>>();
    histories.sort_by(|left, right| left.as_ref().cmp(right.as_ref()));
    let states =
        super::table_catalog::load_history_table_states(attempt, engine, protection, &histories)
            .await?;
    let states = histories
        .into_iter()
        .zip(states)
        .collect::<std::collections::HashMap<_, _>>();
    for (record, state) in result.iter_mut().flat_map(|page| &mut page.records) {
        *state = states
            .get(&record.history_id)
            .ok_or_else(|| StorageError::internal("SQL incarnation observation missing"))?
            .clone();
    }
    Ok(result)
}

pub(crate) async fn read_stream_position<A: SqlAttempt>(
    catalog: &mut SqlCatalogAttempt<'_, A, impl SqlLayout>,
    stream: &StreamName,
    _mode: StreamPartitioningMode,
    target: Option<StreamItemId>,
    through: Option<StreamItemId>,
) -> StorageResult<Option<StreamItemId>> {
    let page = catalog
        .attempt
        .query(
            sql_statements::read_position(catalog.engine, stream, target, through),
            catalog.protection,
            STREAM_READ_BYTES,
        )
        .await?;
    page.optional_row("SQL stream position is not unique")?
        .map(|row| {
            let [crate::SqlValue::Blob(id)] = row
                .into_columns(|| StorageError::internal("SQL stream position has invalid width"))?
            else {
                return Err(StorageError::internal(
                    "SQL stream position has invalid type",
                ));
            };
            StreamItemId::try_from(id.as_slice())
                .map_err(|_| StorageError::internal("SQL stream position has invalid ID"))
        })
        .transpose()
}

pub(crate) async fn read_stream_page<A: SqlAttempt>(
    catalog: &mut SqlCatalogAttempt<'_, A, impl SqlLayout>,
    stream: &StreamName,
    request: &StreamReadRequest,
    through: Option<StreamItemId>,
) -> StorageResult<StreamRowPage> {
    let page = catalog
        .attempt
        .query(
            sql_statements::read_rows(catalog.engine, stream, request, through),
            catalog.protection,
            STREAM_READ_BYTES,
        )
        .await?;
    StreamRowPage::decode(page.rows, page.more, |row| {
        row::decode_stream_row(stream, row)
    })
}

pub(crate) async fn read_user_item_through<A: SqlAttempt>(
    catalog: &mut SqlCatalogAttempt<'_, A, impl SqlLayout>,
    stream: &StreamName,
    id: StreamItemId,
    through: StreamItemId,
) -> StorageResult<Option<StreamItem>> {
    let page = catalog
        .attempt
        .query(
            sql_statements::read_item_through(catalog.engine, stream, id, through),
            catalog.protection,
            STREAM_READ_BYTES,
        )
        .await?;
    let Some(row) = page.optional_row("SQL stream item read is not unique")? else {
        return Ok(None);
    };
    let row = row::decode_stream_row(stream, row)?;
    row.require_address(stream, id)?;
    Ok(Some(row))
}
