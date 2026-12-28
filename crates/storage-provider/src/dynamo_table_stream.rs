//! Table stream policy and exact resolution are shared across physical
//! families.

use std::num::NonZeroU32;

use storage_types::{
    BoundTableInfo, GetStreamRecordsRequest, GetStreamRecordsResponse, StorageError, StorageResult,
    TableName, TableStreamCheckpoint, TableStreamFrontier, TimestampMillis,
};

use crate::{
    CachePublication, TableMetadataCache, dynamodb_streams::record::DynamoStreamRecord,
    maintenance::StreamRetentionPort, table_history_read::TableHistoryReadState,
};

pub(crate) struct DynamoTableStreamPage {
    pub records: Vec<DynamoStreamRecord>,
    pub checkpoint: String,
    /// Read only for a `Snapshot` page: it costs two range reads per lane, and
    /// a DynamoDB Streams response has no field for it.
    pub frontier: Option<TableStreamFrontier>,
    pub sealed_end: bool,
}

#[derive(Clone, Copy)]
pub(crate) enum TableStreamImageSelection {
    Snapshot,
    DynamoDbImages,
}

pub(crate) struct TableStreamReadOptions<'a> {
    pub now: TimestampMillis,
    pub selection: TableStreamImageSelection,
    pub shard_id: Option<&'a str>,
    pub public_stream: Option<&'a crate::PublicStreamHistory>,
}

pub async fn table_stream_checkpoint_in_attempt<A: StreamRetentionPort>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    target: &storage_types::TableHistoryTarget,
) -> StorageResult<(TableStreamCheckpoint, Option<CachePublication>)> {
    let (table, publication) = bindings
        .resolve_table(attempt, cache, &target.table_name)
        .await?;
    table.require_data_readable()?;
    if table.history_id != target.history_id {
        return Err(StorageError::table_not_found(&target.table_name));
    }
    Ok((
        table_stream_checkpoint_from_table(attempt, &table).await?,
        publication,
    ))
}

pub async fn table_stream_checkpoint_from_table<A: StreamRetentionPort>(
    attempt: &mut A,
    table: &BoundTableInfo,
) -> StorageResult<TableStreamCheckpoint> {
    require_enabled_table_stream(table)?;
    TableHistoryReadState::load(attempt, table)
        .await?
        .checkpoint(table)
}

pub async fn get_table_stream_records_in_attempt<A: StreamRetentionPort>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    request: &GetStreamRecordsRequest,
    now: TimestampMillis,
) -> StorageResult<(GetStreamRecordsResponse, Option<CachePublication>)> {
    let name = request
        .table_name()
        .ok_or_else(|| StorageError::raw_validation("TableName is required"))?;
    let (table, publication) = bindings.resolve_table(attempt, cache, name).await?;
    table.require_data_readable()?;
    Ok((
        get_table_stream_records_from_table(attempt, &table, request, now).await?,
        publication,
    ))
}

pub async fn get_table_stream_records_from_table<A: StreamRetentionPort>(
    attempt: &mut A,
    table: &BoundTableInfo,
    request: &GetStreamRecordsRequest,
    now: TimestampMillis,
) -> StorageResult<GetStreamRecordsResponse> {
    let page = read_table_stream_page(
        attempt,
        table,
        request,
        TableStreamReadOptions {
            now,
            selection: TableStreamImageSelection::Snapshot,
            shard_id: None,
            public_stream: None,
        },
    )
    .await?;
    Ok(GetStreamRecordsResponse::table(
        table.info.table_name.clone(),
        page.records.into_iter().map(Into::into).collect(),
        Some(page.checkpoint),
        page.frontier
            .ok_or_else(|| StorageError::internal("Table stream page has no frontier"))?,
    ))
}

pub(crate) async fn read_table_stream_page<A: StreamRetentionPort>(
    attempt: &mut A,
    table: &BoundTableInfo,
    request: &GetStreamRecordsRequest,
    options: TableStreamReadOptions<'_>,
) -> StorageResult<DynamoTableStreamPage> {
    require_table_stream_request(table, request)?;
    let limit = NonZeroU32::new(request.limit().unwrap_or(100))
        .filter(|limit| limit.get() <= 1000)
        .ok_or_else(|| StorageError::raw_validation("Limit must be between 1 and 1000"))?;
    let state = match options.public_stream {
        Some(stream) => TableHistoryReadState::load_public(attempt, table, stream).await?,
        None => TableHistoryReadState::load(attempt, table).await?,
    };
    let frontier = match options.selection {
        TableStreamImageSelection::Snapshot => Some(state.frontier(attempt, table).await?),
        TableStreamImageSelection::DynamoDbImages => None,
    };
    let assembly = crate::table_history_page::TableHistoryPage::prepare(
        table,
        &state,
        request.last_evaluated_key(),
        options,
    )?;
    assembly.read(attempt, limit, frontier).await
}

fn require_table_stream_request(
    table: &BoundTableInfo,
    request: &GetStreamRecordsRequest,
) -> StorageResult<()> {
    if request
        .table_history_id()
        .is_some_and(|id| id != table.history_id)
    {
        return Err(StorageError::table_not_found(&table.info.table_name));
    }
    if request.table_name().map(TableName::dynamodb_resource_name)
        != Some(table.info.table_name.dynamodb_resource_name())
    {
        return Err(StorageError::internal("Stream read table binding differs"));
    }
    require_enabled_table_stream(table)
}

pub fn require_enabled_table_stream(table: &BoundTableInfo) -> StorageResult<()> {
    if table.info.has_enabled_stream() {
        return Ok(());
    }
    Err(StorageError::raw_validation(format!(
        "Table '{}' does not have streams enabled",
        table.info.table_name
    )))
}
