//! Stream-enabled catalog listing is one bounded ordered index walk.

use std::future::Future;

use storage_types::{
    ListStreamsRequest, ListStreamsResponse, StorageError, StorageResult, TableName,
    TableStreamIdentity,
};

use crate::CatalogNamePage;

/// The physical index contains only tables whose open stream a customer can
/// read (`TableBinding::lists_stream`), and internal tables.
pub struct CatalogStreamPage {
    pub entries: Vec<(TableName, TableStreamIdentity)>,
    pub more: bool,
}

/// One byte-bounded physical page, including private system tables.
pub trait ListingAttempt: Send {
    fn read_stream_entry(
        &mut self,
        name: &TableName,
    ) -> impl Future<Output = StorageResult<Option<TableStreamIdentity>>> + Send;

    fn list_stream_page(
        &mut self,
        after: Option<&TableName>,
        limit: u32,
    ) -> impl Future<Output = StorageResult<CatalogStreamPage>> + Send;

    fn list_name_page(
        &mut self,
        after: Option<&TableName>,
        limit: u32,
    ) -> impl Future<Output = StorageResult<CatalogNamePage>> + Send;
}

pub async fn list_streams_in_attempt<
    A: ListingAttempt + infrastructure_provider::physical_attempt::PhysicalRecordAttempt,
>(
    attempt: &mut A,
    request: &ListStreamsRequest,
    now: storage_types::TimestampMillis,
) -> StorageResult<ListStreamsResponse> {
    let limit = request.limit.unwrap_or(100);
    if !(1..=100).contains(&limit) {
        return Err(StorageError::validation("Limit must be between 1 and 100"));
    }
    let after = if let Some(arn) = request.exclusive_start_stream_arn.as_deref() {
        let name = storage_types::stream_arn_table_name(arn).map_err(|_| invalid_cursor(arn))?;
        // An internal table's stream is unknown to a customer. AWS also
        // refuses another table's cursor, whichever name sorts first.
        if !crate::dynamo_list_tables::is_public_table_name(&name)
            || request
                .table_name
                .as_ref()
                .is_some_and(|only| only != &name)
        {
            return Err(invalid_cursor(arn));
        }
        if !crate::public_stream_history::cursor_exists(attempt, arn).await? {
            let identity = attempt
                .read_stream_entry(&name)
                .await?
                .ok_or_else(|| invalid_cursor(arn))?;
            if storage_types::stream_identity(&name, identity).0 != arn {
                return Err(invalid_cursor(arn));
            }
        }
        Some(name)
    } else {
        None
    };
    let mut page = crate::public_stream_history::closed_page(
        attempt,
        request.exclusive_start_stream_arn.as_deref(),
        request.table_name.as_ref(),
        limit as usize + 1,
        now,
    )
    .await?;
    let descriptor_boundary = page.last_evaluated_stream_arn.take();
    let descriptor_end = descriptor_boundary
        .as_ref()
        .map(|arn| storage_types::stream_arn_table_name(arn).map(|name| (name, arn.clone())))
        .transpose()?;
    let current = if let Some(name) = &request.table_name {
        attempt
            .read_stream_entry(name)
            .await?
            .map(|identity| (name.clone(), identity))
            .into_iter()
            .collect()
    } else {
        let mut entries = attempt
            .list_stream_page(
                after.as_ref(),
                limit + 1 + crate::constants::INTERNAL_TABLE_NAMES.len() as u32,
            )
            .await?
            .entries;
        if let Some(name) = &after
            && let Some(identity) = attempt.read_stream_entry(name).await?
        {
            entries.push((name.clone(), identity));
        }
        entries
    };
    for (name, identity) in current {
        if !crate::dynamo_list_tables::is_public_table_name(&name) {
            continue;
        }
        let (stream_arn, stream_label) = storage_types::stream_identity(&name, identity);
        if let Some((after_name, previous)) = after
            .as_ref()
            .zip(request.exclusive_start_stream_arn.as_deref())
            && (name.as_ref(), stream_arn.as_str()) <= (after_name.as_ref(), previous)
        {
            continue;
        }
        if let Some((end_name, end_arn)) = &descriptor_end
            && (name.as_ref(), stream_arn.as_str()) > (end_name.as_ref(), end_arn.as_str())
        {
            continue;
        }
        page.streams.push(storage_types::StreamDescriptor {
            stream_arn,
            stream_label,
            table_name: name,
        });
    }
    page.streams.sort_by(|a, b| {
        (a.table_name.as_ref(), &a.stream_arn).cmp(&(b.table_name.as_ref(), &b.stream_arn))
    });
    let more = page.streams.len() > limit as usize;
    page.streams.truncate(limit as usize);
    page.last_evaluated_stream_arn = if more {
        page.streams.last().map(|stream| stream.stream_arn.clone())
    } else {
        descriptor_boundary
    };
    Ok(page)
}

fn invalid_cursor(arn: &str) -> StorageError {
    StorageError::raw_validation(format!(
        "One or more parameter values were invalid: ExclusiveStartStreamArn provided is invalid: \
         {arn}"
    ))
}
