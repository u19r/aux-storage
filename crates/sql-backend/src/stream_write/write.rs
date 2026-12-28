//! Native-attempt staging for shared stream decisions on all three SQL engines.

use storage_types::{StorageError, StorageResult, StreamItemId};
use stream_provider::{StreamItem, StreamRowValue};

use super::{counter, sql_statements};
use crate::{
    ColumnIndex, ReadProtection, SqlAttempt, SqlEngine, SqlLayout, SqlValue,
    constants::STREAM_READ_BYTES,
};

pub(crate) async fn initialize_stream_rows<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    for statement in sql_statements::schema(engine) {
        attempt.execute(statement).await?;
    }
    Ok(())
}

pub(crate) async fn append_stream_row<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    row: StreamRowValue,
) -> StorageResult<stream_provider::StreamAppendAllocation> {
    if engine.engine() == SqlEngine::Postgres {
        let page = attempt
            .query(
                sql_statements::postgres_append_user_item(engine, &row)?,
                ReadProtection::Snapshot,
                STREAM_READ_BYTES,
            )
            .await?;
        if page.more || page.rows.len() != 1 {
            return Err(StorageError::internal(
                "Postgres stream append returned no ID",
            ));
        }
        return match page.rows[0].value(ColumnIndex::new(0))? {
            SqlValue::Blob(id) => StreamItemId::try_from(id.as_slice())
                .map(stream_provider::StreamAppendAllocation::AttemptAllocated)
                .map_err(|_| StorageError::internal("Postgres stream append returned invalid ID")),
            _ => Err(StorageError::internal(
                "Postgres stream append returned invalid ID",
            )),
        };
    }
    append_sequenced_user_item(attempt, engine, row)
        .await
        .map(stream_provider::StreamAppendAllocation::AttemptAllocated)
}

async fn append_sequenced_user_item<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    row: StreamRowValue,
) -> StorageResult<StreamItemId> {
    let stream = row
        .stream_name()
        .ok_or_else(|| StorageError::internal("sequenced user stream row has no stream name"))?;
    let id = counter::allocate_stream_item_id(attempt, engine, stream).await?;
    store_user_row(attempt, engine, id, row).await?;
    Ok(id)
}

pub(crate) async fn store_user_item<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    row: StreamItem,
) -> StorageResult<()> {
    store_user_row(attempt, engine, row.id, row.into()).await
}

async fn store_user_row<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    id: StreamItemId,
    row: StreamRowValue,
) -> StorageResult<()> {
    let changed = attempt
        .execute(sql_statements::item(engine, id, row)?)
        .await?;
    if changed != 1 {
        return Err(StorageError::internal("SQL stream append affected no row"));
    }
    Ok(())
}

pub(crate) async fn cleanup_user_streams<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    request: &stream_provider::UserStreamCleanupRequest,
) -> StorageResult<stream_provider::UserStreamCleanupPage> {
    let deleted = attempt
        .execute(sql_statements::delete_expired_user_rows(
            engine,
            request.now,
        ))
        .await?;
    if deleted == u64::from(stream_provider::USER_STREAM_CLEANUP_LIMIT) {
        Ok(stream_provider::UserStreamCleanupPage::Continue(None))
    } else {
        Ok(stream_provider::UserStreamCleanupPage::Complete)
    }
}
