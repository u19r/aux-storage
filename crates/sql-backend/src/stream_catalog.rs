//! One SQL user-stream catalog layout for SQLite, Turso, and Postgres.

use storage_types::{StorageError, StorageResult, storage_serde};
use stream_provider::{Stream, StreamCatalogLookup};

use crate::{
    ReadProtection, SqlAttempt, SqlEngine, SqlLayout, SqlStatement, SqlValue,
    constants::STREAM_CATALOG_READ_BYTES as CATALOG_BYTES,
    stream_write::sql_statements::{delete_sequence, initialize_sequence, user_sequence_name},
};

pub(crate) async fn initialize_stream_catalog<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {relation_sys_user_stream_catalog} (name {} PRIMARY KEY, \
         internal_id {} NOT NULL UNIQUE, row_blob {} NOT NULL){}",
        engine.engine().text_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix(),
        relation_sys_user_stream_catalog = engine.relation_name("sys_user_stream_catalog"),
    );
    attempt.execute(SqlStatement::new(sql, vec![])).await?;
    Ok(())
}

pub(crate) async fn read_stream_record<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    lookup: StreamCatalogLookup<'_>,
) -> StorageResult<Option<Stream>> {
    // A Postgres writer only observes catalog state here. Locking this row
    // serializes every append to the same user stream across all API nodes.
    let protection = if engine.engine() == SqlEngine::Postgres {
        ReadProtection::Snapshot
    } else {
        protection
    };
    let (sql, value) = match lookup {
        StreamCatalogLookup::Name(name) => (
            crate::sql_template::sql_template!(engine,
                "SELECT row_blob FROM " ["sys_user_stream_catalog"], " WHERE name = " {1},
            ),
            SqlValue::Text(name.to_owned()),
        ),
        StreamCatalogLookup::Id(id) => (
            crate::sql_template::sql_template!(engine,
                "SELECT row_blob FROM " ["sys_user_stream_catalog"], " WHERE internal_id = " {1},
            ),
            SqlValue::Blob(id.as_ref().to_vec()),
        ),
    };
    let record =
        read_catalog_query(native, protection, SqlStatement::new(sql, vec![value])).await?;
    if record
        .as_ref()
        .is_some_and(|record| !lookup.matches(record))
    {
        return Err(StorageError::internal(
            "SQL stream catalog identity differs",
        ));
    }
    Ok(record)
}

async fn read_catalog_query<A: SqlAttempt>(
    native: &mut A,
    protection: ReadProtection,
    statement: SqlStatement,
) -> StorageResult<Option<Stream>> {
    let page = native.query(statement, protection, CATALOG_BYTES).await?;
    page.optional_row("SQL stream catalog read is not unique")?
        .map(|row| {
            let [value] = row.into_columns(|| {
                StorageError::internal("SQL stream catalog row has invalid width")
            })?;
            let SqlValue::Blob(bytes) = value else {
                return Err(StorageError::internal(
                    "SQL stream catalog row is not bytes",
                ));
            };
            storage_serde::from_bytes(&bytes)
        })
        .transpose()
}

pub(crate) async fn insert_stream_record<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    stream: &Stream,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine,
        "INSERT INTO " ["sys_user_stream_catalog"],
        " (name, internal_id, row_blob) VALUES (" {1}, ", " {2}, ", " {3},
        ") ON CONFLICT(name) DO NOTHING",
    );
    let changed = native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Text(stream.name.as_str().to_owned()),
                SqlValue::Blob(stream.internal_id.as_ref().to_vec()),
                SqlValue::Blob(storage_serde::to_bytes(stream)?),
            ],
        ))
        .await?;
    if changed != 1 {
        return Err(StorageError::logical_conflict(
            "stream name was concurrently created",
        ));
    }
    if engine.engine() != SqlEngine::Postgres {
        native
            .execute(initialize_sequence(
                engine,
                &user_sequence_name(&stream.internal_id),
            ))
            .await?;
    }
    Ok(())
}

pub(crate) async fn delete_stream_record<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    stream: &Stream,
) -> StorageResult<()> {
    let id = &stream.internal_id;
    let sql = crate::sql_template::sql_template!(engine,
        "DELETE FROM " ["sys_user_stream_catalog"], " WHERE name = " {1}, " AND internal_id = " {2},
    );
    let changed = native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Text(stream.name.as_str().to_owned()),
                SqlValue::Blob(id.as_ref().to_vec()),
            ],
        ))
        .await?;
    if changed != 1 {
        return Err(StorageError::logical_conflict(
            "stream was concurrently deleted",
        ));
    }
    for sql in [
        crate::sql_template::sql_template!(engine,
            "DELETE FROM " ["sys_dynamo_stream_items"], " WHERE stream_name = " {1},
        ),
        crate::sql_template::sql_template!(engine,
            "DELETE FROM " ["sys_user_stream_cursors"], " WHERE stream_name = " {1},
        ),
    ] {
        native
            .execute(SqlStatement::new(
                sql,
                vec![SqlValue::Blob(id.as_ref().to_vec())],
            ))
            .await?;
    }
    if engine.engine() != SqlEngine::Postgres {
        native
            .execute(delete_sequence(engine, &user_sequence_name(id)))
            .await?;
    }
    Ok(())
}
