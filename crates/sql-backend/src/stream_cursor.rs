//! One cursor row layout shared by SQLite, Turso, and Postgres.

use std::num::NonZeroUsize;

use storage_types::{
    MissExpectation, StorageError, StorageResult, StreamItemId, StreamName, storage_serde,
};
use stream_provider::{CursorName, StreamCursor};

use crate::{
    ReadProtection, SqlAttempt, SqlLayout, SqlStatement, SqlValue, sql_template::sql_template,
};

const CURSOR_BYTES: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1024 * 1024 - 1);

pub(crate) async fn initialize_stream_cursors<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {relation_sys_user_stream_cursors} (stream_name {} NOT NULL, \
         cursor_name {} NOT NULL, position {} NOT NULL, row_blob {} NOT NULL, PRIMARY KEY \
         (stream_name, cursor_name)){}",
        engine.engine().blob_type(),
        engine.engine().text_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix(),
        relation_sys_user_stream_cursors = engine.relation_name("sys_user_stream_cursors"),
    );
    attempt.execute(SqlStatement::new(sql, vec![])).await?;
    Ok(())
}

pub(crate) async fn read_cursor<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    stream_name: &StreamName,
    cursor_name: &CursorName,
) -> StorageResult<Option<StreamCursor>> {
    let sql = sql_template!(engine,
        "SELECT position, row_blob FROM " ["sys_user_stream_cursors"],
        " WHERE stream_name = " {1}, " AND cursor_name = " {2},
    );
    let page = native
        .query(
            SqlStatement::new(
                sql,
                vec![
                    SqlValue::Blob(stream_name.as_ref().to_vec()),
                    SqlValue::Text(cursor_name.as_str().to_owned()),
                ],
            ),
            protection,
            CURSOR_BYTES,
        )
        .await?;
    page.optional_row("SQL stream cursor read is not unique")?
        .map(|row| {
            let [position, bytes] = row.into_columns(|| {
                StorageError::internal("SQL stream cursor row has invalid width")
            })?;
            let (SqlValue::Blob(position), SqlValue::Blob(bytes)) = (position, bytes) else {
                return Err(StorageError::internal(
                    "SQL stream cursor row has invalid types",
                ));
            };
            let position = StreamItemId::try_from(position.as_slice())
                .map_err(|_| StorageError::internal("SQL stream cursor position is invalid"))?;
            let cursor: StreamCursor = storage_serde::from_bytes(&bytes)?;
            if cursor.stream_name != *stream_name
                || cursor.name != *cursor_name
                || cursor.position != position
            {
                return Err(StorageError::internal("SQL stream cursor identity differs"));
            }
            Ok(cursor)
        })
        .transpose()
}

pub(crate) async fn write_cursor<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    cursor: StreamCursor,
    expected_position: Option<StreamItemId>,
) -> StorageResult<()> {
    let mut binds = vec![
        SqlValue::Blob(cursor.stream_name.as_ref().to_vec()),
        SqlValue::Text(cursor.name.as_str().to_owned()),
        SqlValue::Blob(cursor.position.as_bytes().to_vec()),
        SqlValue::Blob(storage_serde::to_bytes(&cursor)?),
    ];
    let sql = if let Some(expected) = expected_position {
        binds.push(SqlValue::Blob(expected.as_bytes().to_vec()));
        sql_template!(engine,
            "UPDATE " ["sys_user_stream_cursors"],
            " SET position = " {3}, ", row_blob = " {4},
            " WHERE stream_name = " {1}, " AND cursor_name = " {2}, " AND position = " {5},
        )
    } else {
        sql_template!(engine,
            "INSERT INTO " ["sys_user_stream_cursors"],
            " (stream_name, cursor_name, position, row_blob) VALUES (" {1}, ", " {2}, ", " {3}, ", " {4},
            ") ON CONFLICT DO NOTHING",
        )
    };
    let changed = native.execute(SqlStatement::new(sql, binds)).await?;
    if changed != 1 {
        return Err(StorageError::write_miss(
            "stream_cursor",
            MissExpectation::Revision,
        ));
    }
    Ok(())
}

pub(crate) async fn delete_cursor<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    stream_name: &StreamName,
    cursor_name: &CursorName,
) -> StorageResult<()> {
    let sql = sql_template!(engine,
        "DELETE FROM " ["sys_user_stream_cursors"],
        " WHERE stream_name = " {1}, " AND cursor_name = " {2},
    );
    let changed = native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Blob(stream_name.as_ref().to_vec()),
                SqlValue::Text(cursor_name.as_str().to_owned()),
            ],
        ))
        .await?;
    if changed != 1 {
        return Err(StorageError::write_miss(
            "stream_cursor",
            MissExpectation::Present,
        ));
    }
    Ok(())
}
