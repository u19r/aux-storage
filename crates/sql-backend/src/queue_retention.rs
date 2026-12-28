//! Indexed queue retention observations and bounded reclamation.

use std::num::NonZeroU32;

use queue_provider::{QueueIncarnation, QueueRetentionChange};
use storage_types::{
    Exact, ReadProtection, StorageError, StorageResult, TimestampMillis, storage_serde,
};

use crate::{
    SqlAttempt, SqlLayout, SqlRow, SqlStatement, SqlValue, constants::QUEUE_CATALOG_READ_BYTES,
};

pub(crate) async fn initialize<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} (incarnation {} NOT NULL, version {} NOT NULL, changed_at \
         {} NOT NULL, expired_through {} NOT NULL, row_blob {} NOT NULL, PRIMARY KEY \
         (incarnation, version)){}",
        engine.relation_name("sys_queue_retention"),
        engine.engine().blob_type(),
        engine.engine().integer_type(),
        engine.engine().integer_type(),
        engine.engine().integer_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix()
    );
    native.execute(SqlStatement::new(sql, vec![])).await?;
    for (name, columns) in [
        ("sys_queue_retention_cutoff", "incarnation, expired_through"),
        (
            "sys_queue_retention_age",
            "changed_at, incarnation, version",
        ),
    ] {
        let sql = format!(
            "CREATE INDEX IF NOT EXISTS {} ON {} ({columns})",
            engine.relation_name(name),
            engine.relation_name("sys_queue_retention")
        );
        native.execute(SqlStatement::new(sql, vec![])).await?;
    }
    Ok(())
}

pub(crate) async fn read_changes<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    versions: Vec<u64>,
) -> StorageResult<Exact<Option<QueueRetentionChange>>> {
    let sql = crate::sql_template::sql_template!(engine, "SELECT row_blob FROM " ["sys_queue_retention"], " WHERE incarnation = " {1}, " AND version > " {2}, " ORDER BY version LIMIT 1");
    let statements = versions
        .into_iter()
        .map(|version| {
            Ok(SqlStatement::new(
                sql.clone(),
                vec![
                    SqlValue::Blob(incarnation.as_bytes().to_vec()),
                    SqlValue::Integer(version_value(version)?),
                ],
            ))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = native
        .query_batch_exact(
            statements,
            ReadProtection::Snapshot,
            QUEUE_CATALOG_READ_BYTES,
        )
        .await?;
    pages.try_map(|page| page.rows.into_iter().next().map(decode_change).transpose())
}

pub(crate) async fn store_change<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    change: QueueRetentionChange,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine, "DELETE FROM " ["sys_queue_retention"], " WHERE incarnation = " {1}, " AND expired_through <= " {2});
    native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Blob(change.incarnation.as_bytes().to_vec()),
                SqlValue::Integer(change.expired_through.timestamp_millis()),
            ],
        ))
        .await?;
    let sql = crate::sql_template::sql_template!(engine, "INSERT INTO " ["sys_queue_retention"], " (incarnation, version, changed_at, expired_through, row_blob) VALUES (" {1}, ", " {2}, ", " {3}, ", " {4}, ", " {5}, ")");
    native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Blob(change.incarnation.as_bytes().to_vec()),
                SqlValue::Integer(version_value(change.version)?),
                SqlValue::Integer(change.changed_at.timestamp_millis()),
                SqlValue::Integer(change.expired_through.timestamp_millis()),
                SqlValue::Blob(storage_serde::to_bytes(&change)?),
            ],
        ))
        .await?;
    Ok(())
}

pub(crate) async fn read_expired<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    before: TimestampMillis,
    limit: NonZeroU32,
) -> StorageResult<Vec<QueueRetentionChange>> {
    let sql = crate::sql_template::sql_template!(engine, "SELECT row_blob FROM " ["sys_queue_retention"], " WHERE changed_at <= " {1}, " ORDER BY changed_at, incarnation, version LIMIT " {2});
    let page = native
        .query(
            SqlStatement::new(
                sql,
                vec![
                    SqlValue::Integer(before.timestamp_millis()),
                    SqlValue::Integer(i64::from(limit.get())),
                ],
            ),
            ReadProtection::Conflict,
            QUEUE_CATALOG_READ_BYTES,
        )
        .await?;
    page.rows.into_iter().map(decode_change).collect()
}

pub(crate) async fn delete_changes<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    changes: Vec<QueueRetentionChange>,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine, "DELETE FROM " ["sys_queue_retention"], " WHERE incarnation = " {1}, " AND version = " {2});
    let statements = changes
        .into_iter()
        .map(|change| {
            Ok(SqlStatement::new(
                sql.clone(),
                vec![
                    SqlValue::Blob(change.incarnation.as_bytes().to_vec()),
                    SqlValue::Integer(version_value(change.version)?),
                ],
            ))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    native.execute_batch_exact(statements).await?;
    Ok(())
}

fn decode_change(row: SqlRow) -> StorageResult<QueueRetentionChange> {
    let Some(SqlValue::Blob(bytes)) = row.into_values().into_iter().next() else {
        return Err(StorageError::internal(
            "SQL queue retention row is not a blob",
        ));
    };
    storage_serde::from_bytes(&bytes)
}

fn version_value(version: u64) -> StorageResult<i64> {
    i64::try_from(version)
        .map_err(|_| StorageError::internal("queue retention version is out of range"))
}
