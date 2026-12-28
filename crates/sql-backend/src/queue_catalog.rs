//! One SQL queue catalog layout for SQLite, Turso, and Postgres.

use queue_provider::{QueueCatalogPage, QueueCatalogRecord, QueueCatalogRequest, QueueIncarnation};
use storage_types::{StorageError, StorageResult, storage_serde};

use crate::{
    ReadProtection, SqlAttempt, SqlLayout, SqlQueryPage, SqlRow, SqlStatement, SqlValue,
    constants::QUEUE_CATALOG_READ_BYTES as CATALOG_BYTES,
};

pub(crate) async fn initialize_queue_catalog<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {relation_sys_queue_catalog} (queue_name {} PRIMARY KEY, \
         incarnation {} NOT NULL UNIQUE, row_blob {} NOT NULL){}",
        engine.engine().text_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix(),
        relation_sys_queue_catalog = engine.relation_name("sys_queue_catalog"),
    );
    attempt.execute(SqlStatement::new(sql, vec![])).await?;
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {} (queue_name {} PRIMARY KEY, row_blob {} NOT NULL){}",
        engine.relation_name("sys_queue_name_cooldowns"),
        engine.engine().text_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix()
    );
    attempt.execute(SqlStatement::new(sql, vec![])).await?;
    crate::queue_retention::initialize(attempt, engine).await?;
    Ok(())
}

pub(crate) async fn read_queue_by_name<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    name: &str,
) -> StorageResult<Option<QueueCatalogRecord>> {
    let page = native
        .query(
            queue_by_name_statement(engine, name),
            protection,
            CATALOG_BYTES,
        )
        .await?;
    decode_named_page(page, name)
}

/// The catalog row of one queue name; a claim wave also reads it (the
/// dead-letter target).
pub(crate) fn queue_by_name_statement(engine: impl SqlLayout, name: &str) -> SqlStatement {
    let sql = crate::sql_template::sql_template!(engine,
        "SELECT queue_name, incarnation, row_blob FROM " ["sys_queue_catalog"], " WHERE queue_name = " {1},
    );
    SqlStatement::new(sql, vec![SqlValue::Text(name.to_owned())])
}

pub(crate) fn decode_named_page(
    page: SqlQueryPage,
    name: &str,
) -> StorageResult<Option<QueueCatalogRecord>> {
    let record = page
        .optional_row("SQL queue catalog read is not unique")?
        .map(decode_row)
        .transpose()?;
    if record
        .as_ref()
        .is_some_and(|record| record.queue.queue_name != name)
    {
        return Err(StorageError::internal("SQL queue catalog name differs"));
    }
    Ok(record)
}

/// The catalog rows of `names` in input order, in one batch.
pub(crate) async fn read_queues_by_name<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    names: Vec<String>,
) -> StorageResult<storage_types::Exact<Option<QueueCatalogRecord>>> {
    let statements = names
        .iter()
        .map(|name| queue_by_name_statement(engine, name))
        .collect();
    let pages = native
        .query_batch_exact(statements, protection, CATALOG_BYTES)
        .await?;
    pages.try_zip_map(names, |name, page| decode_named_page(page, &name))
}

pub(crate) async fn read_queue_page<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    request: &QueueCatalogRequest,
) -> StorageResult<QueueCatalogPage> {
    // The binary primary-key collation bounds the name prefix on each engine.
    let prefix = request.prefix.as_ref().filter(|prefix| !prefix.is_empty());
    let select = crate::sql_template::sql_template!(
        engine,
        "SELECT queue_name, incarnation, row_blob FROM "["sys_queue_catalog"],
    );
    let statement = crate::named_blob_catalog::ordered_page_statement(
        engine.engine(),
        &select,
        "queue_name ASC",
        i64::from(request.limit.get()) + 1,
        [
            prefix.map(|prefix| ("queue_name >=", SqlValue::Text(prefix.clone()))),
            prefix
                .and_then(|prefix| prefix_end(prefix))
                .map(|end| ("queue_name <", SqlValue::Text(end))),
            request
                .exclusive_start
                .as_ref()
                .map(|start| ("queue_name >", SqlValue::Text(start.clone()))),
        ],
    );
    let page = native
        .query(statement, ReadProtection::Snapshot, CATALOG_BYTES)
        .await?;
    let rows = page
        .rows
        .into_iter()
        .map(decode_row)
        .collect::<StorageResult<Vec<_>>>()?;
    Ok(QueueCatalogPage {
        rows,
        more: page.more,
    })
}

pub(crate) async fn write_queue_record<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    record: QueueCatalogRecord,
    expected: Option<QueueIncarnation>,
) -> StorageResult<()> {
    let blob = storage_serde::to_bytes(&record)?;
    let (sql, binds) = if let Some(expected) = expected {
        (
            crate::sql_template::sql_template!(engine,
                "UPDATE " ["sys_queue_catalog"], " SET row_blob = " {1},
                ", incarnation = " {2}, " WHERE queue_name = " {3},
                " AND incarnation = " {4},
            ),
            vec![
                SqlValue::Blob(blob),
                SqlValue::Blob(record.incarnation.as_bytes().to_vec()),
                SqlValue::Text(record.queue.queue_name),
                SqlValue::Blob(expected.as_bytes().to_vec()),
            ],
        )
    } else {
        (
            crate::sql_template::sql_template!(engine,
                "INSERT INTO " ["sys_queue_catalog"],
                " (queue_name, incarnation, row_blob) VALUES (" {1}, ", " {2}, ", " {3},
                ") ON CONFLICT DO NOTHING",
            ),
            vec![
                SqlValue::Text(record.queue.queue_name),
                SqlValue::Blob(record.incarnation.as_bytes().to_vec()),
                SqlValue::Blob(blob),
            ],
        )
    };
    let changed = native.execute(SqlStatement::new(sql, binds)).await?;
    expect_one(changed, "SQL queue catalog changed during write")
}

pub(crate) async fn delete_queue_record<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    record: QueueCatalogRecord,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine,
        "DELETE FROM " ["sys_queue_catalog"], " WHERE queue_name = " {1},
        " AND incarnation = " {2},
    );
    let changed = native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Text(record.queue.queue_name),
                SqlValue::Blob(record.incarnation.as_bytes().to_vec()),
            ],
        ))
        .await?;
    expect_one(changed, "SQL queue catalog changed during delete")
}

fn decode_row(row: SqlRow) -> StorageResult<QueueCatalogRecord> {
    let (name, incarnation, bytes) = crate::named_blob_catalog::decode_row(
        row,
        "SQL queue catalog row has invalid width",
        "SQL queue catalog row has invalid types",
    )?;
    let record: QueueCatalogRecord = storage_serde::from_bytes(&bytes)?;
    if record.queue.queue_name != name
        || record.incarnation != QueueIncarnation::try_from(incarnation.as_slice())?
    {
        return Err(StorageError::internal("SQL queue catalog identity differs"));
    }
    Ok(record)
}

/// The least string after every string that starts with `prefix`, in code
/// point order (which is byte order for UTF-8); `None` when no such string
/// exists.
fn prefix_end(prefix: &str) -> Option<String> {
    let mut chars = prefix.chars().collect::<Vec<_>>();
    while let Some(last) = chars.pop() {
        let next = match u32::from(last) {
            0xD7FF => Some('\u{E000}'),
            code => char::from_u32(code + 1),
        };
        if let Some(next) = next {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

pub(crate) use crate::named_blob_catalog::expect_one;

pub(crate) async fn read_queue_name_cooldown<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    name: &str,
) -> StorageResult<Option<queue_provider::QueueNameCooldown>> {
    let sql = crate::sql_template::sql_template!(engine,
        "SELECT row_blob FROM " ["sys_queue_name_cooldowns"], " WHERE queue_name = " {1},
    );
    let page = native
        .query(
            SqlStatement::new(sql, vec![SqlValue::Text(name.to_owned())]),
            ReadProtection::Conflict,
            CATALOG_BYTES,
        )
        .await?;
    page.rows
        .into_iter()
        .next()
        .map(decode_cooldown_row)
        .transpose()
}

pub(crate) async fn read_queue_name_cooldown_page<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    limit: std::num::NonZeroU32,
) -> StorageResult<Vec<queue_provider::QueueNameCooldown>> {
    let sql = crate::sql_template::sql_template!(engine,
        "SELECT row_blob FROM " ["sys_queue_name_cooldowns"], " ORDER BY queue_name LIMIT " {1},
    );
    let page = native
        .query(
            SqlStatement::new(sql, vec![SqlValue::Integer(i64::from(limit.get()))]),
            ReadProtection::Conflict,
            CATALOG_BYTES,
        )
        .await?;
    page.rows.into_iter().map(decode_cooldown_row).collect()
}

pub(crate) async fn write_queue_name_cooldown<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    cooldown: queue_provider::QueueNameCooldown,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine,
        "INSERT INTO " ["sys_queue_name_cooldowns"], " (queue_name, row_blob) VALUES (" {1}, ", " {2}, ") ON CONFLICT (queue_name) DO UPDATE SET row_blob = excluded.row_blob",
    );
    native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Text(cooldown.queue_name.clone()),
                SqlValue::Blob(storage_serde::to_bytes(&cooldown)?),
            ],
        ))
        .await?;
    Ok(())
}

pub(crate) async fn delete_queue_name_cooldowns<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    cooldowns: Vec<queue_provider::QueueNameCooldown>,
) -> StorageResult<()> {
    let sql = crate::sql_template::sql_template!(engine,
        "DELETE FROM " ["sys_queue_name_cooldowns"], " WHERE queue_name = " {1},
    );
    let statements = cooldowns
        .into_iter()
        .map(|cooldown| SqlStatement::new(sql.clone(), vec![SqlValue::Text(cooldown.queue_name)]))
        .collect();
    native.execute_batch_exact(statements).await?;
    Ok(())
}

fn decode_cooldown_row(row: SqlRow) -> StorageResult<queue_provider::QueueNameCooldown> {
    let mut values = row.into_values().into_iter();
    let Some(SqlValue::Blob(bytes)) = values.next() else {
        return Err(StorageError::internal(
            "SQL queue name cooldown is not a blob",
        ));
    };
    storage_serde::from_bytes(&bytes)
}
