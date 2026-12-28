//! One topic row layout and statement set for SQLite, Turso, and Postgres.

use std::num::NonZeroU32;

use pubsub_provider::{TopicArn, TopicIncarnation, TopicPage, TopicRecord};
use storage_types::{ReadProtection, StorageError, StorageResult, storage_serde};

use crate::{
    SqlAttempt, SqlLayout, SqlRow, SqlStatement, SqlValue, constants::PUBSUB_CATALOG_READ_BYTES,
};

pub(crate) async fn initialize_pubsub_topics<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {relation_sys_pubsub_topics} (topic_arn {} PRIMARY KEY, \
         incarnation {} NOT NULL, row_blob {} NOT NULL){}",
        engine.engine().text_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().table_suffix(),
        relation_sys_pubsub_topics = engine.relation_name("sys_pubsub_topics"),
    );
    native.execute(SqlStatement::new(sql, vec![])).await?;
    Ok(())
}

pub(crate) async fn read_topics<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    protection: ReadProtection,
    arns: Vec<TopicArn>,
) -> StorageResult<storage_types::Exact<Option<TopicRecord>>> {
    let statements = arns
        .iter()
        .map(|arn| {
            let statement = SqlStatement::new(
                crate::sql_template::sql_template!(engine,
                    "SELECT topic_arn, incarnation, row_blob FROM " ["sys_pubsub_topics"],
                    " WHERE topic_arn = " {1},
                ),
                vec![SqlValue::Text(arn.to_string())],
            );
            (statement, protection)
        })
        .collect();
    let pages = native
        .query_batch_protected_exact(statements, PUBSUB_CATALOG_READ_BYTES)
        .await?;
    pages.try_zip_map(arns, |arn, page| {
        let record = page
            .optional_row("SQL topic lookup returned multiple rows")?
            .map(decode_row)
            .transpose()?;
        if record
            .as_ref()
            .is_some_and(|record| record.topic.topic_arn != arn)
        {
            return Err(StorageError::internal("SQL topic batch identity differs"));
        }
        Ok(record)
    })
}

pub(crate) async fn write_topic<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    record: TopicRecord,
    expected: Option<TopicIncarnation>,
) -> StorageResult<()> {
    let arn = SqlValue::Text(record.topic.topic_arn.to_string());
    let incarnation = SqlValue::Blob(record.incarnation.as_bytes().to_vec());
    let blob = SqlValue::Blob(storage_serde::to_bytes(&record)?);
    let (sql, binds) = if let Some(expected) = expected {
        (
            crate::sql_template::sql_template!(engine,
                "UPDATE " ["sys_pubsub_topics"], " SET row_blob = " {1},
                " WHERE topic_arn = " {2}, " AND incarnation = " {3},
            ),
            vec![blob, arn, SqlValue::Blob(expected.as_bytes().to_vec())],
        )
    } else {
        (
            crate::sql_template::sql_template!(engine,
                "INSERT INTO " ["sys_pubsub_topics"],
                " (row_blob, topic_arn, incarnation) VALUES (" {1}, ", " {2}, ", " {3},
                ") ON CONFLICT DO NOTHING",
            ),
            vec![blob, arn, incarnation],
        )
    };
    crate::named_blob_catalog::expect_one(
        native.execute(SqlStatement::new(sql, binds)).await?,
        "pubsub_topic",
    )
}

pub(crate) async fn delete_topic<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    record: TopicRecord,
) -> StorageResult<()> {
    crate::pubsub_publication::store_deleted_audience(native, engine, record.incarnation).await?;
    let members = crate::sql_template::sql_template!(engine,
        "DELETE FROM " ["sys_pubsub_subscriptions"], " WHERE topic_incarnation = " {1},
    );
    native
        .execute(SqlStatement::new(
            members,
            vec![SqlValue::Blob(record.incarnation.as_bytes().to_vec())],
        ))
        .await?;
    let sql = crate::sql_template::sql_template!(engine,
        "DELETE FROM " ["sys_pubsub_topics"], " WHERE topic_arn = " {1},
        " AND incarnation = " {2},
    );
    let changed = native
        .execute(SqlStatement::new(
            sql,
            vec![
                SqlValue::Text(record.topic.topic_arn.to_string()),
                SqlValue::Blob(record.incarnation.as_bytes().to_vec()),
            ],
        ))
        .await?;
    crate::named_blob_catalog::expect_one(changed, "pubsub_topic")
}

pub(crate) async fn read_topic_page<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    after: Option<&TopicArn>,
    limit: NonZeroU32,
) -> StorageResult<TopicPage> {
    let select = crate::sql_template::sql_template!(
        engine,
        "SELECT topic_arn, incarnation, row_blob FROM "["sys_pubsub_topics"],
    );
    let statement = crate::named_blob_catalog::ordered_page_statement(
        engine.engine(),
        &select,
        "topic_arn",
        i64::from(limit.get()) + 1,
        [after.map(|after| ("topic_arn >", SqlValue::Text(after.to_string())))],
    );
    let page = native
        .query(
            statement,
            ReadProtection::Snapshot,
            PUBSUB_CATALOG_READ_BYTES,
        )
        .await?;
    Ok(TopicPage {
        rows: page
            .rows
            .into_iter()
            .map(decode_row)
            .collect::<StorageResult<Vec<_>>>()?,
        more: page.more,
    })
}

fn decode_row(row: SqlRow) -> StorageResult<TopicRecord> {
    let (arn, incarnation, blob) = crate::named_blob_catalog::decode_row(
        row,
        "SQL topic row has invalid width",
        "SQL topic row has invalid types",
    )?;
    let incarnation = TopicIncarnation::try_from(incarnation.as_slice())?;
    let record: TopicRecord = storage_serde::from_bytes(&blob)?;
    if record.topic.topic_arn.as_str() != arn || record.incarnation != incarnation {
        return Err(StorageError::internal("SQL topic row identity differs"));
    }
    Ok(record)
}
