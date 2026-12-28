//! SQL layout for per-subscription HTTP runtime rate windows.

use pubsub_provider::SubscriptionArn;
use storage_types::StorageResult;

use crate::{SqlLayout, SqlStatement, SqlValue};

pub(crate) fn http_window_schema(engine: impl SqlLayout) -> SqlStatement {
    SqlStatement::new(
        format!(
            "CREATE TABLE IF NOT EXISTS {} (subscription_arn {} PRIMARY KEY, row_blob {} NOT \
             NULL){}",
            engine.relation_name("sys_pubsub_http_delivery_window"),
            engine.engine().text_type(),
            engine.engine().blob_type(),
            engine.engine().table_suffix()
        ),
        vec![],
    )
}

pub(crate) fn load_http_windows_sql(engine: impl SqlLayout) -> String {
    format!(
        "SELECT row_blob FROM {} WHERE subscription_arn = {}",
        engine.relation_name("sys_pubsub_http_delivery_window"),
        engine.engine().placeholder(1)
    )
}

pub(crate) fn delete_http_window(
    engine: impl SqlLayout,
    arn: &SubscriptionArn,
    window: &pubsub_provider::HttpDeliveryWindow,
) -> StorageResult<SqlStatement> {
    Ok(SqlStatement::new(
        format!(
            "DELETE FROM {} WHERE subscription_arn = {} AND row_blob = {}",
            engine.relation_name("sys_pubsub_http_delivery_window"),
            engine.engine().placeholder(1),
            engine.engine().placeholder(2)
        ),
        vec![
            SqlValue::Text(arn.to_string()),
            SqlValue::Blob(storage_types::storage_serde::to_bytes(window)?),
        ],
    ))
}

pub(crate) fn store_http_window(
    engine: impl SqlLayout,
    change: &pubsub_provider::HttpDeliveryWindowChange,
) -> StorageResult<SqlStatement> {
    let table = engine.relation_name("sys_pubsub_http_delivery_window");
    let p = |index| engine.engine().placeholder(index);
    let arn = &change.subscription_arn;
    let (sql, binds) = if let Some(previous) = &change.previous {
        (
            format!(
                "UPDATE {table} SET row_blob = {} WHERE subscription_arn = {} AND row_blob = {}",
                p(1),
                p(2),
                p(3)
            ),
            vec![
                SqlValue::Blob(storage_types::storage_serde::to_bytes(&change.current)?),
                SqlValue::Text(arn.to_string()),
                SqlValue::Blob(storage_types::storage_serde::to_bytes(previous)?),
            ],
        )
    } else {
        (
            format!(
                "INSERT INTO {table} (subscription_arn, row_blob) VALUES ({}) ON CONFLICT DO \
                 NOTHING",
                engine.engine().placeholders(2)
            ),
            vec![
                SqlValue::Text(arn.to_string()),
                SqlValue::Blob(storage_types::storage_serde::to_bytes(&change.current)?),
            ],
        )
    };
    Ok(SqlStatement::new(sql, binds))
}

pub(crate) fn http_window_page(
    engine: impl SqlLayout,
    after: Option<&SubscriptionArn>,
    limit: std::num::NonZeroU32,
) -> SqlStatement {
    let select = format!(
        "SELECT subscription_arn, row_blob FROM {}",
        engine.relation_name("sys_pubsub_http_delivery_window")
    );
    crate::named_blob_catalog::ordered_page_statement(
        engine.engine(),
        &select,
        "subscription_arn",
        i64::from(limit.get()) + 1,
        [after.map(|arn| ("subscription_arn >", SqlValue::Text(arn.to_string())))],
    )
}
