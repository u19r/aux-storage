//! Legacy native index retirement and current TTL metadata writes.

use storage_types::{AttributeName, BoundGsi, BoundTableInfo, StorageError, StorageResult};

use crate::{SqlEngine, SqlLayout, SqlStatement, SqlValue, item_read::encode_key_value};

pub(crate) fn index_state_statement(
    engine: impl SqlLayout,
    history: storage_types::TableHistoryId,
    index: &BoundGsi,
) -> SqlStatement {
    let name = engine.gsi_index_name(history, index);
    let sql = if engine.engine() == SqlEngine::Postgres {
        // The DDL session holds the session advisory lock of the index name
        // while it builds or drops the index. An INVALID index whose lock is
        // held elsewhere is a build in progress (2), not a failed build (0).
        crate::sql_template::sql_template!(engine,
            "SELECT CASE WHEN indisvalid THEN 1 WHEN pg_try_advisory_xact_lock(hashtextextended(" {1},
            ", 0)) THEN 0 ELSE 2 END FROM pg_index WHERE indexrelid = to_regclass(" {1}, ")",
        )
    } else {
        crate::sql_template::sql_template!(engine,
            "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = " {1},
        )
    };
    SqlStatement::new(sql, vec![SqlValue::Text(name)])
}

/// Metadata-only update of a current source row protected by the TTL fill
/// attempt.
pub(in crate::gsi) fn ttl_metadata_statement(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    row: storage_provider::maintenance::PrimaryTtlMetadata,
) -> StorageResult<SqlStatement> {
    let ttl_key = crate::item_schema::ttl_key_identifier();
    let (epoch, token) = match row.ttl {
        Some(key) => (
            SqlValue::Integer(key.ttl_seconds()),
            SqlValue::Blob(key.encode_ordered_bytes()?),
        ),
        None => (SqlValue::Null, SqlValue::Null),
    };
    let mut binds = vec![epoch, token];
    let mut predicates = Vec::new();
    for element in storage_types::KeySchemaElement::ordered(&table.key_schema) {
        let value = row
            .key
            .get(&element.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        binds.push(encode_key_value(engine, value)?);
        let placeholder = if engine.engine() == SqlEngine::Postgres
            && matches!(value, storage_types::AttributeValue::N(_))
        {
            engine.engine().numeric_placeholder(binds.len())
        } else {
            engine.engine().placeholder(binds.len())
        };
        predicates.push(format!(
            "\"{}\" = {placeholder}",
            AttributeName::new(&element.attribute_name).sanitized()
        ));
    }
    Ok(SqlStatement::new(
        format!(
            "UPDATE \"{}\" SET __aux_ttl_epoch = {}, {ttl_key} = {} WHERE {}",
            engine.item_table_name(table.history_id),
            engine.engine().placeholder(1),
            engine.engine().placeholder(2),
            predicates.join(" AND ")
        ),
        binds,
    ))
}
