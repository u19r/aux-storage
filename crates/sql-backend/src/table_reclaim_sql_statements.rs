//! Table-ID cleanup inventory and final descriptor deletion.

use storage_provider::TableReclaimTarget;
use storage_types::{StorageResult, TableHistoryId, storage_serde};

use crate::{SqlLayout, SqlStatement, SqlValue, sql_template::sql_template};

pub(crate) fn schema(engine: impl SqlLayout) -> SqlStatement {
    SqlStatement::new(
        format!(
            "CREATE TABLE IF NOT EXISTS {} (history_id {} PRIMARY KEY, payload {} NOT NULL){}",
            engine.relation_name("sys_table_reclaim"),
            engine.engine().text_type(),
            engine.engine().blob_type(),
            engine.engine().table_suffix()
        ),
        vec![],
    )
}

pub(crate) fn load_target(engine: impl SqlLayout, after: Option<TableHistoryId>) -> SqlStatement {
    let sql = if after.is_some() {
        sql_template!(engine,
            "SELECT history_id, payload FROM " ["sys_table_reclaim"],
            " WHERE history_id > " {1}, " ORDER BY history_id LIMIT 1",
        )
    } else {
        sql_template!(
            engine,
            "SELECT history_id, payload FROM "["sys_table_reclaim"],
            " ORDER BY history_id LIMIT 1",
        )
    };
    SqlStatement::new(
        sql,
        after
            .map(|history| SqlValue::Text(uuid::Uuid::from_bytes(*history.as_ref()).to_string()))
            .into_iter()
            .collect(),
    )
}

pub(crate) fn store_target(
    engine: impl SqlLayout,
    target: &TableReclaimTarget,
) -> StorageResult<SqlStatement> {
    Ok(SqlStatement::new(
        sql_template!(engine,
            "UPDATE " ["sys_table_reclaim"], " SET payload = " {1},
            " WHERE history_id = " {2},
        ),
        vec![
            SqlValue::Blob(storage_serde::to_bytes(target)?),
            SqlValue::Text(uuid::Uuid::from_bytes(*target.history_id.as_ref()).to_string()),
        ],
    ))
}

pub(crate) fn finish_target(engine: impl SqlLayout, history: TableHistoryId) -> [SqlStatement; 2] {
    let id = uuid::Uuid::from_bytes(*history.as_ref()).to_string();
    [
        SqlStatement::new(
            sql_template!(engine,
                "DELETE FROM " ["tables"], " WHERE id = " {1},
                " AND table_status = 'DELETING'",
            ),
            vec![SqlValue::Text(id.clone())],
        ),
        SqlStatement::new(
            sql_template!(engine,
                "DELETE FROM " ["sys_table_reclaim"], " WHERE history_id = " {1},
            ),
            vec![SqlValue::Text(id)],
        ),
    ]
}

pub(crate) fn load_external_cleanup_requirement(
    engine: impl SqlLayout,
    history: TableHistoryId,
) -> SqlStatement {
    SqlStatement::new(
        sql_template!(engine,
            "SELECT external_cleanup_required FROM " ["tables"], " WHERE id = " {1},
            " AND table_status <> 'DELETING'",
        ),
        vec![SqlValue::Text(
            uuid::Uuid::from_bytes(*history.as_ref()).to_string(),
        )],
    )
}
