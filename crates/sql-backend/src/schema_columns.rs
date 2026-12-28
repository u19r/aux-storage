//! Existing columns of repository-owned physical tables during startup.

use storage_types::{ReadProtection, StorageResult};

use crate::{SqlAttempt, SqlEngine, SqlStatement, SqlValue};

pub(crate) async fn load_column_names<A: SqlAttempt>(
    native: &mut A,
    engine: SqlEngine,
    table: &'static str,
) -> StorageResult<Vec<String>> {
    let statement = match engine {
        SqlEngine::Sqlite | SqlEngine::Turso => {
            SqlStatement::new(format!("PRAGMA table_info({table})"), vec![])
        }
        SqlEngine::Postgres => SqlStatement::new(
            "SELECT column_name FROM information_schema.columns WHERE table_schema = \
             current_schema() AND table_name = $1",
            vec![SqlValue::Text(table.to_owned())],
        ),
    };
    let page = native
        .query(
            statement,
            ReadProtection::Snapshot,
            storage_provider::CATALOG_READ_BYTES,
        )
        .await?;
    let column_offset = usize::from(engine != SqlEngine::Postgres);
    Ok(page
        .rows
        .into_iter()
        .filter_map(
            |row| match row.into_values().into_iter().nth(column_offset) {
                Some(SqlValue::Text(name)) => Some(name),
                _ => None,
            },
        )
        .collect())
}
