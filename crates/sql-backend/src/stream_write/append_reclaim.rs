//! Bounded physical deletion of one incarnation's explicit append data.

use storage_provider::TableReclaimStep;
use storage_types::{StorageError, StorageResult, TableHistoryId};

use crate::{SqlAttempt, SqlLayout};

pub(crate) async fn delete_table_appends<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    history: TableHistoryId,
) -> StorageResult<TableReclaimStep> {
    let [items, cursors, sequence] = attempt
        .execute_batch_exact(super::sql_statements::delete_table_appends(engine, history))
        .await?
        .into_array::<3>()?;
    if items > 64 || cursors > 64 || sequence > 1 {
        return Err(StorageError::internal(
            "SQL append reclaim count is out of range",
        ));
    }
    Ok(if items == 64 || cursors == 64 {
        TableReclaimStep::Advanced
    } else {
        TableReclaimStep::Complete
    })
}
