use storage_types::{ReadProtection, StorageError, StorageResult, TableHistoryId};

use super::{OrderedScope, OrderedWrite, sql_statements::reclaim_page_statement, write_rows};
use crate::{SqlAttempt, SqlLayout, SqlValue};

/// Delete a bounded native key page. An empty following page proves completion.
pub(crate) async fn delete_page<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    history: TableHistoryId,
    incarnation: Option<&[u8]>,
) -> StorageResult<bool> {
    let page = attempt
        .query(
            reclaim_page_statement(engine, history, incarnation),
            ReadProtection::Conflict,
            crate::constants::TERMINAL_RANGE_READ_BYTES,
        )
        .await?;
    if page.rows.is_empty() {
        if page.more {
            return Err(StorageError::internal(
                "ordered reclamation page cannot advance",
            ));
        }
        return Ok(false);
    }
    let rows = page
        .rows
        .into_iter()
        .map(|row| {
            let values: [SqlValue; 2] = row
                .into_values()
                .try_into()
                .map_err(|_| StorageError::internal("ordered reclamation row width differs"))?;
            let [SqlValue::Blob(incarnation), SqlValue::Blob(key)] = values else {
                return Err(StorageError::internal(
                    "ordered reclamation row types differ",
                ));
            };
            Ok(OrderedWrite {
                scope: OrderedScope {
                    history,
                    incarnation,
                },
                key,
                value: None,
                evaluated_bytes: 0,
            })
        })
        .collect::<StorageResult<Vec<_>>>()?;
    write_rows(attempt, engine, rows).await?;
    Ok(true)
}
