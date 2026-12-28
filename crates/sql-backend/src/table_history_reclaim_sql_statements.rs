//! Canonical entry deletion is selected only by the immutable table ID.

use storage_types::TableHistoryId;

use crate::{SqlLayout, SqlStatement, SqlValue};

pub(crate) fn delete_table_history_rows(
    engine: impl SqlLayout,
    history: TableHistoryId,
) -> SqlStatement {
    SqlStatement::new(
        crate::sql_template::sql_template!(engine,
            "DELETE FROM " ["sys_stream_entries"], " WHERE table_id = " {1},
            " AND (shard_id, lineage_id, offset_order, offset_text) IN (SELECT shard_id, lineage_id, offset_order, offset_text FROM " ["sys_stream_entries"],
            " WHERE table_id = " {2},
            " ORDER BY shard_id, lineage_id, offset_order, offset_text LIMIT 64)",
        ),
        vec![
            SqlValue::Blob(history.as_ref().to_vec()),
            SqlValue::Blob(history.as_ref().to_vec()),
        ],
    )
}
