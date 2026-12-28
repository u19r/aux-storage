use storage_types::{StreamItemId, StreamName};

use super::sql_statements;
use crate::SqlEngine;

#[test]
fn cursor_positions_select_only_visible_ids() {
    let stream = StreamName::new(b"stream");
    for engine in [SqlEngine::Sqlite, SqlEngine::Turso, SqlEngine::Postgres] {
        for target in [None, Some(StreamItemId::random())] {
            for through in [None, Some(StreamItemId::MAX)] {
                let (sql, binds) =
                    sql_statements::read_position(engine, &stream, target, through).into_parts();
                assert!(sql.starts_with(
                    "SELECT item_id FROM sys_dynamo_stream_items WHERE stream_name = "
                ));
                assert!(sql.ends_with(" ORDER BY item_id DESC LIMIT 1"));
                assert_eq!(sql.contains(" AND item_id = "), target.is_some());
                assert_eq!(sql.contains(" AND item_id <= "), through.is_some());
                assert_eq!(
                    sql.contains("pg_snapshot_xmin"),
                    through.is_none() && engine == SqlEngine::Postgres
                );
                let mut values = vec![stream.as_ref().to_vec()];
                values.extend(
                    target
                        .into_iter()
                        .chain(through)
                        .map(|id| id.as_bytes().to_vec()),
                );
                assert_eq!(binds.len(), values.len());
                for (bind, value) in binds.into_iter().zip(values) {
                    assert!(matches!(bind, crate::SqlValue::Blob(bytes) if bytes == value));
                }
            }
        }
    }
}
