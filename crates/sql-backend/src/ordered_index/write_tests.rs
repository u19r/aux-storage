use storage_types::TableHistoryId;

use super::{OrderedScope, OrderedWrite, write_statements};
use crate::{SqlEngine, SqlValue};

fn mixed_writes() -> Vec<OrderedWrite> {
    [3, 2, 1]
        .into_iter()
        .map(|key| OrderedWrite {
            scope: OrderedScope {
                history: TableHistoryId::from([1; 16]),
                incarnation: vec![1],
            },
            key: vec![key],
            value: (key != 2).then(|| vec![key]),
            evaluated_bytes: 1,
        })
        .collect()
}

#[test]
fn given_mixed_ordered_writes_when_grouped_then_binds_restart_and_put_order_is_preserved() {
    for engine in [SqlEngine::Sqlite, SqlEngine::Turso] {
        let mut batches = write_statements(engine, mixed_writes())
            .unwrap()
            .into_iter();
        let (sql, binds) = batches.next().unwrap().statement.into_parts();
        assert!(sql.contains("VALUES (?1,?2,?3,?4,?5),(?6,?7,?8,?9,?10) ON CONFLICT"));
        assert_eq!(binds.len(), 10);
        assert!(matches!(&binds[2], SqlValue::Blob(key) if key == &[3]));
        assert!(matches!(&binds[7], SqlValue::Blob(key) if key == &[1]));
        let (sql, binds) = batches.next().unwrap().statement.into_parts();
        assert!(sql.ends_with("IN (VALUES (?1,?2,?3))"));
        assert_eq!(binds.len(), 3);
        assert!(matches!(&binds[2], SqlValue::Blob(key) if key == &[2]));
        assert!(batches.next().is_none());
    }
}

#[test]
fn given_mixed_ordered_writes_when_postgres_binds_then_locks_follow_address_order() {
    let mut batches = write_statements(SqlEngine::Postgres, mixed_writes())
        .unwrap()
        .into_iter();
    let (sql, binds) = batches.next().unwrap().statement.into_parts();
    assert!(sql.contains("CAST($5 AS BIGINT)),(CAST($6 AS BYTEA)"));
    assert!(sql.contains("CAST($15 AS BIGINT)"));
    assert_eq!(binds.len(), 15);
    assert!(matches!(&binds[2], SqlValue::Blob(key) if key == &[1]));
    assert!(matches!(&binds[7], SqlValue::Blob(key) if key == &[2]));
    assert!(matches!(&binds[8], SqlValue::Null));
    assert!(matches!(&binds[12], SqlValue::Blob(key) if key == &[3]));
    assert!(batches.next().is_none());
}
