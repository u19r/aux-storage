use bytes::Bytes;
use execution_provider::{
    execution_port::{ExecutionKey, ExecutionWrite},
    namespace::NamespaceId,
};

use super::sql_statements::*;
use crate::{SqlEngine, SqlValue};

#[test]
fn namespace_rows_keep_the_full_unsigned_identifier() {
    let statement = write(
        SqlEngine::Sqlite,
        ExecutionWrite::Put(
            ExecutionKey::Namespace(NamespaceId(u32::MAX)),
            Bytes::from_static(b"record"),
        ),
    );
    let (_, values) = statement.into_parts();
    assert!(matches!(values[1], SqlValue::Integer(value) if value == i64::from(u32::MAX)));
    assert!(matches!(&values[3], SqlValue::Blob(value) if value == b"record"));
}

#[test]
fn sqlite_schema_has_one_unique_catalog_record_key() {
    let ddl = schema(SqlEngine::Sqlite);
    assert!(ddl.contains("PRIMARY KEY (family, namespace_id, record_key)"));
    assert!(ddl.contains("value BLOB NOT NULL"));
}

#[test]
fn pending_rows_share_the_same_identifier() {
    use execution_provider::{
        execution_id::{ExecutionId, PendingId, RoutingKey},
        execution_port::ExecutionPart,
    };
    let routing = RoutingKey(42);
    let stamp = [3; 10];
    let mut record = ExecutionWrite::Put(
        ExecutionKey::Invocation(
            NamespaceId(1),
            PendingId::Versionstamped(routing),
            ExecutionPart::Record,
        ),
        Bytes::new(),
    );
    let mut timer = ExecutionWrite::Put(
        ExecutionKey::Timer {
            namespace: NamespaceId(1),
            id: PendingId::Versionstamped(routing),
            due_ms: 17,
            kind: 1,
            index: 0,
            generation: 1,
        },
        Bytes::new(),
    );
    assert!(has_pending(&record));
    lower_pending(&mut record, stamp);
    lower_pending(&mut timer, stamp);
    let expected = PendingId::Known(ExecutionId::versionstamped(routing, stamp, 0));
    assert!(
        matches!(record, ExecutionWrite::Put(ExecutionKey::Invocation(_, id, _), _) if id == expected)
    );
    assert!(
        matches!(timer, ExecutionWrite::Put(ExecutionKey::Timer { id, .. }, _) if id == expected)
    );
}

#[test]
fn journal_range_stays_inside_one_execution() {
    use execution_provider::{
        execution_id::{ExecutionId, RoutingKey},
        execution_port::ExecutionRead,
    };
    let id = ExecutionId {
        routing: RoutingKey(9),
        uuid: [7; 16],
    };
    let statement = read(
        SqlEngine::Sqlite,
        &ExecutionRead::Journal {
            namespace: NamespaceId(4),
            id,
            from: 2,
            limit: 10,
        },
    );
    let (_, binds) = statement.into_parts();
    assert!(matches!(&binds[1], SqlValue::Blob(key) if key.as_slice() == id.to_bytes()));
    assert!(matches!(&binds[2], SqlValue::Integer(2)));
}

#[test]
fn promise_tables_use_object_and_waiter_keys() {
    for engine in [SqlEngine::Sqlite, SqlEngine::Postgres] {
        let tables = stateless_schema(engine);
        let promise = tables
            .iter()
            .find(|sql| sql.contains("execution_promise ("))
            .unwrap();
        assert!(promise.contains("PRIMARY KEY (namespace_id, scope, service, object_key, name)"));
        let waiter = tables
            .iter()
            .find(|sql| sql.contains("execution_promise_waiter ("))
            .unwrap();
        assert!(waiter.contains(
            "PRIMARY KEY (namespace_id, scope, service, object_key, name, caller_id, \
             completion_index)"
        ));
    }
}

#[test]
fn given_pending_heartbeat_when_lowered_then_sequence_becomes_node_key() {
    let mut heartbeat =
        ExecutionWrite::Put(ExecutionKey::Heartbeat(None), Bytes::from_static(&[0; 8]));
    assert!(has_pending(&heartbeat));
    lower_pending(&mut heartbeat, [9; 10]);
    assert!(!has_pending(&heartbeat));
    let (sql, values) = write(SqlEngine::Sqlite, heartbeat).into_parts();
    assert!(sql.contains("execution_heartbeat"));
    assert!(matches!(&values[0], SqlValue::Blob(node) if node == &[9; 10]));
}

#[test]
fn given_membership_reads_when_lowered_then_queries_are_ordered_and_bounded() {
    use execution_provider::execution_port::ExecutionRead;
    let (heartbeats, _) = read(SqlEngine::Sqlite, &ExecutionRead::Heartbeats).into_parts();
    assert!(heartbeats.contains(&format!(
        "ORDER BY node LIMIT {}",
        execution_provider::constants::MAX_HEARTBEATS + 1
    )));
    let (leases, _) = read(SqlEngine::Sqlite, &ExecutionRead::ShardLeases).into_parts();
    assert!(leases.contains("ORDER BY shard LIMIT 256"));
}

#[test]
fn postgres_stamps_use_a_native_sequence_without_row_locks() {
    assert_eq!(
        sequence_schema(SqlEngine::Postgres),
        "CREATE SEQUENCE IF NOT EXISTS execution_sequence AS BIGINT NO CYCLE"
    );
    let (sql, values) = next_sequence(SqlEngine::Postgres).into_parts();
    assert_eq!(sql, "SELECT nextval('execution_sequence')");
    assert!(values.is_empty());
}
