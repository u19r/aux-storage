use execution_provider::{
    constants::MAX_ENDPOINTS_PER_NAMESPACE,
    execution_id::{ExecutionId, PendingId},
    execution_port::{ExecutionKey, ExecutionPart, ExecutionRead, ExecutionWrite},
};

use crate::{SqlEngine, SqlLayout, SqlStatement, SqlValue, sql_template::sql_template};

pub(crate) fn schema(engine: SqlEngine) -> String {
    let blob = engine.blob_type();
    let integer = engine.integer_type();
    format!(
        "CREATE TABLE IF NOT EXISTS execution_catalog (family {integer} NOT NULL, namespace_id \
         {integer} NOT NULL, record_key {blob} NOT NULL, value {blob} NOT NULL, PRIMARY KEY \
         (family, namespace_id, record_key)){}",
        engine.table_suffix()
    )
}

pub(super) fn binds(key: &ExecutionKey) -> Vec<SqlValue> {
    let (family, namespace, key) = match key {
        ExecutionKey::NamespaceDeletion(due, ns) => {
            (6, 0, [&due.to_be_bytes()[..], &ns.0.to_be_bytes()].concat())
        }
        ExecutionKey::Allocator => (0, 0, Vec::new()),
        ExecutionKey::NamespaceLookup(name) => (1, 0, name.as_str().as_bytes().to_vec()),
        ExecutionKey::Namespace(id) => (2, id.0, Vec::new()),
        ExecutionKey::Endpoint(ns, id) => (3, ns.0, id.0.to_vec()),
        ExecutionKey::Address(ns, address) => (4, ns.0, address.as_bytes().to_vec()),
        ExecutionKey::Rule(ns, pattern) => (7, ns.0, pattern.as_bytes().to_vec()),
        ExecutionKey::Service(ns, name) => (5, ns.0, name.as_str().as_bytes().to_vec()),
        _ => unreachable!("execution key requires a typed table"),
    };
    vec![
        SqlValue::Integer(family),
        SqlValue::Integer(i64::from(namespace)),
        SqlValue::Blob(key),
    ]
}

pub(crate) fn read(layout: impl SqlLayout, read: &ExecutionRead) -> SqlStatement {
    match read {
        ExecutionRead::NamespaceDeletions(now) => SqlStatement::new(
            format!(
                "SELECT value FROM {} WHERE family = 6 AND namespace_id = 0 AND record_key <= {} \
                 ORDER BY record_key LIMIT 16",
                layout.relation_name("execution_catalog"),
                layout.engine().placeholder(1)
            ),
            vec![SqlValue::Blob([&now.to_be_bytes()[..], &[255; 4]].concat())],
        ),
        ExecutionRead::Heartbeats => SqlStatement::new(
            format!(
                "SELECT node, value FROM {} ORDER BY node LIMIT {}",
                layout.relation_name("execution_heartbeat"),
                execution_provider::constants::MAX_HEARTBEATS + 1
            ),
            vec![],
        ),
        ExecutionRead::ShardLeases => SqlStatement::new(
            format!(
                "SELECT shard, value FROM {} ORDER BY shard LIMIT 256",
                layout.relation_name("execution_shard_lease")
            ),
            vec![],
        ),
        ExecutionRead::ObjectState(addr) | ExecutionRead::StateKeys(addr) => {
            let row = object_row(addr);
            let table = layout.relation_name("execution_state");
            let predicate = row.predicate(layout);
            let sql = if matches!(read, ExecutionRead::StateKeys(_)) {
                // The caller rejects a list over MAX_ENTRY_BYTES after applying
                // its own flush. That flush can clear FLUSH_MAX_BYTES of names,
                // so return enough for a longer list to stay over the limit.
                format!(
                    "SELECT name FROM (SELECT name, SUM(LENGTH(name) + 1) OVER (ORDER BY name) AS \
                     total_bytes FROM {table} WHERE {predicate}) AS bounded_state WHERE \
                     total_bytes - LENGTH(name) - 1 <= {} ORDER BY name",
                    execution_provider::constants::MAX_ENTRY_BYTES
                        + execution_provider::constants::FLUSH_MAX_BYTES
                )
            } else {
                format!(
                    "SELECT name, value FROM (SELECT name, value, SUM(LENGTH(name) + \
                     LENGTH(value)) OVER (ORDER BY name) AS total_bytes FROM {table} WHERE \
                     {predicate}) AS bounded_state WHERE total_bytes - LENGTH(name) - \
                     LENGTH(value) <= {} ORDER BY name",
                    execution_provider::constants::EAGER_STATE_BYTES
                )
            };
            SqlStatement::new(sql, row.values)
        }
        ExecutionRead::PromiseWaiters(address, name, _) => {
            let mut row = object_row(address);
            row.columns.push("name");
            row.values.push(SqlValue::Blob(name.as_bytes().to_vec()));
            SqlStatement::new(
                format!(
                    "SELECT caller_id, completion_index, value FROM {} WHERE {} ORDER BY \
                     caller_id, completion_index LIMIT {}",
                    layout.relation_name("execution_promise_waiter"),
                    row.predicate(layout),
                    execution_provider::constants::NOTIFY_FANOUT_LIMIT + 1
                ),
                row.values,
            )
        }
        ExecutionRead::ObjectWaiters(address) => {
            let row = object_row(address);
            SqlStatement::new(
                format!(
                    "SELECT caller_id, completion_index, value, name FROM {} WHERE {} ORDER BY \
                     name, caller_id, completion_index LIMIT {}",
                    layout.relation_name("execution_promise_waiter"),
                    row.predicate(layout),
                    execution_provider::constants::NOTIFY_FANOUT_LIMIT + 1
                ),
                row.values,
            )
        }
        ExecutionRead::Subscribers(address, _) => SqlStatement::new(
            format!(
                "SELECT caller_id, completion_index, value FROM {} WHERE namespace_id = {} AND \
                 execution_id = {} ORDER BY caller_id, completion_index LIMIT {}",
                layout.relation_name("execution_subscriber"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2),
                execution_provider::constants::NOTIFY_FANOUT_LIMIT + 1
            ),
            vec![
                SqlValue::Integer(i64::from(address.namespace.0)),
                SqlValue::Blob(address.id.to_bytes().to_vec()),
            ],
        ),
        ExecutionRead::InboundHead(ns, id) => SqlStatement::new(
            format!(
                "SELECT stamp FROM {} WHERE namespace_id = {} AND execution_id = {} ORDER BY \
                 stamp LIMIT 1",
                layout.relation_name("execution_inbound"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2)
            ),
            vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Blob(id.to_bytes().to_vec()),
            ],
        ),
        ExecutionRead::Inbound(ns, id, _) => {
            // Keep one whole frame past the page budget so absorption can
            // schedule the next page. Bound the window before computing sums.
            let table = layout.relation_name("execution_inbound");
            let ns_param = layout.engine().placeholder(1);
            let id_param = layout.engine().placeholder(2);
            let limit = execution_provider::constants::INBOUND_ABSORB_LIMIT + 1;
            let bytes = execution_provider::constants::FLUSH_MAX_BYTES;
            SqlStatement::new(
                format!(
                    "WITH sizes AS (SELECT stamp, length(value) AS size FROM {table} WHERE \
                     namespace_id = {ns_param} AND execution_id = {id_param} ORDER BY stamp LIMIT \
                     {limit}), page AS (SELECT stamp, sum(size) OVER (ORDER BY stamp) - size AS \
                     preceding_bytes FROM sizes) SELECT stamp, value FROM {table} WHERE \
                     namespace_id = {ns_param} AND execution_id = {id_param} AND stamp IN (SELECT \
                     stamp FROM page WHERE preceding_bytes <= {bytes}) ORDER BY stamp"
                ),
                vec![
                    SqlValue::Integer(i64::from(ns.0)),
                    SqlValue::Blob(id.to_bytes().to_vec()),
                ],
            )
        }
        ExecutionRead::Hints { shard, after } => SqlStatement::new(
            format!(
                "SELECT namespace_id FROM {} WHERE shard = {} AND namespace_id > {} ORDER BY \
                 namespace_id LIMIT {}",
                layout.relation_name("execution_work_hint"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2),
                execution_provider::constants::HINT_PAGE
            ),
            vec![
                SqlValue::Integer(i64::from(shard.0)),
                SqlValue::Integer(after.map_or(-1, |ns| i64::from(ns.0))),
            ],
        ),
        ExecutionRead::Ready {
            namespace,
            shard,
            limit,
            ..
        } => SqlStatement::new(
            format!(
                "SELECT stamp, value FROM {} WHERE namespace_id = {} AND shard = {} ORDER BY \
                 stamp LIMIT {}",
                layout.relation_name("execution_ready"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2),
                limit
            ),
            vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Integer(i64::from(shard.0)),
            ],
        ),
        ExecutionRead::Timers {
            namespace,
            shard,
            through_ms,
            limit,
            ..
        } => SqlStatement::new(
            format!(
                "SELECT due_ms, execution_id, kind, timer_index, generation, value FROM {} WHERE \
                 namespace_id = {} AND shard = {} AND due_ms <= {} ORDER BY due_ms, execution_id, \
                 kind, timer_index, generation LIMIT {}",
                layout.relation_name("execution_timer"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2),
                layout.engine().placeholder(3),
                limit
            ),
            vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Integer(i64::from(shard.0)),
                SqlValue::Blob(through_ms.to_be_bytes().to_vec()),
            ],
        ),
        ExecutionRead::ReadyHead(ns, shard) => SqlStatement::new(
            sql_template!(layout,
                "SELECT stamp, value FROM " ["execution_ready"],
                " WHERE namespace_id = " {1}, " AND shard = " {2}, " ORDER BY stamp LIMIT 1"
            ),
            vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Integer(i64::from(shard.0)),
            ],
        ),
        ExecutionRead::WaitingHead(key) => {
            let row = limit_row(key);
            SqlStatement::new(
                format!(
                    "SELECT stamp, value FROM {} WHERE {} ORDER BY stamp LIMIT {}",
                    layout.relation_name("execution_waiting"),
                    row.predicate(layout),
                    execution_provider::constants::HANDOVER_SCAN
                ),
                row.values,
            )
        }
        ExecutionRead::JournalPage {
            namespace,
            id,
            from,
            limit,
        } => {
            let table = layout.relation_name("execution_journal");
            let [ns, execution, start, count] =
                [1, 2, 3, 4].map(|i| layout.engine().placeholder(i));
            let budget = execution_provider::constants::CLAIM_JOURNAL_BYTES;
            // Turso loses a nonzero starting position when the windowed CTE
            // is joined back to the same table. Keep its page in one scan.
            if layout.engine() == SqlEngine::Turso {
                return SqlStatement::new(
                    format!(
                        "SELECT value FROM (SELECT position, value, sum(length(value)) OVER \
                         (ORDER BY position) AS total FROM {table} WHERE namespace_id = {ns} AND \
                         execution_id = {execution} AND position >= {start} ORDER BY position \
                         LIMIT {count}) AS page WHERE position = {start} OR total <= {budget} \
                         ORDER BY position"
                    ),
                    vec![
                        SqlValue::Integer(i64::from(namespace.0)),
                        SqlValue::Blob(id.to_bytes().to_vec()),
                        SqlValue::Integer(i64::from(*from)),
                        SqlValue::Integer(i64::from(*limit)),
                    ],
                );
            }
            SqlStatement::new(
                format!(
                    "WITH sizes AS (SELECT position, length(value) AS size FROM {table} WHERE \
                     namespace_id = {ns} AND execution_id = {execution} AND position >= {start} \
                     ORDER BY position LIMIT {count}),                  page AS (SELECT position, \
                     sum(size) OVER (ORDER BY position) AS total FROM sizes)                  \
                     SELECT j.value FROM {table} j JOIN page p ON j.position = p.position WHERE \
                     j.namespace_id = {ns} AND j.execution_id = {execution} AND (p.position = \
                     {start} OR p.total <= {budget}) ORDER BY p.position"
                ),
                vec![
                    SqlValue::Integer(i64::from(namespace.0)),
                    SqlValue::Blob(id.to_bytes().to_vec()),
                    SqlValue::Integer(i64::from(*from)),
                    SqlValue::Integer(i64::from(*limit)),
                ],
            )
        }
        ExecutionRead::Journal {
            namespace,
            id,
            from,
            limit,
        } => SqlStatement::new(
            sql_template!(layout,
            "SELECT value FROM " ["execution_journal"], " WHERE namespace_id = " {1}, " AND execution_id = " {2},
            " AND position >= " {3}, " ORDER BY position LIMIT " {4}),
            vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Blob(id.to_bytes().to_vec()),
                SqlValue::Integer(i64::from(*from)),
                SqlValue::Integer(i64::from(*limit)),
            ],
        ),
        ExecutionRead::Caller(address) => self::read(
            layout,
            &ExecutionRead::Record(
                address.key(ExecutionPart::Record),
                storage_types::ReadProtection::Conflict,
            ),
        ),
        ExecutionRead::Record(key, _) => {
            if let Some(row) = typed_row(key) {
                SqlStatement::new(
                    format!(
                        "SELECT value FROM {} WHERE {}",
                        layout.relation_name(row.table),
                        row.predicate(layout)
                    ),
                    row.values,
                )
            } else {
                SqlStatement::new(
                    sql_template!(layout,
                        "SELECT value FROM " ["execution_catalog"],
                        " WHERE family = " {1}, " AND namespace_id = " {2}, " AND record_key = " {3}
                    ),
                    binds(key),
                )
            }
        }
        ExecutionRead::Endpoints(ns)
        | ExecutionRead::Services(ns, _)
        | ExecutionRead::Rules(ns, _) => {
            let family = match read {
                ExecutionRead::Endpoints(_) => 3,
                ExecutionRead::Rules(..) => 7,
                _ => 5,
            };
            SqlStatement::new(
                sql_template!(layout,
                    "SELECT value FROM " ["execution_catalog"],
                    " WHERE family = " {1}, " AND namespace_id = " {2}, " ORDER BY record_key LIMIT " {3}
                ),
                vec![
                    SqlValue::Integer(family),
                    SqlValue::Integer(i64::from(ns.0)),
                    SqlValue::Integer(i64::from(if matches!(read, ExecutionRead::Rules(..)) {
                        execution_provider::constants::MAX_RULES_PER_NAMESPACE + 1
                    } else {
                        MAX_ENDPOINTS_PER_NAMESPACE
                    })),
                ],
            )
        }
    }
}

pub(crate) fn write(layout: impl SqlLayout, write: ExecutionWrite) -> SqlStatement {
    if let ExecutionWrite::ClearInvocation(ns, id) = &write {
        return SqlStatement::new(
            format!(
                "DELETE FROM {} WHERE namespace_id = {} AND execution_id = {}",
                layout.relation_name("execution_record"),
                layout.engine().placeholder(1),
                layout.engine().placeholder(2)
            ),
            vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Blob(id.to_bytes().to_vec()),
            ],
        );
    }
    if let ExecutionWrite::ClearObjectState(addr) = &write {
        let row = object_row(addr);
        return SqlStatement::new(
            format!(
                "DELETE FROM {} WHERE {}",
                layout.relation_name("execution_state"),
                row.predicate(layout)
            ),
            row.values,
        );
    }
    let key = match &write {
        ExecutionWrite::Delete(key) | ExecutionWrite::Put(key, _) => key,
        ExecutionWrite::ClearNamespace(_)
        | ExecutionWrite::ClearInvocation(..)
        | ExecutionWrite::ClearObject(_)
        | ExecutionWrite::ClearObjectState(_)
        | ExecutionWrite::RunningProgress(..)
        | ExecutionWrite::TouchWake(_) => unreachable!("wake writes handled by attempt"),
    };
    if let Some(mut row) = typed_row(key) {
        let predicate = row.predicate(layout);
        let table = layout.relation_name(row.table);
        return match write {
            ExecutionWrite::ClearNamespace(_)
            | ExecutionWrite::ClearInvocation(..)
            | ExecutionWrite::ClearObject(_)
            | ExecutionWrite::ClearObjectState(_)
            | ExecutionWrite::RunningProgress(..)
            | ExecutionWrite::TouchWake(_) => unreachable!("wake writes handled by attempt"),
            ExecutionWrite::Delete(_) => {
                SqlStatement::new(format!("DELETE FROM {table} WHERE {predicate}"), row.values)
            }
            ExecutionWrite::Put(_, value) => {
                let key_columns = row.columns.join(", ");
                row.values.push(SqlValue::Blob(value.into()));
                let placeholders = layout.engine().placeholders(row.values.len());
                SqlStatement::new(
                    format!(
                        "INSERT INTO {table} ({key_columns}, value) VALUES ({placeholders}) ON \
                         CONFLICT ({key_columns}) DO UPDATE SET value = excluded.value"
                    ),
                    row.values,
                )
            }
        };
    }
    match write {
        ExecutionWrite::ClearNamespace(_)
        | ExecutionWrite::ClearInvocation(..)
        | ExecutionWrite::ClearObject(_)
        | ExecutionWrite::ClearObjectState(_)
        | ExecutionWrite::RunningProgress(..)
        | ExecutionWrite::TouchWake(_) => unreachable!("wake writes handled by attempt"),
        ExecutionWrite::Delete(key) => SqlStatement::new(
            sql_template!(layout,
                "DELETE FROM " ["execution_catalog"],
                " WHERE family = " {1}, " AND namespace_id = " {2}, " AND record_key = " {3}
            ),
            binds(&key),
        ),
        ExecutionWrite::Put(key, value) => {
            let mut values = binds(&key);
            values.push(SqlValue::Blob(value.into()));
            SqlStatement::new(
                sql_template!(layout,
                    "INSERT INTO " ["execution_catalog"], " (family, namespace_id, record_key, value) VALUES ("
                    {1}, ", " {2}, ", " {3}, ", " {4},
                    ") ON CONFLICT (family, namespace_id, record_key) DO UPDATE SET value = excluded.value"
                ),
                values,
            )
        }
    }
}

pub(crate) fn sequence_schema(engine: SqlEngine) -> String {
    if engine == SqlEngine::Postgres {
        return "CREATE SEQUENCE IF NOT EXISTS execution_sequence AS BIGINT NO CYCLE".into();
    }
    format!(
        "CREATE TABLE IF NOT EXISTS execution_sequence (sequence {} NOT NULL PRIMARY KEY){}",
        engine.integer_type(),
        engine.table_suffix()
    )
}

pub(crate) fn lower_pending(write: &mut ExecutionWrite, stamp: [u8; 10]) {
    let (ExecutionWrite::Put(key, _) | ExecutionWrite::Delete(key)) = write else {
        return;
    };
    if let ExecutionKey::Heartbeat(node @ None) = key {
        *node = Some(execution_provider::execution_id::NodeIncarnation(stamp));
        return;
    }
    if let ExecutionKey::Inbound(_, _, order @ None)
    | ExecutionKey::Ready(_, _, order @ None)
    | ExecutionKey::Waiting(_, order @ None) = key
    {
        let mut value = [0; 12];
        value[..10].copy_from_slice(&stamp);
        *order = Some(value);
        return;
    }
    if let ExecutionWrite::Put(
        ExecutionKey::Invocation(_, PendingId::Known(_), ExecutionPart::WaitingStamp),
        value,
    ) = write
    {
        let mut bytes = [0; 12];
        bytes[..10].copy_from_slice(&stamp);
        *value = bytes::Bytes::copy_from_slice(&bytes);
        return;
    }
    let (ExecutionWrite::Put(key, _) | ExecutionWrite::Delete(key)) = write else {
        return;
    };
    let pending = match key {
        ExecutionKey::Invocation(_, id, _) | ExecutionKey::Timer { id, .. } => id,
        _ => return,
    };
    if let PendingId::Versionstamped(routing) = *pending {
        *pending = PendingId::Known(ExecutionId::versionstamped(routing, stamp, 0));
    }
}

pub(crate) fn has_pending(write: &ExecutionWrite) -> bool {
    let (ExecutionWrite::Put(key, _) | ExecutionWrite::Delete(key)) = write else {
        return false;
    };
    matches!(
        write,
        ExecutionWrite::Put(
            ExecutionKey::Invocation(_, PendingId::Known(_), ExecutionPart::WaitingStamp),
            _
        )
    ) || matches!(
        key,
        ExecutionKey::Heartbeat(None)
            | ExecutionKey::Inbound(_, _, None)
            | ExecutionKey::Ready(_, _, None)
            | ExecutionKey::Waiting(_, None)
            | ExecutionKey::Invocation(_, PendingId::Versionstamped(_), _)
            | ExecutionKey::Timer {
                id: PendingId::Versionstamped(_),
                ..
            }
    )
}

pub(crate) fn store_sequence(layout: impl SqlLayout, sequence: i64) -> SqlStatement {
    SqlStatement::new(
        sql_template!(layout, "INSERT INTO " ["execution_sequence"], " (sequence) VALUES (" {1}, ")"),
        vec![SqlValue::Integer(sequence)],
    )
}

pub(super) struct TypedRow {
    pub(super) table: &'static str,
    columns: Vec<&'static str>,
    pub(super) values: Vec<SqlValue>,
}
impl TypedRow {
    pub(super) fn predicate(&self, layout: impl SqlLayout) -> String {
        self.columns
            .iter()
            .enumerate()
            .map(|(index, column)| format!("{column} = {}", layout.engine().placeholder(index + 1)))
            .collect::<Vec<_>>()
            .join(" AND ")
    }
}
pub(super) fn typed_row(key: &ExecutionKey) -> Option<TypedRow> {
    let (table, columns, values) = match key {
        ExecutionKey::Subscriber(address, caller, index) => (
            "execution_subscriber",
            vec![
                "namespace_id",
                "execution_id",
                "caller_id",
                "completion_index",
            ],
            vec![
                SqlValue::Integer(i64::from(address.namespace.0)),
                SqlValue::Blob(address.id.to_bytes().to_vec()),
                SqlValue::Blob(caller.to_bytes().to_vec()),
                SqlValue::Integer(i64::from(*index)),
            ],
        ),
        ExecutionKey::Heartbeat(Some(node)) => (
            "execution_heartbeat",
            vec!["node"],
            vec![SqlValue::Blob(node.0.to_vec())],
        ),
        ExecutionKey::ShardLease(shard) => (
            "execution_shard_lease",
            vec!["shard"],
            vec![SqlValue::Integer(i64::from(shard.0))],
        ),
        ExecutionKey::Inbound(ns, id, Some(stamp)) => (
            "execution_inbound",
            vec!["namespace_id", "execution_id", "stamp"],
            vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Blob(id.to_bytes().to_vec()),
                SqlValue::Blob(stamp.to_vec()),
            ],
        ),
        ExecutionKey::PromiseFanoutCount(addr) => {
            let mut row = object_row(addr);
            row.table = "execution_promise_fanout_count";
            return Some(row);
        }
        ExecutionKey::Promise(addr, name) => {
            let mut row = object_row(addr);
            row.table = "execution_promise";
            row.columns.push("name");
            row.values.push(SqlValue::Blob(name.as_bytes().to_vec()));
            return Some(row);
        }
        ExecutionKey::PromiseWaiter(addr, name, caller, index) => {
            let mut row = object_row(addr);
            row.table = "execution_promise_waiter";
            row.columns
                .extend(["name", "caller_id", "completion_index"]);
            row.values.extend([
                SqlValue::Blob(name.as_bytes().to_vec()),
                SqlValue::Blob(caller.to_bytes().to_vec()),
                SqlValue::Integer(i64::from(*index)),
            ]);
            return Some(row);
        }
        ExecutionKey::State(addr, name) => {
            let mut row = object_row(addr);
            row.table = "execution_state";
            row.columns.push("name");
            row.values.push(SqlValue::Blob(name.to_vec()));
            return Some(row);
        }
        ExecutionKey::Limiter(limit) => {
            let mut row = limit_row(limit);
            row.table = "execution_limiter";
            return Some(row);
        }
        ExecutionKey::Waiting(limit, Some(stamp)) => {
            let mut row = limit_row(limit);
            row.table = "execution_waiting";
            row.columns.push("stamp");
            row.values.push(SqlValue::Blob(stamp.to_vec()));
            return Some(row);
        }
        ExecutionKey::Invocation(ns, PendingId::Known(id), part) => {
            let mut columns = vec!["namespace_id", "execution_id"];
            let mut values = vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Blob(id.to_bytes().to_vec()),
            ];
            let table = match part {
                ExecutionPart::Record => "execution_record",
                ExecutionPart::WaitingStamp => "execution_waiting_stamp",
                ExecutionPart::Output => "execution_output",
                ExecutionPart::Journal(position) => {
                    columns.push("position");
                    values.push(SqlValue::Integer(i64::from(*position)));
                    "execution_journal"
                }
            };
            (table, columns, values)
        }
        ExecutionKey::Timer {
            namespace,
            id: PendingId::Known(id),
            due_ms,
            kind,
            index,
            generation,
        } => (
            "execution_timer",
            vec![
                "namespace_id",
                "shard",
                "due_ms",
                "execution_id",
                "kind",
                "timer_index",
                "generation",
            ],
            vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Integer(i64::from(id.routing.shard().0)),
                SqlValue::Blob(due_ms.to_be_bytes().to_vec()),
                SqlValue::Blob(id.to_bytes().to_vec()),
                SqlValue::Integer(i64::from(*kind)),
                SqlValue::Integer(i64::from(*index)),
                SqlValue::Blob(generation.to_be_bytes().to_vec()),
            ],
        ),
        ExecutionKey::Ready(ns, shard, Some(stamp)) => (
            "execution_ready",
            vec!["namespace_id", "shard", "stamp"],
            vec![
                SqlValue::Integer(i64::from(ns.0)),
                SqlValue::Integer(i64::from(shard.0)),
                SqlValue::Blob(stamp.to_vec()),
            ],
        ),
        ExecutionKey::WorkHint(namespace, shard) => (
            "execution_work_hint",
            vec!["namespace_id", "shard"],
            vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Integer(i64::from(shard.0)),
            ],
        ),
        ExecutionKey::Invocation(_, PendingId::Versionstamped(_), _)
        | ExecutionKey::Timer {
            id: PendingId::Versionstamped(_),
            ..
        } => unreachable!("pending execution id was not lowered"),
        _ => return None,
    };
    Some(TypedRow {
        table,
        columns,
        values,
    })
}

pub(crate) fn stateless_schema(engine: SqlEngine) -> Vec<String> {
    let blob = engine.blob_type();
    let integer = engine.integer_type();
    let suffix = engine.table_suffix();
    let mut statements = [
        "execution_record",
        "execution_output",
        "execution_waiting_stamp",
    ]
    .into_iter()
    .map(|table| {
        format!(
            "CREATE TABLE IF NOT EXISTS {table} (namespace_id {integer} NOT NULL, execution_id \
             {blob} NOT NULL, value {blob} NOT NULL, PRIMARY KEY (namespace_id, \
             execution_id)){suffix}"
        )
    })
    .collect::<Vec<_>>();
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_journal (namespace_id {integer} NOT NULL, \
         execution_id {blob} NOT NULL, position {integer} NOT NULL, value {blob} NOT NULL, \
         PRIMARY KEY (namespace_id, execution_id, position)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_timer (namespace_id {integer} NOT NULL, shard \
         {integer} NOT NULL, due_ms {blob} NOT NULL, execution_id {blob} NOT NULL, kind {integer} \
         NOT NULL, timer_index {integer} NOT NULL, generation {blob} NOT NULL, value {blob} NOT \
         NULL, PRIMARY KEY (namespace_id, shard, due_ms, execution_id, kind, timer_index, \
         generation)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_ready (namespace_id {integer} NOT NULL, shard \
         {integer} NOT NULL, stamp {blob} NOT NULL, value {blob} NOT NULL, PRIMARY KEY \
         (namespace_id, shard, stamp)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_work_hint (namespace_id {integer} NOT NULL, shard \
         {integer} NOT NULL, value {blob} NOT NULL, PRIMARY KEY (namespace_id, shard)){suffix}"
    ));
    for (table, extra) in [
        ("execution_state", Some("name")),
        ("execution_promise", Some("name")),
        ("execution_promise_fanout_count", None),
        ("execution_limiter", None),
        ("execution_waiting", Some("stamp")),
    ] {
        let column = extra
            .map(|name| format!(", {name} {blob} NOT NULL"))
            .unwrap_or_default();
        let key = extra.map(|name| format!(", {name}")).unwrap_or_default();
        statements.push(format!(
            "CREATE TABLE IF NOT EXISTS {table} (namespace_id {integer} NOT NULL, scope {blob} \
             NOT NULL, service {blob} NOT NULL, object_key {blob} NOT NULL{column}, value {blob} \
             NOT NULL, PRIMARY KEY (namespace_id, scope, service, object_key{key})){suffix}"
        ));
    }
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_promise_waiter (namespace_id {integer} NOT NULL, \
         scope {blob} NOT NULL, service {blob} NOT NULL, object_key {blob} NOT NULL, name {blob} \
         NOT NULL, caller_id {blob} NOT NULL, completion_index {integer} NOT NULL, value {blob} \
         NOT NULL, PRIMARY KEY (namespace_id, scope, service, object_key, name, caller_id, \
         completion_index)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_subscriber (namespace_id {integer} NOT NULL, \
         execution_id {blob} NOT NULL, caller_id {blob} NOT NULL, completion_index {integer} NOT \
         NULL, value {blob} NOT NULL, PRIMARY KEY (namespace_id, execution_id, caller_id, \
         completion_index)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_inbound (namespace_id {integer} NOT NULL, \
         execution_id {blob} NOT NULL, stamp {blob} NOT NULL, value {blob} NOT NULL, PRIMARY KEY \
         (namespace_id, execution_id, stamp)){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_shard_lease (shard {integer} NOT NULL PRIMARY KEY, \
         value {blob} NOT NULL){suffix}"
    ));
    statements.push(format!(
        "CREATE TABLE IF NOT EXISTS execution_heartbeat (node {blob} NOT NULL PRIMARY KEY, value \
         {blob} NOT NULL){suffix}"
    ));
    statements
}

fn limit_row(limit: &execution_provider::limiter::LimitKey) -> TypedRow {
    use execution_provider::limiter::LimitKey;
    match limit {
        LimitKey::Object(address) => object_row(address),
        // Scope tags 0 and 1 belong to unscoped and scoped objects.
        LimitKey::Rule(namespace, path) => TypedRow {
            table: "execution_limiter",
            columns: vec!["namespace_id", "scope", "service", "object_key"],
            values: vec![
                SqlValue::Integer(i64::from(namespace.0)),
                SqlValue::Blob(vec![2]),
                SqlValue::Blob(Vec::new()),
                SqlValue::Blob(path.as_bytes().to_vec()),
            ],
        },
    }
}

fn object_row(addr: &execution_provider::limiter::ObjectAddress) -> TypedRow {
    let mut scope = vec![u8::from(addr.scope.is_some())];
    if let Some(value) = &addr.scope {
        scope.extend_from_slice(value.as_bytes());
    }
    TypedRow {
        table: "execution_state",
        columns: vec!["namespace_id", "scope", "service", "object_key"],
        values: vec![
            SqlValue::Integer(i64::from(addr.namespace.0)),
            SqlValue::Blob(scope),
            SqlValue::Blob(addr.service.as_str().as_bytes().to_vec()),
            SqlValue::Blob(addr.key.as_bytes().to_vec()),
        ],
    }
}

pub(crate) fn clear_object(
    layout: impl SqlLayout,
    address: &execution_provider::limiter::ObjectAddress,
) -> Vec<SqlStatement> {
    [
        "execution_state",
        "execution_promise",
        "execution_promise_fanout_count",
        "execution_promise_waiter",
    ]
    .into_iter()
    .map(|table| {
        let row = object_row(address);
        SqlStatement::new(
            format!(
                "DELETE FROM {} WHERE {}",
                layout.relation_name(table),
                row.predicate(layout)
            ),
            row.values,
        )
    })
    .collect()
}

pub(crate) fn clear_namespace(
    engine: SqlEngine,
    ns: execution_provider::namespace::NamespaceId,
) -> Vec<SqlStatement> {
    [
        "execution_catalog",
        "execution_record",
        "execution_output",
        "execution_waiting_stamp",
        "execution_journal",
        "execution_inbound",
        "execution_subscriber",
        "execution_ready",
        "execution_timer",
        "execution_state",
        "execution_promise",
        "execution_promise_fanout_count",
        "execution_promise_waiter",
        "execution_limiter",
        "execution_waiting",
        "execution_work_hint",
    ]
    .into_iter()
    .map(|table| {
        SqlStatement::new(
            format!(
                "DELETE FROM {} WHERE namespace_id = {}",
                engine.relation_name(table),
                engine.placeholder(1)
            ),
            vec![SqlValue::Integer(i64::from(ns.0))],
        )
    })
    .collect::<Vec<_>>()
}

pub(crate) fn next_sequence(engine: SqlEngine) -> SqlStatement {
    let sql = if engine == SqlEngine::Postgres {
        "SELECT nextval('execution_sequence')"
    } else {
        "SELECT COALESCE(MAX(sequence), 0) + 1 FROM execution_sequence"
    };
    SqlStatement::new(sql, vec![])
}
