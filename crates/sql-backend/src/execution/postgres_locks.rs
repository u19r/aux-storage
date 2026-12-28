//! Lock owners before reading ranges, including ranges whose owner does not
//! exist yet. PostgreSQL takes no row lock for an empty SELECT FOR UPDATE.
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroUsize,
};

use execution_provider::{
    execution_id::PendingId,
    execution_port::{
        ExecutionKey as Key, ExecutionPart, ExecutionRead as Read, ExecutionWrite as Write,
    },
    namespace::NamespaceId,
};
use sha2::{Digest, Sha256};
use storage_types::{ReadProtection, StorageResult};

use super::sql_statements::{TypedRow, binds, typed_row};
use crate::{SqlAttempt, SqlEngine, SqlStatement, SqlValue};

/// Locked in field order. Reaping holds the catalog row of its namespace while
/// it waits for exclusive use, so an operation must not lock that row after it
/// shares the namespace.
#[derive(Default)]
pub(crate) struct Owners {
    catalog: BTreeSet<i64>,
    /// Clearing a namespace deletes one table at a time, and each DELETE sees
    /// rows committed after the one before it.
    cleared: BTreeSet<i64>,
    namespaces: BTreeSet<i64>,
    rows: BTreeMap<i64, Option<TypedRow>>,
}

impl Owners {
    fn insert(&mut self, key: &Key) {
        if let Some(namespace) = row_namespace(key) {
            self.namespaces.insert(namespace_lock(namespace));
        }
        let parent = match key {
            Key::Inbound(ns, id, _) => {
                Key::Invocation(*ns, PendingId::Known(*id), ExecutionPart::Record)
            }
            Key::Subscriber(address, ..) => address.key(ExecutionPart::Record),
            // Cleanup reads and clears every promise of the object, including
            // promises and waiters that do not exist when it starts.
            Key::Promise(address, _) | Key::PromiseWaiter(address, ..) => {
                Key::PromiseFanoutCount(address.clone())
            }
            Key::Waiting(limit, _) => Key::Limiter(limit.clone()),
            Key::Invocation(ns, id, _) => Key::Invocation(*ns, *id, ExecutionPart::Record),
            Key::Ready(ns, shard, _) => Key::WorkHint(*ns, *shard),
            Key::Timer {
                namespace,
                id: PendingId::Known(id),
                ..
            } => Key::WorkHint(*namespace, id.routing.shard()),
            Key::State(..) => return, // Ordered by the object's limiter.
            Key::Heartbeat(_) => return self.add("heartbeat", &[], None),
            Key::Service(ns, _) => return self.catalog("service", ns.0),
            Key::Rule(ns, _) => return self.catalog("rule", ns.0),
            _ => key.clone(),
        };
        if let Some(row) = typed_row(&parent) {
            let id = lock_number(row.table, &row.values);
            self.rows.insert(id, Some(row));
        } else {
            self.catalog.insert(lock_number("catalog", &binds(&parent)));
        }
    }

    fn catalog(&mut self, family: &str, ns: u32) {
        self.add(family, &[SqlValue::Integer(i64::from(ns))], None);
    }

    fn add(&mut self, table: &str, values: &[SqlValue], row: Option<TypedRow>) {
        self.rows.insert(lock_number(table, values), row);
    }

    pub(crate) fn reads(wave: &[Read]) -> Self {
        use ReadProtection::Conflict;
        let mut owners = Self::default();
        for read in wave {
            match read {
                Read::Record(key, Conflict) => owners.insert(key),
                Read::Caller(address) => owners.insert(&address.key(ExecutionPart::Record)),
                Read::Inbound(ns, id, Conflict) => owners.insert(&Key::Inbound(*ns, *id, None)),
                Read::Subscribers(address, Conflict) => {
                    owners.insert(&address.key(ExecutionPart::Record))
                }
                Read::PromiseWaiters(address, name, Conflict) => {
                    owners.insert(&Key::Promise(address.clone(), name.clone()))
                }
                Read::ObjectWaiters(address) => {
                    owners.insert(&Key::PromiseFanoutCount(address.clone()))
                }
                Read::WaitingHead(limit) => owners.insert(&Key::Limiter(limit.clone())),
                Read::Heartbeats => owners.insert(&Key::Heartbeat(None)),
                Read::Rules(ns, Conflict) => owners.catalog("rule", ns.0),
                Read::Services(ns, Conflict) => owners.catalog("service", ns.0),
                Read::Ready {
                    namespace,
                    shard,
                    protection: Conflict,
                    ..
                }
                | Read::Timers {
                    namespace,
                    shard,
                    protection: Conflict,
                    ..
                } => owners.insert(&Key::WorkHint(*namespace, *shard)),
                _ => {}
            }
        }
        owners
    }

    pub(crate) fn writes(writes: &[Write]) -> Self {
        let mut owners = Self::default();
        for write in writes {
            match write {
                Write::Put(key, _) | Write::Delete(key) => owners.insert(key),
                Write::ClearInvocation(ns, id) => owners.insert(&Key::Invocation(
                    *ns,
                    PendingId::Known(*id),
                    ExecutionPart::Record,
                )),
                Write::ClearObject(address) => {
                    owners.insert(&Key::PromiseFanoutCount(address.clone()))
                }
                Write::ClearNamespace(ns) => {
                    owners.cleared.insert(namespace_lock(*ns));
                }
                _ => {}
            }
        }
        owners
    }

    pub(crate) async fn lock(
        self,
        native: &mut impl SqlAttempt,
        held: &mut BTreeSet<i64>,
    ) -> StorageResult<()> {
        let advisory = |function, id| {
            (
                SqlStatement::new(
                    format!("SELECT 1::bigint FROM {function}($1)"),
                    vec![SqlValue::Integer(id)],
                ),
                ReadProtection::Snapshot,
            )
        };
        let mut statements = Vec::new();
        for id in self.catalog.into_iter().chain(self.cleared) {
            if held.insert(id) {
                statements.push(advisory("pg_advisory_xact_lock", id));
            }
        }
        for id in self.namespaces {
            if held.insert(id) {
                statements.push(advisory("pg_advisory_xact_lock_shared", id));
            }
        }
        for (id, row) in self.rows {
            if !held.insert(id) {
                continue;
            }
            statements.push(advisory("pg_advisory_xact_lock", id));
            if let Some(row) = row {
                statements.push((
                    SqlStatement::new(
                        format!(
                            "SELECT 1::bigint FROM {} WHERE {}",
                            row.table,
                            row.predicate(SqlEngine::Postgres)
                        ),
                        row.values,
                    ),
                    ReadProtection::Conflict,
                ));
            }
        }
        if !statements.is_empty() {
            native
                .query_batch_protected(statements, NonZeroUsize::MAX)
                .await?;
        }
        Ok(())
    }
}

/// The namespace whose reaping deletes this key's typed row. Reaping and
/// catalog changes already serialize on the namespace record.
fn row_namespace(key: &Key) -> Option<NamespaceId> {
    match key {
        Key::Invocation(ns, ..)
        | Key::Ready(ns, ..)
        | Key::Inbound(ns, ..)
        | Key::WorkHint(ns, _)
        | Key::Timer { namespace: ns, .. } => Some(*ns),
        Key::Subscriber(address, ..) => Some(address.namespace),
        Key::State(object, _)
        | Key::Promise(object, _)
        | Key::PromiseFanoutCount(object)
        | Key::PromiseWaiter(object, ..) => Some(object.namespace),
        Key::Limiter(limit) | Key::Waiting(limit, _) => Some(limit.namespace()),
        Key::ShardLease(_)
        | Key::Heartbeat(_)
        | Key::NamespaceDeletion(..)
        | Key::Allocator
        | Key::NamespaceLookup(_)
        | Key::Namespace(_)
        | Key::Endpoint(..)
        | Key::Address(..)
        | Key::Service(..)
        | Key::Rule(..) => None,
    }
}

fn namespace_lock(namespace: NamespaceId) -> i64 {
    lock_number("namespace", &[SqlValue::Integer(i64::from(namespace.0))])
}

// All processes must derive the same transaction lock number. Collisions
// serialize unrelated rows and cannot let a conflicting writer through.
fn lock_number(table: &str, values: &[SqlValue]) -> i64 {
    let mut hash = Sha256::new();
    hash.update(b"aux.execution/");
    hash.update(table);
    for value in values {
        match value {
            SqlValue::Integer(n) => hash.update(n.to_be_bytes()),
            SqlValue::Blob(bytes) => {
                hash.update((bytes.len() as u64).to_be_bytes());
                hash.update(bytes);
            }
            _ => unreachable!("execution key fields are integer or blob"),
        }
    }
    let digest = hash.finalize();
    i64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}
