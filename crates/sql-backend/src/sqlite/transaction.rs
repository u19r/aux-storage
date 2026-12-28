use std::{
    future::Future,
    num::NonZeroUsize,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
};

use rusqlite::{Connection, TransactionBehavior};
use storage_common::{
    native_attempt_lifecycle::AttemptLifecycle,
    native_outcome::{NativeCommitError, classify_commit},
    writer_occupancy::{WriterHold, time_native_call},
};
use storage_types::{AttemptDeadline, AttemptPhase, NativeCallPhase, StorageError, StorageResult};

use super::{
    attempt::DurableWriteSlot,
    error::{commit_error, map_native_error},
    statements::NativeStatements,
};
use crate::{AttemptMode, ReadProtection, SqlQueryPage, SqlStatement};

pub(super) enum Statement {
    Query(SqlStatement, NonZeroUsize),
    QueryBatch(Vec<(SqlStatement, ReadProtection)>, NonZeroUsize),
    Execute(SqlStatement),
    ExecuteBatch(Vec<SqlStatement>),
}

pub(super) enum Reply {
    Page(StorageResult<SqlQueryPage>, bool),
    Pages(StorageResult<Vec<SqlQueryPage>>, bool),
    Count(StorageResult<u64>),
    Counts(StorageResult<Vec<u64>>),
}

#[derive(Default)]
enum Slot {
    #[default]
    Idle,
    Queued(Statement, Option<Waker>),
    Answered(Reply),
}

/// A mutable attempt can have only one statement outstanding. The worker
/// polls the operation and runs its statement on the same thread.
pub(super) struct Session {
    commands: Arc<Commands>,
}

pub(super) struct Commands {
    slot: Mutex<Slot>,
    writes: bool,
    fault_probe: Option<Arc<dyn crate::SqlFaultProbe>>,
}

impl Session {
    pub(super) fn open(
        mode: AttemptMode,
        fault_probe: Option<Arc<dyn crate::SqlFaultProbe>>,
    ) -> (Self, Arc<Commands>) {
        let commands = Arc::new(Commands {
            slot: Mutex::new(Slot::Idle),
            writes: mode != AttemptMode::ReadOnly,
            fault_probe,
        });
        (
            Self {
                commands: Arc::clone(&commands),
            },
            commands,
        )
    }

    pub(super) fn call(&mut self, statement: Statement) -> impl Future<Output = Reply> + '_ {
        *self.commands.slot() = Slot::Queued(statement, None);
        PendingStatement(self)
    }
}

struct PendingStatement<'a>(&'a mut Session);

impl Future for PendingStatement<'_> {
    type Output = Reply;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Reply> {
        let mut slot = self.0.commands.slot();
        if let Slot::Queued(_, waker) = &mut *slot {
            // A nested future may need its own wake to be polled again.
            *waker = Some(context.waker().clone());
            return Poll::Pending;
        }
        let Slot::Answered(reply) = std::mem::take(&mut *slot) else {
            unreachable!("SQLite statement polled after completion")
        };
        Poll::Ready(reply)
    }
}

impl Drop for PendingStatement<'_> {
    fn drop(&mut self) {
        // A cancelled call must leave neither runnable SQL nor a stale reply.
        let abandoned = std::mem::take(&mut *self.0.commands.slot());
        drop(abandoned);
    }
}

impl Commands {
    fn slot(&self) -> MutexGuard<'_, Slot> {
        self.slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn has_statement(&self) -> bool {
        matches!(*self.slot(), Slot::Queued(_, Some(_)))
    }

    fn run_next(&self, connection: &Connection, writer: Option<&WriterHold>) -> bool {
        let (statement, waker) = {
            let mut slot = self.slot();
            match std::mem::take(&mut *slot) {
                Slot::Queued(statement, Some(waker)) => (statement, waker),
                other => {
                    *slot = other;
                    return false;
                }
            }
        };
        let reply = time_native_call(writer, || {
            let native =
                NativeStatements::new(connection, self.writes, self.fault_probe.as_deref());
            match statement {
                Statement::Query(sql, limit) => {
                    Reply::Page(native.query(sql, limit), native.wrote())
                }
                Statement::QueryBatch(sql, limit) => {
                    Reply::Pages(native.query_batch(sql, limit), native.wrote())
                }
                Statement::Execute(sql) => Reply::Count(native.execute(sql)),
                Statement::ExecuteBatch(sql) => Reply::Counts(native.execute_batch(sql)),
            }
        });
        *self.slot() = Slot::Answered(reply);
        waker.wake();
        true
    }
}

/// Runs one attempt on its connection. Returns the native commit version at
/// its end when it commits nothing (read inside its transaction, after its
/// last read), and records the commit ticket of a registered writer right
/// after the native commit returns.
pub(super) fn execute_attempt<R>(
    connection: &mut Connection,
    (mode, deadline): (AttemptMode, AttemptDeadline),
    lifecycle: &AttemptLifecycle,
    operation: Pin<&mut dyn Future<Output = StorageResult<R>>>,
    commands: &Commands,
    durable_write: &DurableWriteSlot,
    writer: Option<&WriterHold>,
) -> (StorageResult<R>, Option<u64>) {
    let behavior = match mode {
        AttemptMode::ReadOnly => TransactionBehavior::Deferred,
        AttemptMode::ReadWrite | AttemptMode::ReadWriteItems => TransactionBehavior::Immediate,
    };
    // FIN-b: a BEGIN that waits on another process's lock ends by the deadline.
    let busy = match crate::backend::local_busy_wait(&deadline) {
        Ok(busy) => busy,
        Err(error) => return (Err(error), None),
    };
    if let Err(error) = connection.busy_timeout(busy) {
        return (Err(map_native_error(error, NativeCallPhase::Begin)), None);
    }
    let transaction =
        match time_native_call(writer, || connection.transaction_with_behavior(behavior)) {
            Ok(transaction) => transaction,
            Err(error) => {
                let error = map_native_error(error, NativeCallPhase::Begin);
                return (
                    Err(crate::backend::local_begin_failure(error, &deadline)),
                    None,
                );
            }
        };
    let outcome = poll_operation(operation, &transaction, commands, writer);
    // An attempt that commits nothing answers from what it read, also with a
    // data-dependent error after which a writer rolls back.
    let observed = match &outcome {
        Ok(Ok(_)) if durable_write.is_registered() => None,
        Ok(_) => super::durability::read_data_version(&transaction).ok(),
        Err(_) => None,
    };
    (
        time_native_call(writer, || {
            settle_transaction(
                transaction,
                outcome,
                (mode, deadline),
                lifecycle,
                durable_write,
            )
        }),
        observed,
    )
}

/// The writer must be waiting on its own statement when a poll returns
/// pending, unless the occupancy guard allows an explicit exemption.
fn poll_operation<R>(
    mut operation: Pin<&mut dyn Future<Output = StorageResult<R>>>,
    connection: &Connection,
    commands: &Commands,
    writer: Option<&WriterHold>,
) -> Result<StorageResult<R>, Box<dyn std::any::Any + Send>> {
    std::panic::catch_unwind(AssertUnwindSafe(|| {
        futures::executor::block_on(futures::future::poll_fn(|context| {
            loop {
                let operation = operation.as_mut();
                let result = match writer {
                    Some(writer) => {
                        writer
                            .occupancy()
                            .poll_write_operation(operation, context, || commands.has_statement())
                    }
                    None => operation.poll(context),
                };
                if result.is_ready() {
                    return result;
                }
                if !commands.run_next(connection, writer) {
                    return Poll::Pending;
                }
            }
        }))
    }))
}

fn settle_transaction<R>(
    transaction: rusqlite::Transaction<'_>,
    outcome: Result<StorageResult<R>, Box<dyn std::any::Any + Send>>,
    (mode, deadline): (AttemptMode, AttemptDeadline),
    lifecycle: &AttemptLifecycle,
    durable_write: &DurableWriteSlot,
) -> StorageResult<R> {
    match outcome {
        Ok(Ok(value)) => {
            // The one commit-submission point. Nothing separates it from COMMIT
            // on this worker. A refusal (deadline passed, or the task stopped
            // and abandoned the attempt) is a known abort. A read commits
            // nothing and keeps only the Settle deadline check.
            let ticket = if mode == AttemptMode::ReadOnly {
                deadline
                    .require_remaining(AttemptPhase::Settle)
                    .map(|()| None)
            } else {
                lifecycle.submit_commit(&deadline).map(Some)
            };
            let ticket = match ticket {
                Ok(ticket) => ticket,
                Err(error) => {
                    transaction.rollback().map_err(|_| {
                        StorageError::commit_unknown("SQLite rollback outcome is unknown")
                    })?;
                    return Err(error);
                }
            };
            // COMMIT through the open transaction, so that a busy answer can
            // be rolled back here: SQLite leaves the transaction open on
            // SQLITE_BUSY and wrote nothing.
            let committed = match transaction.execute_batch("COMMIT") {
                Ok(()) => Ok(()),
                Err(native) => match commit_error(&native) {
                    NativeCommitError::Conflict(cause) => match transaction.rollback() {
                        Ok(()) => Err(NativeCommitError::Conflict(cause)),
                        Err(_) => Err(NativeCommitError::Unproven {
                            reason: "SQLite busy commit was not rolled back",
                            cause: Some(cause),
                        }),
                    },
                    other => Err(other),
                },
            };
            match ticket {
                Some(ticket) => ticket.settle(committed),
                // A ReadOnly attempt cannot write, so its COMMIT failure is
                // known.
                None => committed.map_err(|error| classify_commit(false, error)),
            }?;
            durable_write.record_commit();
            Ok(value)
        }
        Ok(Err(error)) => {
            // Only the outer owner can commit. Failed-call admission is closed;
            // autocommit here proves native automatic rollback of this attempt.
            if matches!(
                error.attempt_kind(),
                Some(
                    storage_types::AttemptKind::Capacity
                        | storage_types::AttemptKind::TransactionBytes
                )
            ) && transaction.is_autocommit()
            {
                return Err(error);
            }
            transaction
                .rollback()
                .map_err(|_| StorageError::commit_unknown("SQLite rollback outcome is unknown"))?;
            Err(error)
        }
        Err(_) => {
            let _ = transaction.rollback();
            Err(StorageError::internal("SQLite operation panicked"))
        }
    }
}
