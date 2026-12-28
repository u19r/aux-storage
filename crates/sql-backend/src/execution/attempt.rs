use std::{future::Future, num::NonZeroUsize};

use bytes::Bytes;
use execution_provider::execution_port::{
    ExecutionAttempt, ExecutionPort, ExecutionRead, ExecutionWrites, ReadWave, WaveObservation,
};
use futures::future::BoxFuture;
use storage_types::{AttemptRequest, ReadProtection, ReadVersion, StorageError, StorageResult};

use super::{postgres_locks::Owners, sql_statements};
use crate::{SqlAttempt, SqlBackend, SqlEngine, SqlStatement, SqlStore, SqlValue};

pub struct SqlExecutionAttempt<'a, A> {
    native: &'a mut A,
    writes: ExecutionWrites,
    engine: SqlEngine,
    postgres_locks: Option<std::collections::BTreeSet<i64>>,
}
impl<A: SqlAttempt> ExecutionAttempt for SqlExecutionAttempt<'_, A> {
    fn stage_fence(
        &mut self,
        _: execution_provider::namespace::NamespaceId,
        _: execution_provider::execution_id::ExecutionId,
    ) -> StorageResult<()> {
        Err(StorageError::internal(
            "SQL execution attempts require an execution record read",
        ))
    }
    async fn load_wave(&mut self, wave: &ReadWave) -> StorageResult<WaveObservation> {
        if wave.len() > execution_provider::constants::MAX_WAVE_REQUESTS {
            return Err(StorageError::internal(
                "execution read wave exceeds physical limit",
            ));
        }
        if !self.writes.is_empty() {
            return Err(StorageError::internal(
                "execution reads after staged writes",
            ));
        }
        if let Some(held) = self.postgres_locks.as_mut() {
            Owners::reads(wave).lock(self.native, held).await?;
        }
        let statements = wave
            .iter()
            .map(|read| {
                let protection = match read {
                    ExecutionRead::PromiseWaiters(_, _, protection)
                    | ExecutionRead::Subscribers(_, protection)
                    | ExecutionRead::Record(_, protection)
                    | ExecutionRead::Services(_, protection)
                    | ExecutionRead::Rules(_, protection)
                    | ExecutionRead::Inbound(_, _, protection)
                    | ExecutionRead::Ready { protection, .. }
                    | ExecutionRead::Timers { protection, .. } => *protection,
                    ExecutionRead::Caller(_)
                    | ExecutionRead::Heartbeats
                    | ExecutionRead::ObjectWaiters(_)
                    | ExecutionRead::WaitingHead(_) => ReadProtection::Conflict,
                    _ => ReadProtection::Snapshot,
                };
                let protection = if self.postgres_locks.is_some()
                    && matches!(
                        read,
                        ExecutionRead::Record(
                            execution_provider::execution_port::ExecutionKey::Ready(..)
                                | execution_provider::execution_port::ExecutionKey::Timer { .. },
                            _
                        )
                    ) {
                    ReadProtection::Claim
                } else {
                    protection
                };
                (sql_statements::read(self.engine, read), protection)
            })
            .collect();
        let pages = self
            .native
            .query_batch_protected(statements, NonZeroUsize::MAX)
            .await?;
        if pages.len() != wave.len() {
            return Err(StorageError::internal(
                "execution read wave result count differs",
            ));
        }
        let mut observations = Vec::with_capacity(pages.len());
        for (read, page) in wave.iter().zip(pages) {
            if matches!(
                read,
                ExecutionRead::Endpoints(_) | ExecutionRead::Services(..)
            ) && page.rows.len()
                > execution_provider::constants::MAX_ENDPOINTS_PER_NAMESPACE as usize
            {
                return Err(StorageError::internal(
                    "execution catalog list exceeds physical limit",
                ));
            }
            if page.more {
                return Err(StorageError::internal(
                    "execution catalog read was truncated",
                ));
            }
            if matches!(read, ExecutionRead::Heartbeats | ExecutionRead::ShardLeases) {
                let mut values = Vec::new();
                for row in page.rows {
                    let [key, SqlValue::Blob(value)] = row.into_columns::<2, _>(|| {
                        StorageError::internal("membership row width differs")
                    })?
                    else {
                        return Err(StorageError::internal("membership value is not bytes"));
                    };
                    let mut key = match (read, key) {
                        (ExecutionRead::Heartbeats, SqlValue::Blob(node))
                            if node.len() == 10 && value.len() == 8 =>
                        {
                            node
                        }
                        (ExecutionRead::ShardLeases, SqlValue::Integer(shard))
                            if value.len() == 26 =>
                        {
                            vec![u8::try_from(shard).map_err(|_| {
                                StorageError::internal("membership shard exceeds range")
                            })?]
                        }
                        _ => return Err(StorageError::internal("membership row types differ")),
                    };
                    key.extend_from_slice(&value);
                    values.push(Bytes::from(key));
                }
                observations.push(values);
                continue;
            }
            if matches!(read, ExecutionRead::PromiseWaiters(..)) {
                let mut values = Vec::new();
                for row in page.rows {
                    let [
                        SqlValue::Blob(mut caller),
                        SqlValue::Integer(index),
                        SqlValue::Blob(value),
                    ] = row.into_columns::<3, _>(|| {
                        StorageError::internal("promise waiter row width differs")
                    })?
                    else {
                        return Err(StorageError::internal("promise waiter row types differ"));
                    };
                    if caller.len() != 24 {
                        return Err(StorageError::internal(
                            "promise waiter caller width differs",
                        ));
                    }
                    caller.extend_from_slice(
                        &u32::try_from(index)
                            .map_err(|_| {
                                StorageError::internal("promise waiter index exceeds range")
                            })?
                            .to_be_bytes(),
                    );
                    if value.len() != 8 {
                        return Err(StorageError::internal("promise waiter value width differs"));
                    }
                    caller.extend_from_slice(&value);
                    values.push(Bytes::from(caller));
                }
                observations.push(values);
                continue;
            }
            if matches!(read, ExecutionRead::ObjectWaiters(_)) {
                let mut values = Vec::new();
                for row in page.rows {
                    let [
                        SqlValue::Blob(mut waiter),
                        SqlValue::Integer(index),
                        SqlValue::Blob(generation),
                        SqlValue::Blob(name),
                    ] = row.into_columns::<4, _>(|| {
                        StorageError::internal("object waiter row width differs")
                    })?
                    else {
                        return Err(StorageError::internal("object waiter row types differ"));
                    };
                    if waiter.len() != 24 || generation.len() != 8 {
                        return Err(StorageError::internal("object waiter value width differs"));
                    }
                    let index = u32::try_from(index)
                        .map_err(|_| StorageError::internal("object waiter index exceeds range"))?;
                    waiter.extend_from_slice(&index.to_be_bytes());
                    waiter.extend_from_slice(&generation);
                    waiter.extend_from_slice(&name);
                    values.push(Bytes::from(waiter));
                }
                observations.push(values);
                continue;
            }
            if matches!(read, ExecutionRead::Subscribers(..)) {
                let mut values = Vec::new();
                for row in page.rows {
                    let [
                        SqlValue::Blob(caller),
                        SqlValue::Integer(index),
                        SqlValue::Blob(value),
                    ] = row.into_columns::<3, _>(|| {
                        StorageError::internal("subscriber row width differs")
                    })?
                    else {
                        return Err(StorageError::internal("subscriber row types differ"));
                    };
                    if caller.len() != 24 || value.len() != 9 {
                        return Err(StorageError::internal("subscriber row width differs"));
                    }
                    let index = u32::try_from(index).map_err(|_| {
                        StorageError::internal("subscriber completion index exceeds range")
                    })?;
                    let mut entry = caller;
                    entry.extend_from_slice(&index.to_be_bytes());
                    entry.extend_from_slice(&value);
                    values.push(Bytes::from(entry));
                }
                observations.push(values);
                continue;
            }
            if matches!(read, ExecutionRead::InboundHead(..)) {
                let mut values = Vec::new();
                for row in page.rows {
                    let [SqlValue::Blob(stamp)] = row.into_columns::<1, _>(|| {
                        StorageError::internal("inbound head width differs")
                    })?
                    else {
                        return Err(StorageError::internal("inbound head is not bytes"));
                    };
                    values.push(Bytes::from(stamp));
                }
                observations.push(values);
                continue;
            }
            if matches!(
                read,
                ExecutionRead::Hints { .. } | ExecutionRead::Timers { .. }
            ) {
                let mut values = Vec::new();
                for row in page.rows {
                    if matches!(read, ExecutionRead::Hints { .. }) {
                        let [SqlValue::Integer(ns)] = row.into_columns::<1, _>(|| {
                            StorageError::internal("hint row width differs")
                        })?
                        else {
                            return Err(StorageError::internal("hint namespace is not integer"));
                        };
                        let ns = u32::try_from(ns)
                            .map_err(|_| StorageError::internal("hint namespace exceeds range"))?;
                        values.push(Bytes::copy_from_slice(&ns.to_be_bytes()));
                    } else {
                        let [
                            SqlValue::Blob(due),
                            SqlValue::Blob(id),
                            SqlValue::Integer(kind),
                            SqlValue::Integer(index),
                            SqlValue::Blob(generation),
                            SqlValue::Blob(value),
                        ] = row.into_columns::<6, _>(|| {
                            StorageError::internal("timer row width differs")
                        })?
                        else {
                            return Err(StorageError::internal("timer row types differ"));
                        };
                        if due.len() != 8 || id.len() != 24 || generation.len() != 8 {
                            return Err(StorageError::internal("timer key width differs"));
                        }
                        let mut entry = due;
                        entry.extend_from_slice(&id);
                        entry.push(
                            u8::try_from(kind)
                                .map_err(|_| StorageError::internal("timer kind exceeds range"))?,
                        );
                        entry.extend_from_slice(
                            &u32::try_from(index)
                                .map_err(|_| StorageError::internal("timer index exceeds range"))?
                                .to_be_bytes(),
                        );
                        entry.extend_from_slice(&generation);
                        entry.extend_from_slice(&value);
                        values.push(Bytes::from(entry));
                    }
                }
                observations.push(values);
                continue;
            }
            if matches!(
                read,
                ExecutionRead::ObjectState(_)
                    | ExecutionRead::StateKeys(_)
                    | ExecutionRead::WaitingHead(_)
                    | ExecutionRead::ReadyHead(..)
                    | ExecutionRead::Ready { .. }
                    | ExecutionRead::Inbound(..)
            ) {
                let mut values = Vec::new();
                let mut bytes = 0usize;
                for row in page.rows {
                    if matches!(read, ExecutionRead::StateKeys(_)) {
                        let [SqlValue::Blob(name)] = row.into_columns::<1, _>(|| {
                            StorageError::internal("state key row width differs")
                        })?
                        else {
                            return Err(StorageError::internal("state key is not bytes"));
                        };
                        values.push(Bytes::from(name));
                        continue;
                    }
                    let [SqlValue::Blob(name), SqlValue::Blob(value)] =
                        row.into_columns::<2, _>(|| {
                            StorageError::internal("execution range row width differs")
                        })?
                    else {
                        return Err(StorageError::internal("execution range contains non-bytes"));
                    };
                    if matches!(
                        read,
                        ExecutionRead::WaitingHead(_)
                            | ExecutionRead::ReadyHead(..)
                            | ExecutionRead::Ready { .. }
                            | ExecutionRead::Inbound(..)
                    ) {
                        if name.len() != 12 {
                            return Err(StorageError::internal("waiting stamp width differs"));
                        }
                        if matches!(read, ExecutionRead::Inbound(..)) {
                            values.push(Bytes::from(name));
                            values.push(Bytes::from(value));
                        } else {
                            let mut entry = name;
                            entry.extend_from_slice(&value);
                            values.push(Bytes::from(entry));
                        }
                    } else {
                        bytes = bytes.saturating_add(name.len()).saturating_add(value.len());
                        if bytes > execution_provider::constants::EAGER_STATE_BYTES {
                            values.push(Bytes::new());
                            break;
                        }
                        values.push(Bytes::from(name));
                        values.push(Bytes::from(value));
                    }
                }
                observations.push(values);
                continue;
            }
            let mut values = Vec::with_capacity(page.rows.len());
            for row in page.rows {
                match row.into_columns::<1, _>(|| {
                    StorageError::internal("execution catalog row width differs")
                })? {
                    [SqlValue::Blob(value)] => values.push(Bytes::from(value)),
                    _ => {
                        return Err(StorageError::internal(
                            "execution catalog value is not bytes",
                        ));
                    }
                }
            }
            observations.push(values);
        }
        Ok(WaveObservation(observations))
    }
    fn stage_writes(&mut self, writes: ExecutionWrites) -> StorageResult<()> {
        use execution_provider::execution_port::{ExecutionPart, ExecutionWrite};
        self.writes
            .extend(writes.into_iter().map(|write| match write {
                ExecutionWrite::RunningProgress(address, value) => {
                    ExecutionWrite::Put(address.key(ExecutionPart::Record), value)
                }
                other => other,
            }));
        Ok(())
    }
    fn native_read_version(
        &self,
    ) -> impl Future<Output = StorageResult<Option<ReadVersion>>> + Send {
        std::future::ready(Ok(None))
    }
}
impl<B: SqlBackend + 'static> ExecutionPort for SqlStore<B> {
    fn wake_board(&self) -> Option<std::sync::Arc<storage_common::wake::WakeBoard>> {
        self.execution_wake.clone()
    }
    type Attempt<'native>
        = SqlExecutionAttempt<'native, B::Attempt>
    where Self: 'native;
    async fn with_attempt<R, F>(&self, request: AttemptRequest, step: F) -> StorageResult<R>
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        self.with_committed_attempt(request, step)
            .await
            .map(|(result, _)| result)
    }
    fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let backend = std::sync::Arc::clone(&self.backend);
        let engine = backend.engine();
        let staged = storage_common::wake::StagedWakes::default();
        let body_staged = staged.clone();
        let board = self.execution_wake.clone();
        let mut native_request = request;
        let postgres_write =
            engine == SqlEngine::Postgres && request.mode != storage_types::AttemptMode::ReadOnly;
        if postgres_write {
            // The driver maps row-protected writes to READ COMMITTED.
            native_request.mode = storage_types::AttemptMode::ReadWriteItems;
        }
        let operation = async move {
            backend.with_attempt(native_request, move |native| {
            Box::pin(async move {
                let mut attempt = SqlExecutionAttempt { native, writes: Vec::new(), engine, postgres_locks: postgres_write.then(Default::default) };
                let result = step(&mut attempt).await?;
                let stamp = if attempt.writes.iter().any(sql_statements::has_pending) {
                    let page = attempt.native.query(sql_statements::next_sequence(engine), ReadProtection::Snapshot, NonZeroUsize::MIN.saturating_add(63)).await?;
                    let row = page.rows.into_iter().next().ok_or_else(|| StorageError::internal("missing execution sequence"))?;
                    let [SqlValue::Integer(sequence)] = row.into_columns::<1, _>(|| StorageError::internal("execution sequence width differs"))? else { return Err(StorageError::internal("execution sequence is not an integer")); };
                    if sequence <= 0 { return Err(StorageError::internal("execution sequence exhausted")); }
                    if engine != SqlEngine::Postgres {
                        attempt.native.execute(SqlStatement::new("DELETE FROM execution_sequence", vec![])).await?;
                        attempt.native.execute(sql_statements::store_sequence(engine, sequence)).await?;
                    }
                    let mut stamp = [0; 10]; stamp[..8].copy_from_slice(&(sequence as u64).to_be_bytes()); Some(stamp)
                } else { None };
                if let Some(stamp) = stamp {
                    let mut ordinal = 0u16;
                    let mut ready_order = 0u16;
                    for write in &mut attempt.writes {
                        let inbound = matches!(write, execution_provider::execution_port::ExecutionWrite::Put(execution_provider::execution_port::ExecutionKey::Inbound(_, _, None), _));
                        sql_statements::lower_pending(write, stamp);
                        if let execution_provider::execution_port::ExecutionWrite::Put(execution_provider::execution_port::ExecutionKey::Ready(_, _, Some(order)), _) = write {
                            order[10..].copy_from_slice(&ready_order.to_be_bytes());
                            ready_order = ready_order.checked_add(1).ok_or_else(|| StorageError::internal("ready ordinal exhausted"))?;
                        }
                        if inbound {
                            if let execution_provider::execution_port::ExecutionWrite::Put(execution_provider::execution_port::ExecutionKey::Inbound(_, _, Some(order)), _) = write { order[10..].copy_from_slice(&ordinal.to_be_bytes()); }
                            ordinal = ordinal.checked_add(1).ok_or_else(|| StorageError::internal("inbound ordinal exhausted"))?;
                        }
                    }
                }
                let mut slots = storage_common::wake::WakeSlots::default();
                attempt.writes.retain(|write| {
                    if let execution_provider::execution_port::ExecutionWrite::TouchWake(slot) = write { slots.insert(*slot); false } else { true }
                });
                body_staged.store(slots.take());
                if let Some(held) = attempt.postgres_locks.as_mut() {
                    Owners::writes(&attempt.writes).lock(attempt.native, held).await?;
                }
                let statements = attempt.writes.into_iter().flat_map(|write| {
                    if let execution_provider::execution_port::ExecutionWrite::ClearNamespace(ns) = &write {
                        sql_statements::clear_namespace(engine, *ns)
                    } else if let execution_provider::execution_port::ExecutionWrite::ClearObject(address) = &write {
                        sql_statements::clear_object(engine, address)
                    } else if let execution_provider::execution_port::ExecutionWrite::ClearInvocation(ns, id) = write {
                        ["execution_record", "execution_output", "execution_waiting_stamp", "execution_journal", "execution_inbound", "execution_subscriber"].into_iter().map(|table| SqlStatement::new(format!("DELETE FROM {table} WHERE namespace_id = {} AND execution_id = {}", engine.placeholder(1), engine.placeholder(2)), vec![SqlValue::Integer(i64::from(ns.0)), SqlValue::Blob(id.to_bytes().to_vec())])).collect::<Vec<_>>()
                    } else { vec![sql_statements::write(engine, write)] }
                }).collect::<Vec<_>>();
                if !statements.is_empty() { attempt.native.execute_batch(statements).await?; }
                Ok((result, storage_types::NativeCommit { version: None, read_version: None, versionstamp: stamp }))
            })
        }).await
        };
        self.admission.settle(
            request,
            staged.publish_after(
                board,
                true,
                |_| StorageError::internal("execution attempt task was cancelled"),
                operation,
            ),
        )
    }
}
