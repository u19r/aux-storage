//! Observe native attempts and interrupt reads or commits in provider tests.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures::future::BoxFuture;
use storage_types::StorageResult;
use tokio::sync::Notify;

use super::test_support::TestStore;

/// Counts native attempts independently of the number of read waves, and can
/// fail or hold commits.
#[derive(Default)]
pub struct ClaimProbe {
    attempts: AtomicUsize,
    calls: AtomicUsize,
    /// Message point reads: SQL reads by `message_id`, KV batched gets.
    point_reads: AtomicUsize,
    /// Native transactions that reached their commit. `calls` counts SQL
    /// statements and KV read waves; KV staged writes are not round trips.
    commits: AtomicUsize,
    /// Delivery state rows written: SQL write statements on the state table;
    /// KV logical mutations / 2 (a state change deletes and puts one key).
    state_writes: AtomicUsize,
    /// SQL write statements on the payload table (W3S R1).
    payload_writes: AtomicUsize,
    /// KV logical mutations of all staged writes.
    mutations: AtomicUsize,
    pub fail_commits: AtomicBool,
    /// The next native read fails with a native conflict, as a FoundationDB
    /// read with a read version that is too old or in the future does.
    pub fail_next_read: AtomicBool,
    /// When set to `n + 1`, the write commit after `n` more of them fails with
    /// `NativeCapacityRejected` (finding 4); 0 is off.
    pub reject_capacity_after: AtomicUsize,
    /// This many next write commits fail with `NativeCapacityRejected`.
    pub reject_capacity_passes: AtomicUsize,
    pub hold_next_commit: AtomicBool,
    /// Fails one commit with a conflict, after any hold.
    pub fail_next_commit: AtomicBool,
    /// The next write commits, and its answer is lost.
    pub lose_next_answer: AtomicBool,
    pub held: Notify,
    pub release: Notify,
    /// Commits wait here until this many attempts reach their commit.
    pub commit_barrier: std::sync::Mutex<Option<Arc<tokio::sync::Barrier>>>,
}

impl ClaimProbe {
    pub fn reset(&self) {
        self.attempts.store(0, Ordering::SeqCst);
        self.calls.store(0, Ordering::SeqCst);
        self.point_reads.store(0, Ordering::SeqCst);
        self.commits.store(0, Ordering::SeqCst);
        self.state_writes.store(0, Ordering::SeqCst);
        self.payload_writes.store(0, Ordering::SeqCst);
        self.mutations.store(0, Ordering::SeqCst);
    }

    pub fn state_writes(&self) -> usize {
        self.state_writes.load(Ordering::SeqCst)
    }

    pub fn payload_writes(&self) -> usize {
        self.payload_writes.load(Ordering::SeqCst)
    }

    pub fn mutations(&self) -> usize {
        self.mutations.load(Ordering::SeqCst)
    }

    pub fn commits(&self) -> usize {
        self.commits.load(Ordering::SeqCst)
    }

    pub fn point_reads(&self) -> usize {
        self.point_reads.load(Ordering::SeqCst)
    }

    pub fn attempts(&self) -> usize {
        self.attempts.load(Ordering::SeqCst)
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn at_commit(&self, mode: storage_types::AttemptMode) -> StorageResult<()> {
        self.commits.fetch_add(1, Ordering::SeqCst);
        if self.fail_commits.load(Ordering::SeqCst) {
            return Err(storage_types::StorageEnum::Attempt(
                storage_types::AttemptFailure::Conflict(storage_types::ConflictCause::Logical(
                    "test conflict at commit",
                )),
            )
            .into());
        }
        let is_write = mode != storage_types::AttemptMode::ReadOnly;
        if is_write
            && self
                .reject_capacity_passes
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            return Err(storage_types::AttemptFailure::CAPACITY.into());
        }
        let countdown = self.reject_capacity_after.load(Ordering::SeqCst);
        if is_write && countdown > 0 {
            self.reject_capacity_after
                .store(countdown - 1, Ordering::SeqCst);
            if countdown == 1 {
                return Err(storage_types::AttemptFailure::CAPACITY.into());
            }
        }
        let barrier = self.commit_barrier.lock().unwrap().clone();
        if let Some(barrier) = barrier {
            tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                .await
                .map_err(|_| storage_types::StorageError::internal("commits did not overlap"))?;
        }
        if self.hold_next_commit.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            tokio::time::timeout(Duration::from_secs(20), self.release.notified())
                .await
                .map_err(|_| storage_types::StorageError::internal("held commit timed out"))?;
        }
        if self.fail_next_commit.swap(false, Ordering::SeqCst) {
            return Err(read_conflict());
        }
        Ok(())
    }
}

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "turso"))]
impl sql_backend::SqlFaultProbe for ClaimProbe {
    fn fail(&self, call: sql_backend::SqlFaultCall<'_>) -> Option<storage_types::StorageError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // The written table: `UPDATE t`, `INSERT INTO t`, `DELETE FROM t`.
        let target = match call.sql.split_whitespace().next() {
            Some("UPDATE") => call.sql.split_whitespace().nth(1),
            Some("INSERT" | "DELETE") => call.sql.split_whitespace().nth(2),
            _ => None,
        };
        if target.is_some_and(|table| table.contains("sys_pubsub_delivery_state")) {
            self.state_writes.fetch_add(1, Ordering::SeqCst);
        }
        if target.is_some_and(|table| table.contains("sys_pubsub_delivery_payload")) {
            self.payload_writes.fetch_add(1, Ordering::SeqCst);
        }
        if call.operation == sql_backend::SqlFaultOperation::Query
            && call.sql.starts_with("SELECT incarnation, message_id")
            && call.sql.contains("AND message_id =")
        {
            self.point_reads.fetch_add(1, Ordering::SeqCst);
        }
        if call.operation == sql_backend::SqlFaultOperation::Query
            && self.fail_next_read.swap(false, Ordering::SeqCst)
        {
            return Some(read_conflict());
        }
        None
    }

    fn observe(&self, event: sql_backend::SqlNativeEvent) {
        if matches!(event, sql_backend::SqlNativeEvent::Begin) {
            self.attempts.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn at_commit_boundary(
        &self,
        boundary: sql_backend::SqlCommitBoundary,
        mode: storage_types::AttemptMode,
    ) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move {
            if boundary == sql_backend::SqlCommitBoundary::BeforeCommit {
                self.at_commit(mode).await?;
            } else if mode != storage_types::AttemptMode::ReadOnly
                && self.lose_next_answer.swap(false, Ordering::SeqCst)
            {
                return Err(storage_types::StorageError::commit_unknown(
                    "test answer lost",
                ));
            }
            Ok(())
        })
    }
}

#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
impl kv_backend::KvFaultProbe for ClaimProbe {
    fn fail(&self, call: kv_backend::KvFaultCall) -> Option<storage_types::StorageError> {
        // A staged mutation is local until the commit; only reads are
        // sequential round trips (waves).
        if !matches!(
            call.operation,
            kv_backend::KvFaultOperation::Stage | kv_backend::KvFaultOperation::StageVersionstamped
        ) {
            self.calls.fetch_add(1, Ordering::SeqCst);
        } else {
            self.mutations.fetch_add(call.mutations, Ordering::SeqCst);
            self.state_writes
                .fetch_add(call.mutations / 2, Ordering::SeqCst);
        }
        if call.operation == kv_backend::KvFaultOperation::GetBatch {
            self.point_reads.fetch_add(1, Ordering::SeqCst);
        }
        if !matches!(
            call.operation,
            kv_backend::KvFaultOperation::Stage | kv_backend::KvFaultOperation::StageVersionstamped
        ) && self.fail_next_read.swap(false, Ordering::SeqCst)
        {
            return Some(read_conflict());
        }
        None
    }

    fn observe(&self, event: kv_backend::KvNativeEvent) {
        if matches!(event, kv_backend::KvNativeEvent::Begin) {
            self.attempts.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn at_commit_boundary(
        &self,
        boundary: kv_backend::KvCommitBoundary,
        mode: storage_types::AttemptMode,
    ) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move {
            if boundary == kv_backend::KvCommitBoundary::BeforeCommit {
                self.at_commit(mode).await?;
            } else if mode != storage_types::AttemptMode::ReadOnly
                && self.lose_next_answer.swap(false, Ordering::SeqCst)
            {
                return Err(storage_types::StorageError::commit_unknown(
                    "test answer lost",
                ));
            }
            Ok(())
        })
    }
}

fn read_conflict() -> storage_types::StorageError {
    storage_types::StorageEnum::Attempt(storage_types::AttemptFailure::Conflict(
        storage_types::ConflictCause::Logical("test conflict at a native read"),
    ))
    .into()
}

pub async fn probed_store() -> (TestStore, Arc<ClaimProbe>) {
    let probe = Arc::new(ClaimProbe::default());
    let store = TestStore::new_with_native_probes(
        #[cfg(any(feature = "sqlite", feature = "postgres", feature = "turso"))]
        probe.clone(),
        #[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
        probe.clone(),
    )
    .await;
    (store, probe)
}
