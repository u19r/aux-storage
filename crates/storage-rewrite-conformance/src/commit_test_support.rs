//! Pause or fail a write at the requested native commit boundary.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use storage_types::{
    AttemptDeadlines, AttemptMode, DEFAULT_COMMIT_GRACE_MS, DeadlineClass, StorageResult,
};

use super::test_support::TestStore;

/// A wait for a state gives up after this long (seconds).
pub const WAIT_SECONDS: u64 = 10;

/// The write budget of a test whose deadline passes in real time.
pub const WRITE_BUDGET: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    Idle,
    /// Hold the next commit before submission until released.
    HoldBeforeSubmit,
    /// Hold the next commit after its durable acknowledgement until released.
    HoldAfterAcknowledgement,
    /// Withhold the answer of the next submitted commit (an unknown outcome).
    FailAfterAcknowledgement,
}

/// Plans act on write attempts only: read attempts also pass the commit
/// boundaries, and the boundary's `AttemptMode` tells them apart.
pub struct CommitMarkProbe {
    plan: Mutex<Plan>,
    reached: tokio::sync::Notify,
    pub released: tokio::sync::Notify,
    /// Write attempts that reached the submission mark.
    marks: AtomicUsize,
    aborts: AtomicUsize,
}

impl Default for CommitMarkProbe {
    fn default() -> Self {
        Self {
            plan: Mutex::new(Plan::Idle),
            reached: tokio::sync::Notify::new(),
            released: tokio::sync::Notify::new(),
            marks: AtomicUsize::new(0),
            aborts: AtomicUsize::new(0),
        }
    }
}

impl CommitMarkProbe {
    /// Arms `plan` for the next write commit and clears the attempt counters.
    pub fn arm(&self, plan: Plan) {
        self.marks.store(0, Ordering::SeqCst);
        self.aborts.store(0, Ordering::SeqCst);
        *self.plan.lock().unwrap() = plan;
    }

    /// Write attempts that reached the submission mark since `arm`; a replay
    /// reaches it again.
    pub fn marks(&self) -> usize {
        self.marks.load(Ordering::SeqCst)
    }

    pub fn aborts(&self) -> usize {
        self.aborts.load(Ordering::SeqCst)
    }

    pub async fn wait_reached(&self) {
        tokio::time::timeout(Duration::from_secs(WAIT_SECONDS), self.reached.notified())
            .await
            .expect("the commit never reached the armed boundary");
    }

    fn at_boundary(
        &self,
        before_submit: bool,
        mode: AttemptMode,
    ) -> futures::future::BoxFuture<'_, StorageResult<()>> {
        if mode == AttemptMode::ReadOnly {
            return Box::pin(async { Ok(()) });
        }
        if before_submit {
            self.marks.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async move {
            let plan = {
                let mut plan = self.plan.lock().unwrap();
                let matches = match *plan {
                    Plan::Idle => false,
                    Plan::HoldBeforeSubmit => before_submit,
                    Plan::HoldAfterAcknowledgement | Plan::FailAfterAcknowledgement => {
                        !before_submit
                    }
                };
                if !matches {
                    return Ok(());
                }
                std::mem::replace(&mut *plan, Plan::Idle)
            };
            if plan == Plan::FailAfterAcknowledgement {
                return Err(storage_types::StorageError::internal(
                    "test: answer withheld after commit",
                ));
            }
            self.reached.notify_one();
            self.released.notified().await;
            Ok(())
        })
    }
}

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "turso"))]
impl sql_backend::SqlFaultProbe for CommitMarkProbe {
    fn fail(&self, _: sql_backend::SqlFaultCall<'_>) -> Option<storage_types::StorageError> {
        None
    }

    fn at_commit_boundary(
        &self,
        boundary: sql_backend::SqlCommitBoundary,
        mode: AttemptMode,
    ) -> futures::future::BoxFuture<'_, StorageResult<()>> {
        self.at_boundary(
            boundary == sql_backend::SqlCommitBoundary::BeforeCommit,
            mode,
        )
    }

    fn observe(&self, event: sql_backend::SqlNativeEvent) {
        if event == sql_backend::SqlNativeEvent::Rollback {
            self.aborts.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
impl kv_backend::KvFaultProbe for CommitMarkProbe {
    fn fail(&self, _: kv_backend::KvFaultCall) -> Option<storage_types::StorageError> {
        None
    }

    fn at_commit_boundary(
        &self,
        boundary: kv_backend::KvCommitBoundary,
        mode: AttemptMode,
    ) -> futures::future::BoxFuture<'_, StorageResult<()>> {
        self.at_boundary(boundary == kv_backend::KvCommitBoundary::BeforeCommit, mode)
    }

    fn observe(&self, event: kv_backend::KvNativeEvent) {
        if event == kv_backend::KvNativeEvent::Abort {
            self.aborts.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A store whose commits the returned probe can hold or fail.
pub async fn probed_store() -> (Arc<CommitMarkProbe>, TestStore) {
    probed_store_with_deadlines(None).await
}

/// As `probed_store`; a write attempt's deadline passes `write_budget` after
/// it starts, in real time (the attempt deadline is a Tokio instant, which
/// the test clock does not move). Other classes keep long budgets.
pub async fn probed_store_with_write_budget(
    write_budget: Duration,
) -> (Arc<CommitMarkProbe>, TestStore) {
    let mut budgets = [Duration::from_secs(120); DeadlineClass::COUNT];
    budgets[DeadlineClass::Write.index()] = write_budget;
    let deadlines =
        AttemptDeadlines::try_new(budgets, Duration::from_millis(DEFAULT_COMMIT_GRACE_MS)).unwrap();
    probed_store_with_deadlines(Some(deadlines)).await
}

async fn probed_store_with_deadlines(
    deadlines: Option<AttemptDeadlines>,
) -> (Arc<CommitMarkProbe>, TestStore) {
    let probe = Arc::new(CommitMarkProbe::default());
    let store = TestStore::new_with_native_probes_and_deadlines(
        #[cfg(any(feature = "sqlite", feature = "postgres", feature = "turso"))]
        probe.clone(),
        #[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
        probe.clone(),
        deadlines,
    )
    .await;
    (probe, store)
}
