//! Schedule the competing operation at a real transaction boundary. A
//! single-writer store must first roll back or the competitor would deadlock.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use execution_provider::execution_port::ExecutionPort;
use futures::future::BoxFuture;
use storage_types::{
    AttemptDeadlineSource, AttemptDeadlines, AttemptMode, AttemptRequest, Clock, NativeCommit,
    ReadVersionPolicy, StorageError, StorageResult, TimestampMillis,
};

#[derive(Clone, Copy)]
pub(crate) enum Writers {
    Serialized,
    #[cfg(any(feature = "foundationdb", feature = "postgres"))]
    Concurrent,
}

enum Boundary {
    Race(BoxFuture<'static, ()>),
    LostReply,
    UnknownAborted,
}

pub(crate) struct Interleaved<P> {
    inner: Arc<P>,
    writers: Writers,
    next: Mutex<Option<Boundary>>,
    next_read: Mutex<Option<BoxFuture<'static, ()>>>,
    next_unknown: Mutex<Option<BoxFuture<'static, ()>>>,
    commits: AtomicUsize,
}

impl<P> Interleaved<P> {
    pub(crate) fn new(inner: Arc<P>, writers: Writers) -> Arc<Self> {
        Arc::new(Self {
            inner,
            writers,
            next: Mutex::default(),
            next_read: Mutex::default(),
            next_unknown: Mutex::default(),
            commits: AtomicUsize::new(0),
        })
    }

    pub(crate) fn committed_writes(&self) -> usize {
        self.commits.load(Ordering::SeqCst)
    }

    fn arm(&self, boundary: Boundary) {
        assert!(
            self.next.lock().unwrap().replace(boundary).is_none(),
            "previous write was never attempted"
        );
    }

    pub(crate) fn before_commit(&self, competitor: impl Future<Output = ()> + Send + 'static) {
        self.arm(Boundary::Race(Box::pin(competitor)));
    }

    /// Runs after the next read-only attempt has observed its rows and before
    /// the caller receives them.
    pub(crate) fn after_read(&self, competitor: impl Future<Output = ()> + Send + 'static) {
        let next = Box::pin(competitor);
        assert!(
            self.next_read.lock().unwrap().replace(next).is_none(),
            "previous read was never attempted"
        );
    }

    pub(crate) fn lose_reply(&self) {
        self.arm(Boundary::LostReply);
    }
    /// Runs after the armed lost reply commits and before the caller learns
    /// that its outcome is unknown.
    pub(crate) fn after_unknown(&self, competitor: impl Future<Output = ()> + Send + 'static) {
        *self.next_unknown.lock().unwrap() = Some(Box::pin(competitor));
    }
    pub(crate) fn unknown_before_commit(&self) {
        self.arm(Boundary::UnknownAborted);
    }
}

impl<P: ExecutionPort> Clock for Interleaved<P> {
    fn now(&self) -> TimestampMillis {
        self.inner.now()
    }
    fn sleep(&self, duration: std::time::Duration) -> BoxFuture<'_, StorageResult<()>> {
        self.inner.sleep(duration)
    }
}
impl<P: ExecutionPort> AttemptDeadlineSource for Interleaved<P> {
    fn attempt_deadlines(&self) -> AttemptDeadlines {
        self.inner.attempt_deadlines()
    }
}

impl<P: ExecutionPort + 'static> ExecutionPort for Interleaved<P> {
    type Attempt<'native> = P::Attempt<'native>;
    fn ordinary_write_read_version_policy(&self) -> ReadVersionPolicy {
        self.inner.ordinary_write_read_version_policy()
    }
    fn wake_board(&self) -> Option<Arc<storage_common::wake::WakeBoard>> {
        self.inner.wake_board()
    }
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

    async fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> StorageResult<(R, NativeCommit)>
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let writes = !matches!(request.mode, AttemptMode::ReadOnly);
        let boundary = if !writes {
            None
        } else {
            self.next.lock().unwrap().take()
        };
        let result = match boundary {
            None => self.inner.with_committed_attempt(request, step).await,
            Some(Boundary::LostReply) => {
                self.inner.with_committed_attempt(request, step).await?;
                let next = self.next_unknown.lock().unwrap().take();
                if let Some(competitor) = next {
                    competitor.await;
                }
                Err(StorageError::commit_unknown("lost committed reply"))
            }
            Some(Boundary::UnknownAborted) => {
                self.inner
                    .with_committed_attempt(request, move |attempt| {
                        Box::pin(async move {
                            step(attempt).await?;
                            Err(StorageError::commit_unknown("lost aborted reply"))
                        })
                    })
                    .await
            }
            Some(Boundary::Race(compete)) if !matches!(self.writers, Writers::Serialized) => {
                self.inner
                    .with_committed_attempt(request, move |attempt| {
                        Box::pin(async move {
                            let result = step(attempt).await?;
                            compete.await;
                            Ok(result)
                        })
                    })
                    .await
            }
            Some(Boundary::Race(compete)) => {
                let aborted = self
                    .inner
                    .with_committed_attempt(request, move |attempt| {
                        Box::pin(async move {
                            step(attempt).await?;
                            Err(StorageError::logical_conflict("model writer wins"))
                        })
                    })
                    .await;
                compete.await;
                aborted
            }
        };
        let after_read = if writes {
            None
        } else {
            self.next_read.lock().unwrap().take()
        };
        if let Some(competitor) = after_read {
            competitor.await;
        }
        if writes && result.is_ok() {
            self.commits.fetch_add(1, Ordering::SeqCst);
        }
        result
    }
}
