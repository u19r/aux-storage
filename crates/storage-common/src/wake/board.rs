//! Process-wide change hints for registered waiters. A wake carries no data.

use std::{
    future::Future,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
};

use storage_types::{StorageError, StorageResult, WakeFamily};
use tokio::sync::{Notify, watch};

use super::WakeSlot;

/// Local slots staged by the body and delivered after its native outcome.
#[derive(Clone, Default)]
pub struct StagedWakes(Arc<Mutex<Vec<WakeSlot>>>);

impl StagedWakes {
    pub fn store(&self, slots: Vec<WakeSlot>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = slots;
    }

    pub async fn publish_after<R: Send + 'static>(
        self,
        board: Option<Arc<WakeBoard>>,
        detach: bool,
        cancelled: impl FnOnce(tokio::task::JoinError) -> StorageError + Send,
        attempt: impl Future<Output = StorageResult<R>> + Send + 'static,
    ) -> StorageResult<R> {
        let Some(board) = board else {
            return attempt.await;
        };
        let run = async move {
            let outcome = attempt.await;
            if outcome
                .as_ref()
                .err()
                .is_none_or(|error| error.is_commit_unknown())
            {
                let slots =
                    std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
                board.committed(&slots);
            }
            outcome
        };
        if detach && let Ok(handle) = tokio::runtime::Handle::try_current() {
            return match handle.spawn(run).await {
                Ok(outcome) => outcome,
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(error) => Err(cancelled(error)),
            };
        }
        run.await
    }
}

/// The slots that one native attempt staged, each once.
#[derive(Debug, Default)]
pub struct WakeSlots(Vec<WakeSlot>);

impl WakeSlots {
    /// False when this attempt already staged `slot`.
    pub fn insert(&mut self, slot: WakeSlot) -> bool {
        if self.0.contains(&slot) {
            return false;
        }
        self.0.push(slot);
        true
    }

    #[must_use]
    pub fn as_slice(&self) -> &[WakeSlot] {
        &self.0
    }

    pub fn take(&mut self) -> Vec<WakeSlot> {
        std::mem::take(&mut self.0)
    }
}

/// What this process knows about one slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WakeMark {
    /// Advanced by every reported change, by covering, and by uncovering.
    pub generation: u64,
    source: Option<WakeSource>,
}

impl WakeMark {
    #[must_use]
    pub const fn covered(self) -> bool {
        self.source.is_some()
    }

    #[must_use]
    pub const fn watched(self) -> bool {
        matches!(self.source, Some(WakeSource::Watch))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WakeSource {
    Local,
    Notifications,
    Watch,
}

pub struct WakeBoard {
    family: WakeFamily,
    source: WakeSource,
    marks: Box<[watch::Sender<WakeMark>]>,
    interest: Box<[AtomicU32]>,
    interest_changed: Notify,
    pending: Box<[AtomicBool]>,
    pending_added: Notify,
    closed: AtomicBool,
    closing: Notify,
}

impl WakeBoard {
    /// True when this board itself must be told of every commit: a local
    /// board, or a feed board whose notifier forwards committed slots.
    /// A store with such a board publishes after the commit even when the
    /// caller is gone or the commit outcome is unknown.
    pub fn records_commits(&self) -> bool {
        self.source != WakeSource::Watch
    }

    /// Execution workers can join or leave between heartbeat samples. A
    /// local board alone cannot establish remote coverage for them.
    #[must_use]
    pub fn local(family: WakeFamily) -> Arc<Self> {
        Self::new(family, WakeSource::Local)
    }

    #[must_use]
    pub fn notifications(family: WakeFamily) -> Arc<Self> {
        Self::new(family, WakeSource::Notifications)
    }

    #[must_use]
    pub fn watches(family: WakeFamily) -> Arc<Self> {
        Self::new(family, WakeSource::Watch)
    }

    fn new(family: WakeFamily, source: WakeSource) -> Arc<Self> {
        let slots = usize::from(family.slots());
        Arc::new(Self {
            family,
            source,
            marks: (0..slots)
                .map(|_| {
                    watch::Sender::new(WakeMark {
                        generation: 0,
                        source: (source == WakeSource::Local && family == WakeFamily::Queue)
                            .then_some(source),
                    })
                })
                .collect(),
            interest: (0..slots).map(|_| AtomicU32::new(0)).collect(),
            interest_changed: Notify::new(),
            pending: (0..slots).map(|_| AtomicBool::new(false)).collect(),
            pending_added: Notify::new(),
            closed: AtomicBool::new(false),
            closing: Notify::new(),
        })
    }

    #[must_use]
    pub fn family(&self) -> WakeFamily {
        self.family
    }

    fn position(&self, slot: WakeSlot) -> usize {
        assert_eq!(
            slot.family(),
            self.family,
            "slot belongs to a different wake board"
        );
        usize::from(slot.index())
    }

    #[must_use]
    pub fn mark(&self, slot: WakeSlot) -> WakeMark {
        *self.marks[self.position(slot)].borrow()
    }

    #[must_use]
    pub fn subscribe(&self, slot: WakeSlot) -> watch::Receiver<WakeMark> {
        self.marks[self.position(slot)].subscribe()
    }

    /// A waiter in this process; dropping the guard ends it.
    #[must_use]
    pub fn register(self: &Arc<Self>, slot: WakeSlot) -> WakeInterest {
        if self.interest[self.position(slot)].fetch_add(1, Ordering::AcqRel) == 0 {
            self.interest_changed.notify_one();
        }
        WakeInterest {
            board: Arc::clone(self),
            slot,
        }
    }

    #[must_use]
    pub fn has_interest(&self, slot: WakeSlot) -> bool {
        self.interest[self.position(slot)].load(Ordering::Acquire) > 0
    }

    #[must_use]
    pub fn interested_slots(&self) -> Vec<WakeSlot> {
        WakeSlot::all(self.family)
            .filter(|slot| self.has_interest(*slot))
            .collect()
    }

    /// One permit covers all changes since the last scan of interested slots.
    pub async fn interest_changed(&self) {
        self.interest_changed.notified().await;
    }

    /// The store committed writes that staged `slots`. Called by the store
    /// after its native commit returned Ok, never before.
    pub fn committed(&self, slots: &[WakeSlot]) {
        match self.source {
            WakeSource::Local => slots.iter().for_each(|slot| self.advance(*slot)),
            WakeSource::Notifications => {
                for slot in slots {
                    self.pending[self.position(*slot)].store(true, Ordering::Release);
                }
                if !slots.is_empty() {
                    self.pending_added.notify_one();
                }
            }
            WakeSource::Watch => {}
        }
    }

    /// Committed slots not yet forwarded, each once, in slot order.
    #[must_use]
    pub fn take_committed(&self) -> Vec<WakeSlot> {
        WakeSlot::all(self.family)
            .filter(|slot| self.pending[self.position(*slot)].swap(false, Ordering::AcqRel))
            .collect()
    }

    pub async fn commits_pending(&self) {
        self.pending_added.notified().await;
    }

    pub fn advance(&self, slot: WakeSlot) {
        self.marks[self.position(slot)]
            .send_modify(|mark| mark.generation = mark.generation.wrapping_add(1));
    }

    /// Covering always advances: changes before the cover were not watched.
    pub fn cover(&self, slot: WakeSlot) {
        self.set_covered(slot, true);
    }

    pub fn uncover(&self, slot: WakeSlot) {
        self.set_covered(slot, false);
    }

    pub fn cover_all(&self) {
        WakeSlot::all(self.family).for_each(|slot| self.cover(slot));
    }

    pub fn uncover_all(&self) {
        WakeSlot::all(self.family).for_each(|slot| self.uncover(slot));
    }

    fn set_covered(&self, slot: WakeSlot, covered: bool) {
        self.marks[self.position(slot)].send_if_modified(|mark| {
            if mark.covered() == covered {
                return false;
            }
            mark.source = covered.then_some(self.source);
            mark.generation = mark.generation.wrapping_add(1);
            true
        });
    }

    /// Stop the feed tasks; every slot becomes uncovered.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.closing.notify_waiters();
        self.uncover_all();
    }

    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub async fn closed(&self) {
        let notified = self.closing.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_closed() {
            return;
        }
        notified.await;
    }
}

/// Ends one registration on drop, also when the waiter is cancelled.
pub struct WakeInterest {
    board: Arc<WakeBoard>,
    slot: WakeSlot,
}

impl Drop for WakeInterest {
    fn drop(&mut self) {
        if self.board.interest[self.board.position(self.slot)].fetch_sub(1, Ordering::AcqRel) == 1 {
            self.board.interest_changed.notify_one();
        }
    }
}

/// The feed tasks of one backend: dropping it closes the board and aborts
/// the tasks (N1b, N1c own one).
pub struct WakeTasks {
    board: Arc<WakeBoard>,
    tasks: Vec<tokio::task::AbortHandle>,
}

impl WakeTasks {
    #[must_use]
    pub fn new(board: Arc<WakeBoard>, tasks: Vec<tokio::task::AbortHandle>) -> Self {
        Self { board, tasks }
    }

    #[must_use]
    pub fn board(&self) -> Arc<WakeBoard> {
        Arc::clone(&self.board)
    }
}

impl Drop for WakeTasks {
    fn drop(&mut self) {
        self.board.close();
        self.tasks.iter().for_each(tokio::task::AbortHandle::abort);
    }
}
