//! One listener per occupied slot, shared by owners whose addresses hash to it.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use execution_provider::{
    execution_address::ExecutionAddress, execution_store::ExecutionOperations,
};
use storage_common::wake::{WakeInterest, WakeMark, WakeSlot};
use storage_types::{ReadVersion, WakeFamily};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

type Notice = Option<(ReadVersion, Instant)>;
type Owners = HashMap<ExecutionAddress, watch::Sender<Notice>>;

// Match the board's bounded indices. Only occupied slots allocate a
// listener, and unrelated slots never take the same registry lock.
type Slot = Mutex<Option<Box<Listener>>>;
pub(crate) struct WakeDispatch {
    slots: Box<[Slot]>,
}

impl Default for WakeDispatch {
    fn default() -> Self {
        Self {
            slots: WakeSlot::all(WakeFamily::Execution)
                .map(|_| Mutex::new(None))
                .collect(),
        }
    }
}

struct Listener {
    owners: Owners,
    task: JoinHandle<()>,
    _interest: Option<WakeInterest>,
}

pub(crate) struct OwnerWake {
    dispatch: Arc<WakeDispatch>,
    address: ExecutionAddress,
    slot: WakeSlot,
    notices: Option<watch::Receiver<Notice>>,
}

fn publish(tx: &watch::Sender<Notice>, notice: Notice) {
    tx.send_modify(|current| {
        // An older remote probe can complete after a local commit.
        if let (Some((previous, _)), Some((next, _))) = (*current, notice)
            && previous.get() > next.get()
        {
            return;
        }
        *current = notice;
    });
}

impl WakeDispatch {
    pub(crate) fn local_wake(self: &Arc<Self>) -> execution_provider::execution_store::LocalWake {
        let dispatch = Arc::downgrade(self);
        Arc::new(move |address, version| {
            let Some(dispatch) = dispatch.upgrade() else {
                return;
            };
            let slot = dispatch.slots[usize::from(address.wake_slot().index())]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(tx) = slot
                .as_ref()
                .and_then(|listener| listener.owners.get(&address))
            {
                publish(tx, version.map(|v| (v, Instant::now())));
            }
        })
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        store: Arc<dyn ExecutionOperations>,
        address: ExecutionAddress,
    ) -> OwnerWake {
        let slot = address.wake_slot();
        let mut entry = self.slots[usize::from(slot.index())]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let listener = entry.get_or_insert_with(|| {
            let board = store.wake_board();
            let remote = board.as_ref().map(|board| board.subscribe(slot));
            let interest = board.as_ref().map(|board| board.register(slot));
            let task = tokio::spawn(probe_slot(Arc::downgrade(self), slot, store, remote));
            Box::new(Listener {
                owners: Owners::new(),
                task,
                _interest: interest,
            })
        });
        let notices = listener
            .owners
            .entry(address)
            .or_insert_with(|| watch::channel(None).0)
            .subscribe();
        OwnerWake {
            dispatch: self.clone(),
            address,
            slot,
            notices: Some(notices),
        }
    }
}

async fn probe_slot(
    dispatch: Weak<WakeDispatch>,
    slot: WakeSlot,
    store: Arc<dyn ExecutionOperations>,
    mut remote: Option<watch::Receiver<WakeMark>>,
) {
    let mut batch = Owners::new();
    let mut addresses = Vec::new();
    loop {
        let uncovered = remote.as_ref().is_none_or(|rx| !rx.borrow().covered());
        tokio::select! {
            result = async {
                match remote.as_mut() {
                    Some(rx) => rx.changed().await,
                    None => std::future::pending().await,
                }
            } => if result.is_err() { remote = None; },
            _ = tokio::time::sleep(Duration::from_secs(1)), if uncovered => (),
        }
        // Snapshot senders as well as addresses. A later owner must
        // never receive a version from before its baseline read.
        {
            let Some(dispatch) = dispatch.upgrade() else {
                return;
            };
            let entry = dispatch.slots[usize::from(slot.index())]
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(listener) = entry.as_ref() else {
                return;
            };
            batch.clone_from(&listener.owners);
        }
        if batch.is_empty() {
            continue;
        }
        addresses.extend(batch.keys().copied());
        let start = Instant::now();
        match store.probe_inbound(&addresses).await {
            Ok(probe) => {
                for address in probe.ready {
                    if let Some(tx) = batch.get(&address) {
                        publish(tx, probe.version.map(|version| (version, start)));
                    }
                }
            }
            Err(_) => {
                for tx in batch.values() {
                    tx.send_replace(None);
                }
            }
        }
        // Release sender references before waiting while keeping
        // the scratch capacity for the next probe.
        batch.clear();
        addresses.clear();
    }
}

impl OwnerWake {
    pub(crate) async fn changed(&mut self) -> Option<ReadVersion> {
        let notices = self.notices.as_mut()?;
        notices.changed().await.ok()?;
        notices
            .borrow_and_update()
            .filter(|(_, start)| start.elapsed() < Duration::from_secs(2))
            .map(|(version, _)| version)
    }
}

impl Drop for OwnerWake {
    fn drop(&mut self) {
        let mut entry = self.dispatch.slots[usize::from(self.slot.index())]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.notices.take();
        if let Some(listener) = entry.as_mut() {
            if listener
                .owners
                .get(&self.address)
                .is_some_and(|sender| sender.receiver_count() == 0)
            {
                listener.owners.remove(&self.address);
            }
            if listener.owners.is_empty() {
                listener.task.abort();
                *entry = None;
            }
        }
    }
}
