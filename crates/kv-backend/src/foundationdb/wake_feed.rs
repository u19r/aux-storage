//! At most one native watch per slot. Every relevant write
//! assigns a new versionstamp, so the watched value cannot change back.

use std::{
    collections::BTreeMap,
    sync::{Arc, Weak},
    time::Duration,
};

use foundationdb::Database;
use futures::{
    FutureExt as _, StreamExt as _,
    future::{AbortHandle, BoxFuture},
    stream::FuturesUnordered,
};
use storage_common::wake::{WakeBoard, WakeSlot, WakeTasks};
use storage_types::{StorageError, StorageResult};
use tokio::time::Instant;

use super::{
    driver::NativeTransactionOptions,
    error::{map_operation_error, map_unticketed_commit_error},
};

/// Coalesce changes on hot slots into at most 40 watch transactions/s.
const WAKE_MIN_REARM: Duration = Duration::from_millis(25);
const WAKE_MAX_BACKOFF: Duration = Duration::from_secs(1);
const WAKE_ARM_TIMEOUT: Duration = Duration::from_secs(5);

type ArmedWatch = (WakeSlot, AbortHandle, BoxFuture<'static, Option<WakeSlot>>);

struct Feed {
    board: Arc<WakeBoard>,
    database: Weak<Database>,
    prefix: Arc<[u8]>,
    options: NativeTransactionOptions,
}

pub(super) fn start(
    family: storage_types::WakeFamily,
    database: &Arc<Database>,
    prefix: Arc<[u8]>,
    options: NativeTransactionOptions,
) -> Option<WakeTasks> {
    let handle = tokio::runtime::Handle::try_current().ok()?;
    let board = WakeBoard::watches(family);
    let feed = Feed {
        board: Arc::clone(&board),
        database: Arc::downgrade(database),
        prefix,
        options,
    };
    let task = handle.spawn(feed.run());
    Some(WakeTasks::new(board, vec![task.abort_handle()]))
}

impl Feed {
    async fn run(self) {
        let mut watches = FuturesUnordered::new();
        let mut active = BTreeMap::<WakeSlot, AbortHandle>::new();
        let mut next_arm = Instant::now();
        let mut backoff = WAKE_MIN_REARM;
        while !self.board.is_closed() {
            // Sequential owners reuse a bounded set of execution slots.
            // Leave an armed watch in place until its first change or error.
            // Only slots with current interest are then rearmed. Queue slots
            // still cancel immediately when their last long poll ends.
            if self.board.family() == storage_types::WakeFamily::Queue {
                active.retain(|slot, abort| {
                    if self.board.has_interest(*slot) {
                        return true;
                    }
                    abort.abort();
                    self.board.uncover(*slot);
                    false
                });
            }
            let mut missing = self.board.interested_slots();
            missing.retain(|slot| !active.contains_key(slot));
            if !missing.is_empty() && Instant::now() >= next_arm {
                match tokio::time::timeout(WAKE_ARM_TIMEOUT, self.arm(missing.into_iter())).await {
                    Ok(Ok(armed)) => {
                        for (slot, abort, watch) in armed {
                            active.insert(slot, abort);
                            watches.push(watch);
                            // Invalidate every observation made before the
                            // watch transaction committed, including on rearm.
                            self.board.cover(slot);
                        }
                        backoff = WAKE_MIN_REARM;
                        next_arm = Instant::now() + WAKE_MIN_REARM;
                    }
                    Ok(Err(_)) | Err(_) => {
                        // Missing slots stay uncovered and use shared probes.
                        tracing::warn!("wake.arm.failed");
                        next_arm = Instant::now() + backoff;
                        backoff = (backoff * 2).min(WAKE_MAX_BACKOFF);
                    }
                }
                continue;
            }
            tokio::select! {
                fired = watches.next(), if !watches.is_empty() => {
                    if let Some(Some(slot)) = fired {
                        active.remove(&slot);
                        self.board.uncover(slot);
                    }
                }
                () = self.board.interest_changed() => {}
                () = tokio::time::sleep_until(next_arm), if !missing.is_empty() => {}
                () = self.board.closed() => return,
            }
        }
    }

    async fn arm(&self, slots: impl Iterator<Item = WakeSlot>) -> StorageResult<Vec<ArmedWatch>> {
        let database = self
            .database
            .upgrade()
            .ok_or_else(|| StorageError::internal("FoundationDB closed"))?;
        let transaction = database.create_trx().map_err(map_operation_error)?;
        self.options.configure_transaction(&transaction)?;
        let mut watches = Vec::new();
        for slot in slots {
            let key = [
                &*self.prefix,
                &match slot.family() {
                    storage_types::WakeFamily::Queue => {
                        crate::queue::key_layout::wake_key(slot.index())
                    }
                    storage_types::WakeFamily::Execution => {
                        crate::execution::key_layout::wake_key(slot.index())
                    }
                },
            ]
            .concat();
            let (watch, abort) = futures::future::abortable(transaction.watch(&key));
            // Both a change and a native error invalidate the observation.
            // Cancelling an unused watch must not disturb a later watch.
            watches.push((
                slot,
                abort,
                async move { watch.await.ok().map(|_| slot) }.boxed(),
            ));
        }
        transaction
            .commit()
            .await
            .map_err(map_unticketed_commit_error)?;
        Ok(watches)
    }
}
