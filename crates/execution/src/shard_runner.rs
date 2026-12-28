use std::{sync::Weak, time::Duration};

use execution_provider::{
    constants::{CLAIM_CONCURRENCY, NODE_HEARTBEAT, SHARD_COUNT},
    execution_id::Shard,
    execution_store::DueTimer,
    execution_transition::TimerKind,
};
use futures::{StreamExt, future::Either, stream};
use storage_types::TimestampMillis;
use tokio::{sync::watch, task::JoinSet, time::Instant};

use crate::{
    constants::{SHARD_CONCURRENCY, SHARD_RESCAN},
    invoker::Invoker,
    node_membership,
    timer_wheel::TimerWheel,
};

struct ShardState {
    wake: watch::Receiver<()>,
    remote: Option<watch::Receiver<storage_common::wake::WakeMark>>,
    _interest: Option<storage_common::wake::WakeInterest>,
    scan: Instant,
    deferred_ready: bool,
    after: Option<execution_provider::namespace::NamespaceId>,
    wheel: TimerWheel,
    missing_deadline: Option<u64>,
}

pub(crate) struct Runner {
    stop: watch::Sender<()>,
    task: std::sync::Mutex<JoinSet<()>>,
}

impl Runner {
    pub(crate) async fn shutdown(&self) {
        self.stop.send_replace(());
        let mut task = std::mem::take(
            &mut *self
                .task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let _ = task.join_next().await;
    }
}

pub(crate) fn start(invoker: Weak<Invoker>) -> Runner {
    let (stop, mut stopping) = watch::channel(());
    let mut task = JoinSet::new();
    task.spawn(async move {
        let Some(owner) = invoker.upgrade() else {
            return;
        };
        let now = Instant::now();
        let board = owner.store.wake_board();
        let mut shards: Vec<Option<ShardState>> = owner
            .shard_wakes
            .iter()
            .enumerate()
            .map(|(index, sender)| {
                let slot = storage_common::wake::WakeSlot::execution_shard(index as u8);
                Some(ShardState {
                    _interest: board.as_ref().map(|b| b.register(slot)),
                    remote: board.as_ref().map(|b| b.subscribe(slot)),
                    wake: sender.subscribe(),
                    scan: now,
                    deferred_ready: false,
                    after: None,
                    wheel: TimerWheel::default(),
                    missing_deadline: None,
                })
            })
            .collect();
        drop(owner);
        let mut tasks = JoinSet::new();
        let mut cursor = 0usize;
        let mut held = [false; SHARD_COUNT];
        let mut membership = JoinSet::new();
        let mut tick = tokio::time::interval(NODE_HEARTBEAT);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while let Some(available) = invoker
            .upgrade()
            .map(|owner| owner.slots.available_permits())
        {
            let now_ms = TimestampMillis::now().timestamp_millis().max(0) as u64;
            for _ in 0..SHARD_COUNT {
                let index = cursor;
                cursor = (cursor + 1) % SHARD_COUNT;
                if tasks.len() >= SHARD_CONCURRENCY {
                    break;
                }
                if !held[index] {
                    continue;
                }
                let Some(state) = shards[index].as_mut() else {
                    continue;
                };
                let now = Instant::now();
                if state.deferred_ready && available > 0 {
                    state.scan = now;
                }
                let changed = state.wake.has_changed().unwrap_or(false)
                    || state
                        .remote
                        .as_ref()
                        .is_some_and(|r| r.has_changed().unwrap_or(false));
                if !changed
                    && now < state.scan
                    && state.wheel.next_due_ms().is_none_or(|due| due > now_ms)
                {
                    continue;
                }
                let Some(state) = shards[index].take() else {
                    continue;
                };
                let weak = invoker.clone();
                tasks.spawn(
                    async move { (index, visit_shard(weak, Shard(index as u8), state).await) },
                );
            }
            tokio::select! {
                _ = stopping.changed() => break,
                _ = tick.tick(), if membership.is_empty() => {
                    let Some(owner) = invoker.upgrade() else { break };
                    membership.spawn(async move { node_membership::renew(&owner).await });
                }
                result = membership.join_next(), if !membership.is_empty() => {
                    if let Some(Ok(Some(next))) = result {
                        for (index, shard) in shards.iter_mut().enumerate() {
                            if next[index] && !held[index] && let Some(state) = shard {
                                state.scan = Instant::now();
                            }
                        }
                        held = next;
                    }
                }
                result = tasks.join_next(), if !tasks.is_empty() => {
                    if let Some(Ok((index, state))) = result { shards[index] = Some(state); }
                }
                _ = tokio::time::sleep(Duration::from_millis(25)) => {}
            }
        }
        while tasks.join_next().await.is_some() {}
        if let Some(Ok(Some(next))) = membership.join_next().await {
            held = next;
        }
        if let Some(owner) = invoker.upgrade() {
            node_membership::release(&owner, &held).await;
        }
    });
    Runner {
        stop,
        task: std::sync::Mutex::new(task),
    }
}

async fn visit_shard(invoker: Weak<Invoker>, shard: Shard, mut state: ShardState) -> ShardState {
    let Some(owner) = invoker.upgrade() else {
        return state;
    };
    let changed = state.wake.has_changed().unwrap_or(false)
        || state
            .remote
            .as_ref()
            .is_some_and(|r| r.has_changed().unwrap_or(false));
    let now = TimestampMillis::now();
    let now_ms = now.timestamp_millis().max(0) as u64;
    if !changed && Instant::now() < state.scan {
        // A cached timer still has to match the durable row in its fire
        // attempt.
        stream::iter(state.wheel.take_due(now_ms, CLAIM_CONCURRENCY))
            .for_each_concurrent(CLAIM_CONCURRENCY, |timer| {
                dispatch_timer(&owner, timer, None)
            })
            .await;
        return state;
    }
    state.wake.borrow_and_update();
    if let Some(remote) = &mut state.remote {
        remote.borrow_and_update();
    }
    if state.after.is_none() {
        state.missing_deadline = None;
    }
    // A process-local board cannot announce commits by the other nodes.
    // Keep the regular safety scan for covered slots and recheck work hints
    // once per second while a remote commit can go unobserved.
    let covered = state
        .remote
        .as_ref()
        .is_some_and(|rx| rx.borrow().covered());
    state.scan = Instant::now()
        + if covered {
            SHARD_RESCAN
        } else {
            Duration::from_secs(1)
        };
    let version_taken_at = Instant::now();
    let capacity = owner
        .slots
        .available_permits()
        .min(execution_provider::constants::CLAIM_CONCURRENCY);
    let mut permits = if capacity == 0 {
        None
    } else {
        owner
            .slots
            .clone()
            .try_acquire_many_owned(capacity as u32)
            .ok()
    };
    let capacity = permits.as_ref().map_or(0, |p| p.num_permits());
    let Ok(scan) = owner
        .store
        .scan_shard(shard, state.after, capacity, now)
        .await
    else {
        return state;
    };
    // A full page may hide another timer at the last observed deadline.
    let page_end = (scan.timers.len() == capacity.max(1))
        .then(|| scan.timers.last().map(|timer| timer.due_ms))
        .flatten();
    state.wheel.merge(scan.timers);
    state.missing_deadline = [
        state.missing_deadline,
        page_end,
        state.wheel.take_omitted_due_ms(),
    ]
    .into_iter()
    .flatten()
    .min();
    if let Some(deadline) = state.missing_deadline {
        state.scan = state
            .scan
            .min(Instant::now() + Duration::from_millis(deadline.saturating_sub(now_ms).max(25)));
    }
    // A timer-only visit knows nothing about Ready. Resume when capacity
    // returns without polling the store every 25 ms while it stays full.
    state.deferred_ready = capacity == 0;
    if capacity > 0 && scan.ready.len() == capacity {
        state.scan = Instant::now() + Duration::from_millis(25);
    }
    if let Some(permits) = &mut permits {
        drop(permits.split(capacity - scan.ready.len()));
    }
    state.after = scan.after;
    if state.after.is_some() {
        state.scan = Instant::now();
    }
    let version = scan.version.map(|version| (version, version_taken_at));
    let due = state
        .wheel
        .take_due(now_ms, CLAIM_CONCURRENCY)
        .into_iter()
        .map(Either::Left);
    let ready = scan.ready.into_iter().filter_map(|row| {
        permits
            .as_mut()?
            .split(1)
            .map(|permit| Either::Right((row, permit)))
    });
    stream::iter(due.chain(ready))
        .for_each_concurrent(execution_provider::constants::CLAIM_CONCURRENCY, |item| {
            let owner = &owner;
            async move {
                match item {
                    Either::Left(timer) => {
                        let pin = version
                            .filter(|(_, at)| at.elapsed() < Duration::from_secs(2))
                            .map(|(version, _)| version);
                        dispatch_timer(owner, timer, pin).await;
                    }
                    Either::Right(((address, stamp, route), permit)) => {
                        owner
                            .dispatch_ready(address, stamp, route, permit, version)
                            .await;
                    }
                }
            }
        })
        .await;
    let _ = owner.store.retire_idle_hint(shard, scan.idle).await;
    state
}

async fn dispatch_timer(
    owner: &std::sync::Arc<Invoker>,
    timer: DueTimer,
    pin: Option<storage_types::ReadVersion>,
) {
    let address = timer.address;
    let local = if matches!(
        timer.kind,
        TimerKind::Sleep | TimerKind::Backoff | TimerKind::OwnerLease
    ) {
        owner.slots.clone().try_acquire_owned().ok()
    } else {
        None
    };
    if let Ok(next) = owner
        .store
        .fire_timer(
            timer,
            TimestampMillis::now(),
            pin,
            local.as_ref().map(|_| owner.node),
        )
        .await
    {
        owner.signal(address);
        if let Some((next, permit)) = next.zip(local) {
            owner.follow_up(next, permit).await;
        }
    }
}
