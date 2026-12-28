//! Membership spreads scans across live nodes. Invocation ownership is
//! independent and remains protected by each execution's marker.
use execution_provider::{
    constants::SHARD_COUNT, execution_id::Shard, execution_store::MembershipView,
};
use futures::{StreamExt, stream};
use storage_types::TimestampMillis;

use crate::{constants::LEASE_CONCURRENCY, invoker::Invoker};
pub(crate) type HeldShards = [bool; SHARD_COUNT];

pub(crate) fn changes(mut view: MembershipView) -> (Vec<Shard>, Option<Shard>) {
    let target = SHARD_COUNT.div_ceil(view.live_nodes);
    let release = if view.held.len() > target {
        view.held.pop()
    } else {
        None
    };
    let needed = target.saturating_sub(view.held.len());
    view.held.extend(view.available.into_iter().take(needed));
    (view.held, release)
}

pub(crate) async fn renew(owner: &Invoker) -> Option<HeldShards> {
    let view = owner
        .store
        .heartbeat(owner.node, TimestampMillis::now())
        .await
        .ok()?;
    let (wanted, release) = changes(view);
    if let Some(shard) = release {
        let _ = owner.store.release_shard(shard, owner.node).await;
    }
    let held = change_leases(owner, wanted, true).await;
    if held[0] {
        let _ = owner.store.reap_namespaces(TimestampMillis::now()).await;
    }
    Some(held)
}

pub(crate) async fn release(owner: &Invoker, held: &HeldShards) {
    let shards = (0..=u8::MAX)
        .filter(|i| held[usize::from(*i)])
        .map(Shard)
        .collect();
    change_leases(owner, shards, false).await;
}

async fn change_leases(owner: &Invoker, shards: Vec<Shard>, acquire: bool) -> HeldShards {
    stream::iter(shards)
        .map(|shard| async move {
            if acquire {
                owner
                    .store
                    .acquire_shard(shard, owner.node, TimestampMillis::now())
                    .await
                    .unwrap_or(false)
                    .then_some(shard)
            } else {
                let _ = owner.store.release_shard(shard, owner.node).await;
                None
            }
        })
        .buffer_unordered(LEASE_CONCURRENCY)
        .fold([false; SHARD_COUNT], |mut held, shard| async move {
            if let Some(shard) = shard {
                held[usize::from(shard.0)] = true;
            }
            held
        })
        .await
}
