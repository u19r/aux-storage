use std::sync::Arc;

use execution_provider::{
    constants::{NODE_EXPIRY_MS, SHARD_COUNT},
    execution_id::Shard,
    execution_port::ExecutionPort,
    execution_store::{ExecutionStore, MembershipView},
};
use storage_types::TimestampMillis;

use crate::{
    interleaved_test_support::Writers,
    test_support::{single_slot_service, sqlite_port},
};

#[test]
fn joining_nodes_release_one_shard_per_renewal() {
    let view = MembershipView {
        live_nodes: 3,
        held: (0..=u8::MAX).map(Shard).collect(),
        available: vec![],
    };
    let (renew, release) = crate::node_membership::changes(view);
    assert_eq!(renew.len(), SHARD_COUNT - 1);
    assert_eq!(release, Some(Shard(255)));
    let view = MembershipView {
        live_nodes: 3,
        held: vec![],
        available: (0..=u8::MAX).map(Shard).collect(),
    };
    let (wanted, release) = crate::node_membership::changes(view);
    assert_eq!(wanted.len(), SHARD_COUNT.div_ceil(3));
    assert_eq!(release, None);
}

async fn verify<P: ExecutionPort + 'static>(port: Arc<P>) {
    let store = ExecutionStore::new(port.clone());
    let peer = ExecutionStore::new(port);
    let now = TimestampMillis::from_timestamp(500);
    let a = store.register_node(now).await.unwrap();
    let b = peer.register_node(now).await.unwrap();
    assert_ne!(a, b);
    let a_view = store.heartbeat(a, now).await.unwrap();
    assert_eq!(a_view.live_nodes, 2);
    assert_eq!(a_view.available.len(), SHARD_COUNT);
    let shard = Shard(42);
    assert!(store.acquire_shard(shard, a, now).await.unwrap());
    assert!(!peer.acquire_shard(shard, b, now + 9999).await.unwrap());
    assert_eq!(store.heartbeat(a, now).await.unwrap().held, [shard]);
    let joined = peer.heartbeat(b, now + 9000).await.unwrap();
    assert!(!joined.available.contains(&shard));
    assert!(joined.held.is_empty());
    let due = now + NODE_EXPIRY_MS;
    let view = peer.heartbeat(b, due).await.unwrap();
    assert_eq!(view.live_nodes, 1);
    assert_eq!(view.available.len(), SHARD_COUNT);
    assert!(peer.acquire_shard(shard, b, due).await.unwrap());
    // A delayed release from the original holder must not release the new one.
    store.release_shard(shard, a).await.unwrap();
    assert_eq!(peer.heartbeat(b, due).await.unwrap().held, [shard]);
    let restarted = store.register_node(due).await.unwrap();
    assert_ne!(a, restarted);
    assert_eq!(store.heartbeat(restarted, due).await.unwrap().live_nodes, 2);
    peer.release_shard(shard, b).await.unwrap();
    assert!(store.acquire_shard(shard, restarted, due).await.unwrap());
}

#[tokio::test]
async fn sqlite_join_expiration_and_restart() {
    let root = tempfile::tempdir().unwrap();
    verify(sqlite_port(&root).await).await;
}

#[tokio::test]
async fn stalled_membership_cannot_delay_stop_or_outlive_shutdown() {
    use tokio::{
        sync::oneshot,
        time::{Duration, timeout},
    };
    let root = tempfile::tempdir().unwrap();
    let port = crate::interleaved_test_support::Interleaved::new(
        sqlite_port(&root).await,
        Writers::Serialized,
    );
    let service = single_slot_service(port.clone()).await;
    let (entered, waiting) = oneshot::channel();
    let (release, blocked) = oneshot::channel::<()>();
    port.before_commit(async move {
        entered.send(()).unwrap();
        let _ = blocked.await;
    });
    service.start_workers();
    let budget = Duration::from_secs(2);
    timeout(budget, waiting).await.unwrap().unwrap();
    let mut stopping = service.invoker.stopping.subscribe();
    // Drop the shutdown future at the same boundary as its deadline.
    tokio::select! {
        _ = service.shutdown() => panic!("membership should still be blocked"),
        signal = timeout(budget, stopping.changed()) => signal.unwrap().unwrap(),
    }
    assert!(*stopping.borrow());
    let mut release = release;
    timeout(budget, release.closed())
        .await
        .expect("membership task detached");
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn foundationdb_join_expiration_and_restart() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = crate::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(verify(port));
    cleanup(&runtime);
}
