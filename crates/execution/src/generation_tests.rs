use std::sync::Arc;

use execution_provider::{
    errors::ExecutionError,
    execution_port::{ExecutionAttempt, ExecutionPort, ExecutionRead},
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{Control, ExecutionStore, StartCommitted},
    execution_transition::TimerKind,
    flush::{FlushKind, FlushPlan},
    wire::{Frame, ProtocolVersion},
};
use storage_types::{AttemptDeadlines, TimestampMillis};

use super::subscriber_tests::start_plan;

pub(super) async fn verify<P: ExecutionPort + 'static>(port: Arc<P>) {
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    given_reused_id_when_stale_ready_row_is_claimed_then_only_its_own_row_claims(&store).await;
    given_reused_parent_when_both_kill_pages_share_a_time_then_both_children_complete(&store).await;
    verify_deleted_namespace_dispatch(&store).await;
    verify_sleep(&store, port.clone(), false).await;
    verify_sleep(&store, port, true).await;
    let now = TimestampMillis::from_timestamp(10);
    let StartCommitted::RunHere(mut old) = store.commit_start(start_plan(97, None)).await.unwrap()
    else {
        panic!("initial owner")
    };
    let address = old.fence.address();
    let stale = FlushPlan::new(&mut old, vec![], FlushKind::Renew, now).unwrap();
    store.control(address, Control::Kill, now).await.unwrap();
    store.control(address, Control::Purge, now).await.unwrap();
    let mut plan = start_plan(97, None);
    plan.random_seed = 2;
    let StartCommitted::RunHere(mut current) = store.commit_start(plan).await.unwrap() else {
        panic!("replacement owner")
    };
    assert!(current.fence.address() == address);
    assert!(matches!(
        store.commit_flush(stale).await,
        Err(ExecutionError::Fenced)
    ));
    let renewal = FlushPlan::new(&mut current, vec![], FlushKind::Renew, now).unwrap();
    store.commit_flush(renewal).await.unwrap();
    assert_eq!(store.find_record(address).await.unwrap().random_seed, 2);
}

#[test]
fn sqlite_reused_execution_rejects_previous_owner() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    runtime.block_on(async {
        let port = crate::test_support::sqlite_port(&root).await;
        verify(port).await;
    });
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn foundationdb_reused_execution_rejects_previous_owner() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(verify(port));
    cleanup(&runtime);
}

async fn given_reused_id_when_stale_ready_row_is_claimed_then_only_its_own_row_claims<
    P: ExecutionPort + 'static,
>(
    store: &ExecutionStore<P>,
) {
    use execution_provider::{
        execution_id::{EndpointId, NodeIncarnation},
        namespace::{NamespaceId, NamespaceName},
    };
    let namespace = store
        .create_namespace(NamespaceName::try_new("stale-ready".into()).unwrap())
        .await
        .unwrap();
    let now = TimestampMillis::from_timestamp(10);
    let plan = |generation| {
        let mut plan = start_plan(96, None);
        plan.namespace = namespace;
        plan.random_seed = generation;
        plan
    };
    let StartCommitted::RunHere(mut old) = store.commit_start(plan(1)).await.unwrap() else {
        panic!("initial owner")
    };
    let address = old.fence.address();
    let old_pin = plan(1).pin;
    let release = FlushPlan::new(&mut old, vec![], FlushKind::Yield, now).unwrap();
    store.commit_flush(release).await.unwrap();
    store.control(address, Control::Kill, now).await.unwrap();
    store.control(address, Control::Purge, now).await.unwrap();
    let mut replacement = plan(2);
    replacement.node = None;
    let StartCommitted::Accepted(_) = store.commit_start(replacement).await.unwrap() else {
        panic!("ready replacement")
    };
    let before = NamespaceId(namespace.0 - 1);
    let shard = address.id.routing.shard();
    let scan = store
        .scan_shard(shard, Some(before), 16, now)
        .await
        .unwrap();
    let stamps: Vec<_> = scan
        .ready
        .iter()
        .filter(|row| row.0 == address)
        .map(|row| row.1)
        .collect();
    assert_eq!(stamps.len(), 2, "both generations have a ready row");
    let node = NodeIncarnation([2; 10]);
    assert!(
        store
            .commit_claim(address, stamps[0], node, old_pin, now)
            .await
            .unwrap()
            .is_none()
    );
    let record = store.find_record(address).await.unwrap();
    assert!(record.phase == execution_provider::execution_record::ExecutionPhase::Ready);
    assert!(
        record.pin.is_none(),
        "the old route must not pin the new run"
    );
    let left = store
        .scan_shard(shard, Some(before), 16, now)
        .await
        .unwrap();
    assert_eq!(left.ready.iter().filter(|row| row.0 == address).count(), 1);
    let mut current = old_pin;
    current.endpoint = EndpointId([2; 16]);
    let takeover = store
        .commit_claim(address, stamps[1], node, current, now)
        .await
        .unwrap()
        .expect("the replacement's own row claims it");
    assert!(store.load_owned(takeover).await.unwrap().record.pin == Some(current));
}

async fn given_reused_parent_when_both_kill_pages_share_a_time_then_both_children_complete<
    P: ExecutionPort + 'static,
>(
    store: &ExecutionStore<P>,
) {
    use execution_provider::{
        execution_address::ExecutionAddress,
        execution_id::PendingId,
        execution_record::ExecutionPhase,
        namespace::{NamespaceId, NamespaceName},
        notification_effects::Caller,
    };
    let namespace = store
        .create_namespace(NamespaceName::try_new("kill-pages".into()).unwrap())
        .await
        .unwrap();
    let now = TimestampMillis::from_timestamp(10);
    let mut children = Vec::new();
    for generation in 1..=2_u8 {
        let mut plan = start_plan(81, None);
        plan.namespace = namespace;
        plan.random_seed = u64::from(generation);
        let StartCommitted::RunHere(parent) = store.commit_start(plan).await.unwrap() else {
            panic!("parent owner")
        };
        let address = parent.fence.address();
        let caller = Caller {
            id: address.id,
            completion_id: 7,
            generation: u64::from(generation),
        };
        let mut child = start_plan(81 + generation, Some(caller));
        child.namespace = namespace;
        let PendingId::Known(id) = child.id else {
            unreachable!()
        };
        children.push(ExecutionAddress { namespace, id });
        let mut run = ExecutionRun::new(*parent);
        run.start_attempt(ProtocolVersion::V7, now).unwrap();
        let call = hex::decode("040d0000000000100a044563686f12046563686f50065807").unwrap();
        let call = Frame::from_bytes(call.into()).unwrap();
        let flush = run.call_plan(call, child, 6, now).unwrap();
        run.committed(store.commit_flush(flush).await.unwrap())
            .unwrap();
        store.control(address, Control::Kill, now).await.unwrap();
        store.control(address, Control::Purge, now).await.unwrap();
    }
    let scan = store
        .scan_shard(
            children[0].id.routing.shard(),
            Some(NamespaceId(namespace.0 - 1)),
            32,
            now,
        )
        .await
        .unwrap();
    let pages: Vec<_> = scan
        .timers
        .into_iter()
        .filter(|timer| timer.kind == TimerKind::KillPropagation)
        .collect();
    assert_eq!(pages.len(), 2, "one page for each parent generation");
    for page in pages {
        store.fire_timer(page, now, None, None).await.unwrap();
    }
    for child in children {
        assert!(store.find_record(child).await.unwrap().phase == ExecutionPhase::Completed);
    }
}

async fn verify_deleted_namespace_dispatch<P: ExecutionPort + 'static>(store: &ExecutionStore<P>) {
    use execution_provider::{execution_id::NodeIncarnation, namespace::NamespaceName};
    let name = NamespaceName::try_new("deleted-dispatch".into()).unwrap();
    let namespace = store.create_namespace(name.clone()).await.unwrap();
    let now = TimestampMillis::from_timestamp(10);
    let mut plan = start_plan(98, None);
    plan.namespace = namespace;
    plan.node = None;
    let pin = plan.pin;
    let StartCommitted::Accepted(address) = store.commit_start(plan).await.unwrap() else {
        panic!("ready execution")
    };
    let scan = store
        .scan_shard(
            address.id.routing.shard(),
            Some(execution_provider::namespace::NamespaceId(namespace.0 - 1)),
            1,
            now,
        )
        .await
        .unwrap();
    let mut late = start_plan(99, None);
    late.namespace = namespace;
    let access = store.lookup_namespace_access(name.clone()).await.unwrap();
    late.namespace_access = Some(access);
    let stamp = scan.ready.iter().find(|row| row.0 == address).unwrap().1;
    store.delete_namespace(name).await.unwrap();
    let deleted = store
        .scan_shard(
            address.id.routing.shard(),
            Some(execution_provider::namespace::NamespaceId(namespace.0 - 1)),
            1,
            now,
        )
        .await
        .unwrap();
    assert!(deleted.ready.is_empty());
    assert!(deleted.timers.is_empty());
    assert!(
        store
            .commit_claim_at(
                address,
                stamp,
                NodeIncarnation([2; 10]),
                pin,
                now,
                scan.version
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .commit_claim(address, stamp, NodeIncarnation([2; 10]), pin, now)
            .await
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.find_record(address).await.unwrap().phase,
        execution_provider::execution_record::ExecutionPhase::Ready
    ));
    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    assert!(!access.current());
    store
        .reap_namespaces(TimestampMillis::now() + 86_400_000)
        .await
        .unwrap();
    assert!(matches!(
        store.commit_start(late).await,
        Err(ExecutionError::NamespaceNotFound)
    ));
}

async fn verify_sleep<P: ExecutionPort + 'static>(
    store: &ExecutionStore<P>,
    port: Arc<P>,
    replace: bool,
) {
    use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, ReadProtection};
    let peer = ExecutionStore::new(port.clone());
    let now = TimestampMillis::from_timestamp(10);
    let id = if replace { 98 } else { 99 };
    let StartCommitted::RunHere(owner) = store.commit_start(start_plan(id, None)).await.unwrap()
    else {
        panic!("initial owner")
    };
    let address = owner.fence.address();
    let mut run = ExecutionRun::new(*owner);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    // Sleep until timestamp 100 with completion id 7.
    let sleep = Frame::from_bytes(hex::decode("040c00000000000408645807").unwrap().into()).unwrap();
    let RunStep::Flush(plan) = run.apply(RunEvent::Frame(Ok(Some(sleep))), now).unwrap() else {
        panic!("sleep must flush")
    };
    run.committed(store.commit_flush(*plan).await.unwrap())
        .unwrap();
    if replace {
        peer.control(address, Control::Kill, now).await.unwrap();
        peer.control(address, Control::Purge, now).await.unwrap();
        let mut next = start_plan(id, None);
        next.random_seed = 2;
        assert!(matches!(
            peer.commit_start(next).await.unwrap(),
            StartCommitted::RunHere(_)
        ));
    }
    let shard = address.id.routing.shard();
    let due = now + 100;
    let first = store.scan_shard(shard, None, 32, due).await.unwrap();
    let second = peer.scan_shard(shard, None, 32, due).await.unwrap();
    let pin = first.version;
    for page in [first, second] {
        let timer = page
            .timers
            .into_iter()
            .find(|t| t.address == address && t.kind == TimerKind::Sleep)
            .unwrap();
        assert!(
            store
                .fire_timer(timer, due, pin, None)
                .await
                .unwrap()
                .is_none()
        );
    }
    // Count physical notifications before the SDK's completion deduplication.
    let request = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction)
        .start(AttemptDeadlines::default());
    let rows = port
        .with_attempt(request, move |attempt| {
            Box::pin(async move {
                attempt
                    .load_wave(&[ExecutionRead::Inbound(
                        address.namespace,
                        address.id,
                        ReadProtection::Snapshot,
                    )])
                    .await
            })
        })
        .await
        .unwrap();
    // Every row returns its stamp and its frame.
    assert_eq!(rows.0[0].len(), 2 * usize::from(!replace));
    if !replace {
        assert_eq!(rows.0[0][1], Frame::timer_fired(7).unwrap().bytes());
    }
    assert!(
        !peer
            .scan_shard(shard, None, 32, due)
            .await
            .unwrap()
            .timers
            .iter()
            .any(|t| t.address == address && t.kind == TimerKind::Sleep)
    );
}

#[test]
fn command_identity_is_stable_only_within_the_parent_generation() {
    use execution_provider::execution_id::{ExecutionId, IdOrigin, RoutingKey};
    let caller = ExecutionId::from_bytes([3; 24]);
    let child = |generation| {
        ExecutionId::derive(
            IdOrigin::Command {
                caller,
                generation,
                command_index: 7,
            },
            RoutingKey(1),
        )
    };
    assert_eq!(child(1), child(1));
    assert_ne!(child(1), child(2));
}
