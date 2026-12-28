use std::sync::Arc;

use execution_provider::{
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey},
    execution_record::{EndpointPin, ExecutionTarget},
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted, StartPlan},
    limiter::StateAccess,
    namespace::NamespaceId,
    wire::{Frame, ProtocolVersion},
};
use storage_types::{AttemptDeadlines, InitialStreamLineages, TimestampMillis};

#[tokio::test]
async fn given_two_sqlite_stores_when_a_timer_notifies_then_the_other_probes_and_absorbs() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("wake.db").to_string_lossy().into_owned();
    let a =
        sql_backend::sqlite::SqliteBackend::initialize(path.clone(), AttemptDeadlines::default())
            .await
            .unwrap();
    let a = ExecutionStore::new(Arc::new(
        sql_backend::SqlStore::initialize_schema(a, InitialStreamLineages::FOUR, false)
            .await
            .unwrap(),
    ));
    let b = sql_backend::sqlite::SqliteBackend::initialize(path, AttemptDeadlines::default())
        .await
        .unwrap();
    let port = Arc::new(
        sql_backend::SqlStore::initialize_schema(b, InitialStreamLineages::FOUR, false)
            .await
            .unwrap(),
    );
    let b = ExecutionStore::new(port.clone());
    verify_shared_slot(Arc::new(ExecutionStore::new(port))).await;
    verify_delivery(a, b, false).await;
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_two_foundationdb_stores_when_remote_timer_fires_then_watch_notifies_and_expired_owner_loses_claim()
 {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let namespace = storage_types::ambient::uuid_v4().to_string();
    let (a, cleanup) =
        super::execution_store_model_tests::fdb_fixture_at(&runtime, namespace.clone());
    let (b, _) = super::execution_store_model_tests::fdb_fixture_at(&runtime, namespace);
    runtime.block_on(verify_delivery(
        ExecutionStore::new(a),
        ExecutionStore::new(b),
        true,
    ));
    cleanup(&runtime);
}

async fn verify_delivery<P: execution_provider::execution_port::ExecutionPort + 'static>(
    a: ExecutionStore<P>,
    b: ExecutionStore<P>,
    remote: bool,
) {
    use execution_provider::{execution_store::ExecutionOperations, flush::FlushKind};
    let namespace = a
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    let b = Arc::new(b);
    let now = TimestampMillis::from_timestamp(1);
    let address = ExecutionAddress {
        namespace: NamespaceId(1),
        id: ExecutionId {
            routing: RoutingKey(0),
            uuid: [9; 16],
        },
    };
    let dispatch = Arc::new(crate::wake_dispatch::WakeDispatch::default());
    let mut wake = dispatch.register(b.clone(), address);
    let budget = std::time::Duration::from_secs(5);
    if remote {
        let mut watch = b.wake_board().unwrap().subscribe(address.wake_slot());
        tokio::time::timeout(budget, watch.wait_for(|mark| mark.watched()))
            .await
            .unwrap()
            .unwrap();
    }
    let StartCommitted::RunHere(owned) = b
        .commit_start(StartPlan {
            namespace_access: None,
            caller: None,
            namespace: address.namespace,
            id: PendingId::Known(address.id),
            target: ExecutionTarget {
                limit_key: None,
                rules: vec![],
                access: StateAccess::Stateless,
                service: execution_provider::service_definition::ServiceName::parse("Echo".into())
                    .unwrap(),
                handler: execution_provider::service_definition::HandlerName::parse("echo".into())
                    .unwrap(),
                key: None,
                scope: None,
                idempotency_key: None,
            },
            pin: EndpointPin {
                endpoint: EndpointId([1; 16]),
                version: ProtocolVersion::V7,
            },
            input: Frame::input(vec![], bytes::Bytes::from_static(b"input")).unwrap(),
            node: Some(NodeIncarnation([1; 10])),
            now,
            delay_until: None,
            retention_ms: 60000,
            content_type: None,
            set_content_type_if_empty: false,
            random_seed: 1,
        })
        .await
        .unwrap()
    else {
        panic!("new owner")
    };
    let mut run = ExecutionRun::new(*owned);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    // An empty probe preserves both the durable marker and the next
    // command's ownership. A probe that renews the lease must still write.
    let before = run.owned().fence;
    let RunStep::Flush(plan) = run.apply(RunEvent::Probed(None), now).unwrap() else {
        panic!("empty probe")
    };
    run.committed(b.commit_flush(*plan).await.unwrap()).unwrap();
    let durable = b.owner_record(before).await.unwrap();
    assert!(
        run.owned().record.owner_marker.unwrap().marker == durable.owner_marker.unwrap().marker
    );
    let now = now + execution_provider::constants::EXECUTION_LEASE_MS / 2 + 1;
    let RunStep::Flush(plan) = run.apply(RunEvent::Probed(None), now).unwrap() else {
        panic!("probe crossing the renewal threshold")
    };
    run.committed(b.commit_flush(*plan).await.unwrap()).unwrap();
    assert!(run.owned().fence.lease_due() > before.lease_due());
    b.owner_record(run.owned().fence).await.unwrap();
    let sleep = Frame::from_bytes(hex::decode("040c00000000000408015806").unwrap().into()).unwrap();
    let RunStep::Flush(plan) = run.apply(RunEvent::Frame(Ok(Some(sleep))), now).unwrap() else {
        panic!("sleep flush")
    };
    run.committed(b.commit_flush(*plan).await.unwrap()).unwrap();
    assert!(b.probe_inbound(&[address]).await.unwrap().ready.is_empty());
    let scan = a
        .scan_shard(address.id.routing.shard(), None, 100, now)
        .await
        .unwrap();
    let timer = scan
        .timers
        .into_iter()
        .find(|timer| timer.kind == execution_provider::execution_transition::TimerKind::Sleep)
        .expect("sleep timer");
    // Peer a has its own local board. On SQLite only the fallback
    // probe can reach b when the peer joins between heartbeats.
    a.fire_timer(timer, now, scan.version, None).await.unwrap();
    let version = tokio::time::timeout(budget, wake.changed())
        .await
        .expect("dispatch delivered to the other owner");
    if remote {
        assert!(version.is_some());
    }
    let RunStep::Flush(plan) = run.apply(RunEvent::Probed(version), now).unwrap() else {
        panic!("inbound flush")
    };
    run.committed(b.commit_flush(*plan).await.unwrap()).unwrap();
    assert!(a.probe_inbound(&[address]).await.unwrap().ready.is_empty());

    let due = run.owned().fence.lease_due();
    let pin = run.owned().record.pin.unwrap();
    let RunStep::Flush(stale_probe) = run.apply(RunEvent::Probed(None), now).unwrap() else {
        panic!("probe by the old owner")
    };
    let stale = run.stop(FlushKind::Yield, now).unwrap();
    let scan = a
        .scan_shard(address.id.routing.shard(), None, 1, due)
        .await
        .unwrap();
    let lease = scan
        .timers
        .into_iter()
        .find(|timer| timer.kind == execution_provider::execution_transition::TimerKind::OwnerLease)
        .unwrap();
    a.fire_timer(lease, due, scan.version, None).await.unwrap();
    let (_, stamp) = a
        .ready_head(address.namespace, address.id.routing.shard())
        .await
        .unwrap()
        .unwrap();
    let next = a
        .commit_claim(address, stamp, NodeIncarnation([2; 10]), pin, due)
        .await
        .unwrap()
        .unwrap();
    let resumed = a.load_owned(next).await.unwrap();
    // The next expiry has capacity on the firing node. It must install a new
    // owner and timer directly without a second Ready scan or claim.
    let expired_at = resumed.fence.lease_due();
    let scan = b
        .scan_shard(address.id.routing.shard(), None, 100, expired_at)
        .await
        .unwrap();
    let lease = scan
        .timers
        .into_iter()
        .find(|timer| {
            timer.kind == execution_provider::execution_transition::TimerKind::OwnerLease
                && timer.address == address
        })
        .unwrap();
    let local = NodeIncarnation([3; 10]);
    let next = b
        .fire_timer(lease, expired_at, scan.version, Some(local))
        .await
        .unwrap()
        .unwrap();
    let local_owner = b.load_owned(next).await.unwrap();
    assert!(
        local_owner.record.phase
            == execution_provider::execution_record::ExecutionPhase::Running(local)
    );
    assert_eq!(local_owner.record.epoch, resumed.record.epoch + 1);
    assert!(local_owner.fence.lease_due() > expired_at);
    assert_eq!(resumed.journal.len(), 3);
    assert!(matches!(
        b.commit_flush(*stale_probe).await,
        Err(execution_provider::errors::ExecutionError::Fenced)
    ));
    assert!(matches!(
        b.commit_flush(stale).await,
        Err(execution_provider::errors::ExecutionError::Fenced)
    ));
}

async fn verify_shared_slot(
    store: Arc<dyn execution_provider::execution_store::ExecutionOperations>,
) {
    use futures::FutureExt as _;
    use storage_types::ReadVersion;

    let dispatch = Arc::new(crate::wake_dispatch::WakeDispatch::default());
    let publish = dispatch.local_wake();
    let address = |n: u64| ExecutionAddress {
        namespace: NamespaceId(1),
        id: ExecutionId {
            routing: RoutingKey(n),
            uuid: [3; 16],
        },
    };
    let first = address(0);
    let second = (1..100_000)
        .map(address)
        .find(|id| id.wake_slot() == first.wake_slot())
        .unwrap();
    let mut one = dispatch.register(store.clone(), first);
    let mut two = dispatch.register(store.clone(), second);
    let version = Some(ReadVersion::try_new(8).unwrap());
    publish(first, version);
    assert_eq!(one.changed().now_or_never(), Some(version));
    assert_eq!(two.changed().now_or_never(), None);
    drop(one);
    publish(second, version);
    assert_eq!(two.changed().now_or_never(), Some(version));
    drop(two);
    publish(first, version);
    let mut next = dispatch.register(store, first);
    assert_eq!(next.changed().now_or_never(), None);
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn remote_output_waiters_wake_on_completion_and_kill() {
    use std::time::Duration;

    use execution_provider::{
        execution_store::Control,
        flush::{FlushKind, FlushPlan},
        namespace::NamespaceName,
    };

    use crate::{
        execution_store_model_tests::fdb_fixture_at, subscriber_tests::start_plan,
        test_support::single_slot_service,
    };

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let prefix = storage_types::ambient::uuid_v4().to_string();
    let (a, cleanup) = fdb_fixture_at(&runtime, prefix.clone());
    let (b, _) = fdb_fixture_at(&runtime, prefix);
    runtime.block_on(async {
        let store = ExecutionStore::new(a);
        let service = single_slot_service(b).await;
        store
            .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
            .await
            .unwrap();
        let board = service.store.wake_board().unwrap();
        for (id, kill) in [(1, false), (2, true)] {
            let mut start = start_plan(id, None);
            let now = TimestampMillis::now();
            start.now = now;
            let StartCommitted::RunHere(mut owner) = store.commit_start(start).await.unwrap()
            else {
                panic!("new owner")
            };
            let address = owner.fence.address();
            assert_ne!(address.wake_slot(), address.output_slot());
            let mut watch = board.subscribe(address.output_slot());
            let publish = async {
                watch.wait_for(|mark| mark.watched()).await.unwrap();
                assert!(board.has_interest(address.output_slot()));
                if kill {
                    store.control(address, Control::Kill, now).await.unwrap();
                } else {
                    let output =
                        Frame::from_bytes(hex::decode("04010000000000027200").unwrap().into())
                            .unwrap();
                    let end = FlushPlan::new(
                        &mut owner,
                        vec![output.clone()],
                        FlushKind::End(output),
                        now,
                    )
                    .unwrap();
                    store.commit_flush(end).await.unwrap();
                }
                watch.changed().await.unwrap();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(service.await_result(address.namespace, address.id), publish)
            })
            .await
            .unwrap();
            assert_eq!(result.unwrap().result.is_err(), kill);
            // A late caller has no new wake to rely on.
            let late = tokio::time::timeout(
                Duration::from_secs(2),
                service.await_result(address.namespace, address.id),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(late.result.is_err(), kill);
        }
    });
    cleanup(&runtime);
}

#[tokio::test]
async fn same_shard_child_does_not_wake_a_different_output_bucket() {
    use crate::test_support::{single_slot_service, sqlite_port};

    let root = tempfile::tempdir().unwrap();
    let service = single_slot_service(sqlite_port(&root).await).await;
    let address = |byte| ExecutionAddress {
        namespace: NamespaceId(1),
        id: ExecutionId {
            routing: RoutingKey(0),
            uuid: [byte; 16],
        },
    };
    let parent = address(1).output_slot();
    let child = address(2).output_slot();
    let waiting = service.invoker.completion(parent).subscribe();
    service.invoker.completion(child).send_replace(());
    assert!(!waiting.has_changed().unwrap());
    service.invoker.completion(parent).send_replace(());
    assert!(waiting.has_changed().unwrap());
}
