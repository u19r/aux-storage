use std::sync::Arc;

use execution_provider::{
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey, Shard},
    execution_port::{ExecutionAttempt, ExecutionPort, ExecutionRead},
    execution_record::{EndpointPin, ExecutionTarget},
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted, StartPlan},
    limiter::StateAccess,
    namespace::NamespaceId,
    notification_effects::Caller,
    service_definition::{HandlerName, ServiceName},
    wire::{Frame, ProtocolVersion},
};
use storage_types::{
    AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection, TimestampMillis,
};

fn start_plan(id: u8, caller: Option<Caller>) -> StartPlan {
    StartPlan {
        namespace_access: None,
        namespace: NamespaceId(1),
        caller,
        id: PendingId::Known(ExecutionId {
            routing: RoutingKey(0),
            uuid: [id; 16],
        }),
        target: ExecutionTarget {
            limit_key: None,
            rules: vec![],
            access: StateAccess::Workflow {
                run: false,
                lazy: true,
            },
            service: ServiceName::parse("Echo".into()).unwrap(),
            handler: HandlerName::parse("echo".into()).unwrap(),
            key: Some("object".into()),
            scope: None,
            idempotency_key: Some("object".into()),
        },
        pin: EndpointPin {
            endpoint: EndpointId([1; 16]),
            version: ProtocolVersion::V7,
        },
        input: Frame::input(vec![], bytes::Bytes::from_static(b"input")).unwrap(),
        node: Some(NodeIncarnation([1; 10])),
        now: TimestampMillis::from_timestamp(1),
        delay_until: None,
        retention_ms: 1000,
        content_type: None,
        set_content_type_if_empty: false,
        random_seed: 1,
    }
}

// Family 6: workflow promises cross the wire and commit with their journal
// entry.
fn command(kind: u16, id: u8) -> Frame {
    let mut payload = vec![10, 5, b'r', b'e', b'a', b'd', b'y'];
    if kind == 0x040b {
        payload.extend_from_slice(&[18, 0]);
    }
    payload.extend_from_slice(&[88, id]);
    let mut bytes = Vec::from(kind.to_be_bytes());
    bytes.extend_from_slice(&[0, 0]);
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    Frame::from_bytes(bytes.into()).unwrap()
}

async fn apply<P: ExecutionPort + 'static>(
    store: &ExecutionStore<P>,
    run: &mut ExecutionRun,
    frame: Frame,
) -> Option<Frame> {
    apply_at(store, run, frame, TimestampMillis::from_timestamp(1)).await
}

async fn apply_at<P: ExecutionPort + 'static>(
    store: &ExecutionStore<P>,
    run: &mut ExecutionRun,
    frame: Frame,
    now: TimestampMillis,
) -> Option<Frame> {
    let RunStep::Flush(plan) = run.apply(RunEvent::Frame(Ok(Some(frame))), now).unwrap() else {
        panic!("workflow command must flush")
    };
    let receipt = store.commit_flush(*plan).await.unwrap();
    let response = receipt.response.clone();
    run.committed(receipt).unwrap();
    response
}

pub(super) async fn verify_promises<P: ExecutionPort + 'static>(port: Arc<P>) {
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    let mut runs = Vec::new();
    for id in 1..=67 {
        let StartCommitted::RunHere(owner) =
            store.commit_start(start_plan(id, None)).await.unwrap()
        else {
            panic!("workflow owner")
        };
        let mut run = ExecutionRun::new(*owner);
        run.start_attempt(ProtocolVersion::V7, TimestampMillis::from_timestamp(1))
            .unwrap();
        assert!(apply(&store, &mut run, command(0x0409, 7)).await.is_none());
        runs.push(run);
    }
    // Waiters outlive their recipient until the promise is completed.
    let replaced = runs[1].owned().fence.address();
    let now = TimestampMillis::from_timestamp(1);
    store
        .control(
            replaced,
            execution_provider::execution_store::Control::Kill,
            now,
        )
        .await
        .unwrap();
    store
        .control(
            replaced,
            execution_provider::execution_store::Control::Purge,
            now,
        )
        .await
        .unwrap();
    let mut replacement = start_plan(2, None);
    replacement.random_seed = 2;
    store.commit_start(replacement).await.unwrap();
    let resubscribed = runs[2].owned().fence.address();
    store
        .control(
            resubscribed,
            execution_provider::execution_store::Control::Kill,
            now,
        )
        .await
        .unwrap();
    store
        .control(
            resubscribed,
            execution_provider::execution_store::Control::Purge,
            now,
        )
        .await
        .unwrap();
    let mut replacement = start_plan(3, None);
    replacement.random_seed = 2;
    let StartCommitted::RunHere(replacement) = store.commit_start(replacement).await.unwrap()
    else {
        panic!("replacement waiter owner")
    };
    let mut replacement = ExecutionRun::new(*replacement);
    replacement.start_attempt(ProtocolVersion::V7, now).unwrap();
    assert!(
        apply(&store, &mut replacement, command(0x0409, 7))
            .await
            .is_none()
    );
    let run = &mut runs[0];
    assert_eq!(
        apply(&store, run, command(0x040a, 8))
            .await
            .unwrap()
            .bytes(),
        Frame::promise_peek(8, None).unwrap().bytes()
    );
    // The main workflow must preserve pages resolved by a shared handler.
    let mut workflow = start_plan(200, None);
    workflow.target.access = StateAccess::Workflow {
        run: true,
        lazy: true,
    };
    let StartCommitted::RunHere(workflow) = store.commit_start(workflow).await.unwrap() else {
        panic!("workflow owner")
    };
    let workflow_address = workflow.fence.address();
    let now = TimestampMillis::from_timestamp(1);
    store
        .control(
            workflow_address,
            execution_provider::execution_store::Control::Kill,
            now,
        )
        .await
        .unwrap();
    let mut immediate = start_plan(201, None);
    immediate.retention_ms = 0;
    let StartCommitted::RunHere(immediate) = store.commit_start(immediate).await.unwrap() else {
        panic!("shared handler owner")
    };
    let immediate = immediate.fence.address();
    store
        .control(
            immediate,
            execution_provider::execution_store::Control::Kill,
            now,
        )
        .await
        .unwrap();
    let due = TimestampMillis::from_timestamp(1002);
    assert_eq!(
        apply_at(&store, run, command(0x040b, 9), due)
            .await
            .unwrap()
            .bytes(),
        Frame::promise_completed(9, Ok(())).unwrap().bytes()
    );
    assert!(matches!(
        store
            .control(
                workflow_address,
                execution_provider::execution_store::Control::Purge,
                due
            )
            .await
            .unwrap(),
        execution_provider::execution_store::ControlOutcome::Conflict
    ));
    use execution_provider::execution_transition::TimerKind;
    // Both expired records fill the page. Even immediate cleanup must wait.
    let blocked = store.scan_shard(Shard(0), None, 2, due).await.unwrap();
    assert_eq!(blocked.timers.len(), 2);
    for timer in blocked.timers {
        assert!(timer.kind == TimerKind::Retention);
        store
            .fire_timer(timer, due, blocked.version, None)
            .await
            .unwrap();
    }
    // A fresh saturated scanner can only read one timer.
    let page = store.scan_shard(Shard(0), None, 0, due).await.unwrap();
    let timer = page.timers.into_iter().next().expect("pending timer");
    assert!(timer.kind == TimerKind::PromiseFanout);
    store
        .fire_timer(timer, due, page.version, None)
        .await
        .unwrap();
    let scan = store
        .scan_shard(Shard(0), None, 1000, due + 1000)
        .await
        .unwrap();
    assert!(
        !scan
            .timers
            .iter()
            .any(|timer| timer.kind == TimerKind::PromiseFanout)
    );
    let cleanup = scan
        .timers
        .into_iter()
        .find(|timer| timer.address == immediate && timer.kind == TimerKind::Retention)
        .expect("deferred cleanup");
    store
        .fire_timer(cleanup, due + 1000, scan.version, None)
        .await
        .unwrap();
    assert!(matches!(
        store.find_record(immediate).await,
        Err(execution_provider::errors::ExecutionError::NotFound)
    ));
    for (kind, index) in [(0x0409, 10u8), (0x040a, 11u8)] {
        let expected = if kind == 0x0409 {
            Frame::promise_value(10, Ok(bytes::Bytes::new()))
        } else {
            Frame::promise_peek(11, Some(Ok(bytes::Bytes::new())))
        }
        .unwrap();
        assert_eq!(
            apply(&store, run, command(kind, index))
                .await
                .unwrap()
                .bytes(),
            expected.bytes()
        );
    }
    let rejected = Frame::promise_completed(
        12,
        Err(execution_provider::wire::Failure::new(
            409,
            "promise already completed",
        )),
    )
    .unwrap();
    assert_eq!(
        apply(&store, run, command(0x040b, 12))
            .await
            .unwrap()
            .bytes(),
        rejected.bytes()
    );
    assert!(matches!(
        store
            .control(
                workflow_address,
                execution_provider::execution_store::Control::Purge,
                TimestampMillis::from_timestamp(1001)
            )
            .await
            .unwrap(),
        execution_provider::execution_store::ControlOutcome::Done
    ));
    // Attaching to an absent invocation returns a durable public rejection.
    let target = ExecutionId {
        routing: RoutingKey(0),
        uuid: [99; 16],
    }
    .to_text();
    let mut payload = vec![10, target.len() as u8];
    payload.extend_from_slice(target.as_bytes());
    payload.extend_from_slice(&[88, 13]);
    let mut bytes = vec![4, 18, 0, 0];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    let expected = Frame::attached(
        13,
        Err(execution_provider::wire::Failure::new(
            404,
            "invocation not found",
        )),
    )
    .unwrap();
    assert_eq!(
        apply(&store, run, Frame::from_bytes(bytes.into()).unwrap())
            .await
            .unwrap()
            .bytes(),
        expected.bytes()
    );
    for id in 1..=67 {
        let address = ExecutionAddress {
            namespace: NamespaceId(1),
            id: ExecutionId {
                routing: RoutingKey(0),
                uuid: [id; 16],
            },
        };
        let rows = inbound(&port, address).await;
        if id == 2 {
            assert!(
                rows.is_empty(),
                "reused waiter must not receive old promise result"
            );
            continue;
        }
        assert_eq!(
            rows.len(),
            2,
            "one stamped promise delivery per waiter {id}"
        );
        assert_eq!(
            rows[1],
            Frame::promise_value(7, Ok(bytes::Bytes::new()))
                .unwrap()
                .bytes()
        );
    }
}

/// Suspends `waiters` shared handlers on an unresolved promise, one more than
/// a cleanup page holds, then removes the workflow.
pub(super) async fn given_pending_waiters_when_workflow_is_removed_then_each_receives_a_failure<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    use execution_provider::{
        constants::NOTIFY_FANOUT_LIMIT,
        errors::ExecutionError,
        execution_store::{Control, ControlOutcome},
        execution_transition::TimerKind,
        namespace::NamespaceName,
        wire::Failure,
    };
    let store = ExecutionStore::new(port.clone());
    let now = TimestampMillis::from_timestamp(1);
    let waiters = NOTIFY_FANOUT_LIMIT as u8 + 1;
    for purge in [false, true] {
        let name = format!("removed-{purge}");
        let namespace = store
            .create_namespace(NamespaceName::try_new(name).unwrap())
            .await
            .unwrap();
        let in_namespace = |id, run| {
            let mut plan = start_plan(id, None);
            plan.namespace = namespace;
            plan.target.access = StateAccess::Workflow { run, lazy: true };
            plan
        };
        let StartCommitted::RunHere(workflow) =
            store.commit_start(in_namespace(200, true)).await.unwrap()
        else {
            panic!("workflow owner")
        };
        let workflow = workflow.fence.address();
        let mut addresses = Vec::new();
        for id in 1..=waiters {
            let StartCommitted::RunHere(owner) =
                store.commit_start(in_namespace(id, false)).await.unwrap()
            else {
                panic!("waiter owner")
            };
            addresses.push(owner.fence.address());
            let mut run = ExecutionRun::new(*owner);
            run.start_attempt(ProtocolVersion::V7, now).unwrap();
            assert!(apply(&store, &mut run, command(0x0409, 7)).await.is_none());
        }
        store.control(workflow, Control::Kill, now).await.unwrap();
        let due = if purge {
            let outcome = store.control(workflow, Control::Purge, now).await.unwrap();
            assert_eq!(outcome, ControlOutcome::Accepted, "one page remains");
            now
        } else {
            now + 1000
        };
        let mut pages = 0;
        while store.find_record(workflow).await.is_ok() {
            pages += 1;
            assert!(pages <= 2, "cleanup must finish after the last page");
            let scan = store
                .scan_shard(Shard(0), Some(NamespaceId(namespace.0 - 1)), 100, due)
                .await
                .unwrap();
            let timer = scan
                .timers
                .into_iter()
                .find(|timer| timer.address == workflow && timer.kind == TimerKind::Retention)
                .expect("cleanup continues on its timer");
            store.fire_timer(timer, due, None, None).await.unwrap();
        }
        assert!(matches!(
            store.find_record(workflow).await,
            Err(ExecutionError::NotFound)
        ));
        let expected =
            Frame::promise_value(7, Err(Failure::new(410, "workflow was removed"))).unwrap();
        for address in addresses {
            let rows = inbound(&port, address).await;
            assert_eq!(rows.len(), 2, "one stamped failure per waiter");
            assert_eq!(rows[1], expected.bytes());
        }
    }
}

/// A shared handler starts to wait while the workflow is being removed.
/// Postgres reads and deletes the promise tables in separate statements.
#[cfg(feature = "postgres")]
pub(super) async fn given_open_wait_when_workflow_is_removed_then_waiter_is_not_lost<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    use execution_provider::{
        execution_store::{Control, ControlOutcome},
        namespace::NamespaceName,
        wire::Failure,
    };

    use crate::interleaved_test_support::{Interleaved, Writers};

    let raw = port.clone();
    let port = Interleaved::new(port, Writers::Concurrent);
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(NamespaceName::try_new("removing".into()).unwrap())
        .await
        .unwrap();
    let now = TimestampMillis::from_timestamp(1);
    let mut workflow = start_plan(200, None);
    workflow.namespace = namespace;
    workflow.target.access = StateAccess::Workflow {
        run: true,
        lazy: true,
    };
    let StartCommitted::RunHere(workflow) = store.commit_start(workflow).await.unwrap() else {
        panic!("workflow owner")
    };
    let workflow = workflow.fence.address();
    store.control(workflow, Control::Kill, now).await.unwrap();
    let mut waiter = start_plan(1, None);
    waiter.namespace = namespace;
    let StartCommitted::RunHere(waiter) = store.commit_start(waiter).await.unwrap() else {
        panic!("waiter owner")
    };
    let address = waiter.fence.address();
    let mut run = ExecutionRun::new(*waiter);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let remover = ExecutionStore::new(port.clone());
    let (sender, removing) = tokio::sync::oneshot::channel();
    port.before_commit(async move {
        let purge =
            tokio::spawn(async move { remover.control(workflow, Control::Purge, now).await });
        // The purge must wait for the open transaction, which holds the object.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(sender.send(purge).is_ok());
    });
    assert!(apply(&store, &mut run, command(0x0409, 7)).await.is_none());
    let outcome = removing.await.unwrap().await.unwrap().unwrap();
    assert_eq!(outcome, ControlOutcome::Done);
    let expected = Frame::promise_value(7, Err(Failure::new(410, "workflow was removed"))).unwrap();
    let rows = inbound(&raw, address).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1], expected.bytes());
}

async fn inbound<P: ExecutionPort + 'static>(
    port: &Arc<P>,
    address: ExecutionAddress,
) -> Vec<bytes::Bytes> {
    let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
        .start(AttemptDeadlines::default());
    port.with_attempt(request, move |attempt| {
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
    .unwrap()
    .0
    .remove(0)
}

#[test]
fn given_sqlite_when_workflow_promise_completes_then_all_waiters_receive_value() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    runtime.block_on(async {
        let port = crate::test_support::sqlite_port(&root).await;
        verify_promises(port.clone()).await;
        given_pending_waiters_when_workflow_is_removed_then_each_receives_a_failure(port).await;
    });
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_workflow_promise_completes_then_all_waiters_receive_value() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(verify_promises(port.clone()));
    runtime.block_on(
        given_pending_waiters_when_workflow_is_removed_then_each_receives_a_failure(port),
    );
    cleanup(&runtime);
}
