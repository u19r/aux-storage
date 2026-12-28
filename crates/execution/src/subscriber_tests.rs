use std::sync::Arc;

use execution_provider::{
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey, Shard},
    execution_port::{ExecutionAttempt, ExecutionPort, ExecutionRead},
    execution_record::{EndpointPin, ExecutionTarget},
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted, StartPlan},
    flush::{FlushKind, FlushPlan},
    limiter::StateAccess,
    namespace::NamespaceId,
    notification_effects::Caller,
    service_definition::{HandlerName, ServiceName},
    wire::{Frame, ProtocolVersion},
};
use storage_types::{
    AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection, TimestampMillis,
};

pub(super) fn start_plan(id: u8, caller: Option<Caller>) -> StartPlan {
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
            access: StateAccess::Stateless,
            service: ServiceName::parse("Echo".into()).unwrap(),
            handler: HandlerName::parse("echo".into()).unwrap(),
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
        now: TimestampMillis::from_timestamp(1),
        delay_until: None,
        retention_ms: 1000,
        content_type: None,
        set_content_type_if_empty: false,
        random_seed: 1,
    }
}

pub(super) async fn verify_duplicate_subscribers<P: ExecutionPort + 'static>(port: Arc<P>) {
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    let StartCommitted::RunHere(mut child) = store.commit_start(start_plan(1, None)).await.unwrap()
    else {
        panic!("child owner")
    };
    let child_address = child.fence.address();
    // The first completion must leave another page for the fanout timer.
    for id in 2..=67 {
        let StartCommitted::RunHere(parent) =
            store.commit_start(start_plan(id, None)).await.unwrap()
        else {
            panic!("parent owner")
        };
        let caller = Caller {
            id: parent.fence.address().id,
            completion_id: 7,
            generation: 1,
        };
        if id == 2 {
            let mut run = ExecutionRun::new(*parent);
            run.start_attempt(ProtocolVersion::V7, TimestampMillis::from_timestamp(1))
                .unwrap();
            let frame = Frame::from_bytes(
                hex::decode("040d0000000000100a044563686f12046563686f50065807")
                    .unwrap()
                    .into(),
            )
            .unwrap();
            let RunStep::Call {
                command: _, frame, ..
            } = run
                .apply(
                    RunEvent::Frame(Ok(Some(frame))),
                    TimestampMillis::from_timestamp(1),
                )
                .unwrap()
            else {
                panic!("call command")
            };
            let plan = run
                .call_plan(
                    frame,
                    start_plan(1, Some(caller)),
                    6,
                    TimestampMillis::from_timestamp(1),
                )
                .unwrap();
            let receipt = store.commit_flush(plan).await.unwrap();
            run.committed(receipt).unwrap();
        } else if id % 2 == 1 {
            let mut run = ExecutionRun::new(*parent);
            run.start_attempt(ProtocolVersion::V7, TimestampMillis::from_timestamp(1))
                .unwrap();
            let target = child_address.id.to_text();
            let mut payload = vec![10, target.len() as u8];
            payload.extend_from_slice(target.as_bytes());
            payload.extend_from_slice(&[88, 7]);
            let mut bytes = vec![4, 18, 0, 0];
            bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            bytes.extend(payload);
            let frame = Frame::from_bytes(bytes.into()).unwrap();
            let RunStep::Flush(plan) = run
                .apply(
                    RunEvent::Frame(Ok(Some(frame))),
                    TimestampMillis::from_timestamp(1),
                )
                .unwrap()
            else {
                panic!("attach command must flush")
            };
            let receipt = store.commit_flush(*plan).await.unwrap();
            assert!(receipt.response.is_none());
            run.committed(receipt).unwrap();
        } else {
            assert!(
                matches!(store.commit_start(start_plan(1, Some(caller))).await.unwrap(), StartCommitted::Existing(address, _) if address == child_address)
            );
        }
    }
    // Purging a recipient must invalidate registrations retained by other
    // executions.
    for id in [3u8, 4u8] {
        let address = ExecutionAddress {
            id: ExecutionId {
                routing: RoutingKey(0),
                uuid: [id; 16],
            },
            ..child_address
        };
        store
            .control(
                address,
                execution_provider::execution_store::Control::Kill,
                TimestampMillis::from_timestamp(1),
            )
            .await
            .unwrap();
        store
            .control(
                address,
                execution_provider::execution_store::Control::Purge,
                TimestampMillis::from_timestamp(1),
            )
            .await
            .unwrap();
        let mut replacement = start_plan(id, None);
        replacement.random_seed = 2;
        store.commit_start(replacement).await.unwrap();
    }
    let output =
        Frame::from_bytes(bytes::Bytes::from_static(&[4, 1, 0, 0, 0, 0, 0, 2, 114, 0])).unwrap();
    let end = FlushPlan::new(
        &mut child,
        vec![output.clone()],
        FlushKind::End(output),
        TimestampMillis::from_timestamp(1),
    )
    .unwrap();
    store.commit_flush(end).await.unwrap();
    let scan = store
        .scan_shard(Shard(0), None, 1000, TimestampMillis::from_timestamp(1))
        .await
        .unwrap();
    assert!(
        !scan
            .timers
            .iter()
            .any(|timer| timer.address == child_address
                && timer.kind == execution_provider::execution_transition::TimerKind::Retention)
    );
    let fanout = scan
        .timers
        .into_iter()
        .find(|timer| {
            timer.address == child_address
                && timer.kind
                    == execution_provider::execution_transition::TimerKind::CompletionFanout
        })
        .expect("remaining subscribers retain fanout work");
    store
        .fire_timer(
            fanout,
            TimestampMillis::from_timestamp(1),
            scan.version,
            None,
        )
        .await
        .unwrap();
    let scan = store
        .scan_shard(Shard(0), None, 1000, TimestampMillis::from_timestamp(1))
        .await
        .unwrap();
    assert!(
        scan.timers
            .iter()
            .any(|timer| timer.address == child_address
                && timer.kind == execution_provider::execution_transition::TimerKind::Retention)
    );
    assert!(
        !scan
            .timers
            .iter()
            .any(|timer| timer.address == child_address
                && timer.kind
                    == execution_provider::execution_transition::TimerKind::CompletionFanout)
    );
    let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
        .start(AttemptDeadlines::default());
    let rows = port
        .with_attempt(request, move |attempt| {
            Box::pin(async move {
                attempt
                    .load_wave(&[ExecutionRead::Subscribers(
                        child_address,
                        ReadProtection::Snapshot,
                    )])
                    .await
            })
        })
        .await
        .unwrap();
    assert!(
        rows.0[0].is_empty(),
        "delivered subscriber registrations must be deleted"
    );
    // Registering after completion must deliver the stored output immediately.
    let StartCommitted::RunHere(parent) = store.commit_start(start_plan(68, None)).await.unwrap()
    else {
        panic!("late parent owner")
    };
    store
        .commit_start(start_plan(
            1,
            Some(Caller {
                id: parent.fence.address().id,
                completion_id: 7,
                generation: 1,
            }),
        ))
        .await
        .unwrap();
    for id in 2..=68 {
        let address = ExecutionAddress {
            namespace: NamespaceId(1),
            id: ExecutionId {
                routing: RoutingKey(0),
                uuid: [id; 16],
            },
        };
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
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
        if id == 3 || id == 4 {
            assert!(
                rows.0[0].is_empty(),
                "reused recipient must not receive old completion"
            );
            continue;
        }
        let [stamp, frame] = rows.0[0].as_slice() else {
            panic!("subscriber {id} must receive one stamped completion")
        };
        assert_eq!(stamp.len(), 12);
        let expected = if id <= 67 && id % 2 == 1 {
            Frame::attached(7, Ok(bytes::Bytes::new()))
        } else {
            Frame::call_result(7, Ok(bytes::Bytes::new()))
        }
        .unwrap();
        assert_eq!(frame, expected.bytes());
    }
}

pub(super) async fn verify_inbound_byte_limit<P: ExecutionPort + 'static>(port: Arc<P>) {
    use execution_provider::execution_id::{CallbackId, SignalIndex};
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    let StartCommitted::RunHere(owner) = store.commit_start(start_plan(90, None)).await.unwrap()
    else {
        panic!("expected callback owner");
    };
    let address = owner.fence.address();
    let callback =
        |index| CallbackId::try_new(address.id, SignalIndex::try_new(index).unwrap()).unwrap();
    let value = bytes::Bytes::from(vec![1; 1024 * 1024]);
    for _ in 0..5 {
        store
            .complete_callback(address.namespace, callback(17), Ok(value.clone()), None)
            .await
            .unwrap();
    }
    store
        .complete_callback(
            address.namespace,
            callback(18),
            Ok(bytes::Bytes::from_static(b"last")),
            None,
        )
        .await
        .unwrap();
    let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead)
        .start(port.attempt_deadlines());
    let batch = port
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
    // Three complete frames fit. The fourth is lookahead. Neither the fifth
    // copy nor the awaited sixth notification belongs to the first page.
    assert_eq!(batch.0[0].len(), 2 * 4);
    let mut run = ExecutionRun::new(*owner);
    for index in [17, 18] {
        let RunStep::Flush(plan) = run
            .apply(RunEvent::Notified, TimestampMillis::from_timestamp(2))
            .unwrap()
        else {
            panic!("expected inbox read");
        };
        let delivered = run
            .committed(store.commit_flush(*plan).await.unwrap())
            .unwrap();
        assert_eq!(delivered.frames.len(), 1);
        assert!(
            matches!(delivered.frames[0].notification_id(ProtocolVersion::V7).unwrap(),
            Some(execution_provider::wire::NotificationId::Signal(id)) if id == index)
        );
    }
    assert_eq!(store.find_record(address).await.unwrap().entries, 3);
    assert!(
        store
            .probe_inbound(&[address])
            .await
            .unwrap()
            .ready
            .is_empty()
    );
}

#[test]
fn given_sqlite_when_duplicate_child_completes_then_subscribers_receive_output() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    runtime.block_on(async {
        let port = crate::test_support::sqlite_port(&root).await;
        verify_inbound_byte_limit(port.clone()).await;
        verify_duplicate_subscribers(port).await;
    });
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_duplicate_child_completes_then_subscribers_receive_output() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(verify_inbound_byte_limit(port.clone()));
    runtime.block_on(verify_duplicate_subscribers(port));
    cleanup(&runtime);
}
