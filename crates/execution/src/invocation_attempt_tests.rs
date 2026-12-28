use execution_provider::{
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted},
    namespace::NamespaceName,
    wire::{Frame, MessageKind, ProtocolVersion},
};
use storage_types::TimestampMillis;

use crate::{
    endpoint_stream::EndpointStream, errors::AttemptError, invocation_attempt::Session,
    subscriber_tests::start_plan, test_support::sqlite_port,
};

fn frame(hex: &str) -> Frame {
    Frame::from_bytes(hex::decode(hex).unwrap().into()).unwrap()
}

#[tokio::test]
async fn parallel_results_only_become_visible_with_their_own_commit() {
    let root = tempfile::tempdir().unwrap();
    let store = ExecutionStore::new(sqlite_port(&root).await);
    store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let mut start = start_plan(1, None);
    let now = TimestampMillis::now();
    start.now = now;
    let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
        panic!("expected owner")
    };
    let mut run = ExecutionRun::new(*owner);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let first = frame("04110000000000025801");
    let proposal = frame("00058000000000050801720137");
    assert!(matches!(
        run.apply(RunEvent::Frame(Ok(Some(first))), now).unwrap(),
        RunStep::Continue
    ));
    let RunStep::Flush(plan) = run.apply(RunEvent::Frame(Ok(Some(proposal))), now).unwrap() else {
        panic!("start the first commit immediately")
    };
    assert!(run.committing_run_result());
    let second = frame("04110000000000025805");
    let second_result = frame("00050000000000050805720137");
    assert!(run.prepare_run(&second));
    assert!(run.prepare_run(&second_result));
    assert!(!run.prepare_run(&second_result));
    assert!(!run.prepare_run(&frame("0003000000000000")));
    assert_eq!(run.owned().journal.len(), 1);

    let receipt = store.commit_flush(*plan).await.unwrap();
    let first_reply = run.committed(receipt).unwrap();
    assert_eq!(first_reply.frames.len(), 1);
    assert_eq!(
        first_reply.frames[0].header().kind(),
        MessageKind::ProposeRunCompletionAck
    );
    assert_eq!(run.owned().journal.len(), 3);
    assert!(run.has_prepared_results());
    let RunStep::Flush(plan) = run.apply(RunEvent::StreamPending, now).unwrap() else {
        panic!("commit the prepared result with the new owner marker")
    };
    let receipt = store.commit_flush(*plan).await.unwrap();
    let second_reply = run.committed(receipt).unwrap();
    assert_eq!(second_reply.frames.len(), 1);
    assert_eq!(
        second_reply.frames[0].header().kind(),
        MessageKind::RunResult
    );
    assert!(!run.has_prepared_results());
    assert_eq!(run.owned().journal.len(), 5);
    assert_eq!(run.owned().journal[3].bytes(), second.bytes());
    let replay = run.start_attempt(ProtocolVersion::V7, now).unwrap();
    assert_eq!(replay.frames.len(), 6);
}

#[tokio::test]
async fn given_stalled_operation_when_lease_lapses_then_ready_result_is_abandoned() {
    use std::time::Duration;

    use execution_provider::constants::{EXECUTION_LEASE_MS, LEASE_SELF_FENCE_MS};

    use crate::invocation_attempt::before_cutoff;

    let root = tempfile::tempdir().unwrap();
    let store = ExecutionStore::new(sqlite_port(&root).await);
    store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let safe = EXECUTION_LEASE_MS - LEASE_SELF_FENCE_MS;
    let mut start = start_plan(1, None);
    start.now = TimestampMillis::now() - safe + 1_000;
    let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
        panic!("expected owner")
    };
    let budget = Duration::from_secs(10);
    assert!(matches!(
        before_cutoff(&owner, budget, async { 1 }).await,
        Ok(Some(1))
    ));
    // The task loses its thread, and the operation is ready when it returns.
    let stalled = async { std::thread::sleep(Duration::from_millis(1_100)) };
    assert!(matches!(
        before_cutoff(&owner, budget, stalled).await,
        Err(AttemptError::Abandoned)
    ));
}

#[tokio::test]
async fn given_extreme_reported_error_when_attempt_fails_then_execution_leaves_running() {
    use execution_provider::{
        constants::MAX_ENTRY_BYTES, errors::RunFailure, execution_record::ExecutionPhase,
        retry_policy::ResolvedRetryPolicy, wire::Failure,
    };

    use crate::{invocation_attempt::fail_attempt, test_support::single_slot_service};

    let root = tempfile::tempdir().unwrap();
    let port = sqlite_port(&root).await;
    let service = single_slot_service(port.clone()).await;
    let store = ExecutionStore::new(port);
    store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let latest = TimestampMillis::from_timestamp(i64::MAX);
    // The SDK chooses the delay and the message. Behavior 0 retries, 2 fails.
    for (id, behavior, delay, length, expected) in [
        (1, 0, Some(u64::MAX), 5, ExecutionPhase::BackingOff(latest)),
        (2, 2, None, MAX_ENTRY_BYTES, ExecutionPhase::Paused),
    ] {
        let mut start = start_plan(id, None);
        start.now = TimestampMillis::now();
        start.node = Some(service.invoker.node);
        let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
            panic!("expected owner")
        };
        let address = owner.fence.address();
        let mut run = ExecutionRun::new(*owner);
        run.start_attempt(ProtocolVersion::V7, TimestampMillis::now())
            .unwrap();
        let reported = RunFailure::Reported {
            failure: Failure::new(500, "x".repeat(length)),
            next_retry_delay: delay,
            behavior,
        };
        let policy = ResolvedRetryPolicy::resolve(None, None);
        fail_attempt(&service.invoker, &mut run, policy, Some(reported)).await;
        assert!(store.find_record(address).await.unwrap().phase == expected);
    }
}

#[tokio::test]
async fn delayed_store_never_releases_prepared_replies_before_commit() {
    use std::time::Duration;

    use execution_provider::{
        errors::{EndpointFault, RunFailure},
        execution_store::Control,
    };
    use tokio::{sync::mpsc, time::timeout};

    use crate::{
        endpoint_stream::ResponseBody,
        interleaved_test_support::{Interleaved, Writers},
        test_support::single_slot_service,
    };

    for kill in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let port = Interleaved::new(sqlite_port(&root).await, Writers::Serialized);
        let service = single_slot_service(port.clone()).await;
        let store = ExecutionStore::new(port.clone());
        store
            .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
            .await
            .unwrap();
        let mut start = start_plan(1, None);
        start.now = TimestampMillis::now();
        start.node = Some(service.invoker.node);
        let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
            panic!("expected owner")
        };
        let address = owner.fence.address();
        let mut wake = service.invoker.owner_wake(address);
        let mut run = ExecutionRun::new(*owner);
        let version = ProtocolVersion::V7;
        run.start_attempt(version, TimestampMillis::now()).unwrap();

        let (sdk, chunks) = mpsc::channel(1);
        let (sender, mut replies) = mpsc::channel(2);
        let first = hex::decode("0411000000000002580100058000000000050801720137").unwrap();
        sdk.send(Ok(bytes::Bytes::from(first))).await.unwrap();
        let remaining = sender.clone();
        let competing = port.clone();
        port.before_commit(async move {
            // A single-slot channel forces the session to consume the next
            // command, its proposal and the following error while we wait.
            sdk.send(Ok(frame("04110000000000025805").into_bytes()))
                .await
                .unwrap();
            sdk.send(Ok(frame("00050000000000050805720137").into_bytes()))
                .await
                .unwrap();
            sdk.send(Err(EndpointFault::Transport)).await.unwrap();
            drop(sdk.reserve().await.unwrap());
            assert_eq!(remaining.capacity(), 2);
            if kill {
                store
                    .control(address, Control::Kill, TimestampMillis::now())
                    .await
                    .unwrap();
            } else {
                competing.lose_reply();
            }
        });

        let timeouts = service.invoker.timeouts(&Default::default(), None);
        let mut session = Session::new(
            &service.invoker,
            &mut run,
            timeouts,
            (
                EndpointStream::accept(ResponseBody::Test(chunks), Some(sender)),
                version,
            ),
            None,
        );
        let result = timeout(Duration::from_secs(5), session.drive(&mut wake))
            .await
            .unwrap();
        if kill {
            assert!(matches!(result, Err(AttemptError::Abandoned)));
            assert_eq!(run.owned().journal.len(), 1);
            assert!(replies.try_recv().is_err());
        } else {
            assert!(matches!(
                result,
                Err(AttemptError::Reported(RunFailure::Stream(
                    EndpointFault::Transport
                )))
            ));
            assert_eq!(run.owned().journal.len(), 5);
            for kind in [MessageKind::ProposeRunCompletionAck, MessageKind::RunResult] {
                let frame = Frame::from_bytes(replies.try_recv().unwrap()).unwrap();
                assert_eq!(frame.header().kind(), kind);
            }
            assert!(replies.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn parallel_results_share_a_commit_without_waiting_for_a_slow_sibling() {
    use std::time::Duration;

    use execution_provider::{errors::EndpointFault, wire::FrameReader};
    use tokio::{sync::mpsc, time::timeout};

    use crate::{endpoint_stream::ResponseBody, test_support::single_slot_service};

    let root = tempfile::tempdir().unwrap();
    let port = sqlite_port(&root).await;
    let service = single_slot_service(port.clone()).await;
    let store = ExecutionStore::new(port);
    store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let mut start = start_plan(1, None);
    start.node = Some(service.invoker.node);
    start.now = TimestampMillis::now();
    let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
        panic!("expected owner")
    };
    let mut wake = service.invoker.owner_wake(owner.fence.address());
    let mut run = ExecutionRun::new(*owner);
    let version = ProtocolVersion::V7;
    run.start_attempt(version, TimestampMillis::now()).unwrap();
    let (sdk, chunks) = mpsc::channel(8);
    let (sender, mut replies) = mpsc::channel(1);
    for input in [
        "04110000000000025801",
        "04110000000000025805",
        "04110000000000025806",
        "00058000000000050801720137",
        "00050000000000050805720137",
    ] {
        sdk.send(Ok(frame(input).into_bytes())).await.unwrap();
    }
    let timeouts = service.invoker.timeouts(&Default::default(), None);
    let mut session = Session::new(
        &service.invoker,
        &mut run,
        timeouts,
        (
            EndpointStream::accept(ResponseBody::Test(chunks), Some(sender)),
            version,
        ),
        None,
    );
    let drive = session.drive(&mut wake);
    tokio::pin!(drive);
    timeout(Duration::from_secs(2), async {
        let chunk = tokio::select! {
            _ = &mut drive => panic!("unexpected early completion"),
            chunk = replies.recv() => chunk.unwrap(),
        };
        let mut reader = FrameReader::default();
        reader.push(chunk);
        for kind in [MessageKind::ProposeRunCompletionAck, MessageKind::RunResult] {
            assert_eq!(reader.take_frame().unwrap().unwrap().header().kind(), kind);
        }
        assert!(reader.finish().unwrap().is_none());
        sdk.send(Err(EndpointFault::Transport)).await.unwrap();
        assert!(drive.await.is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn local_reply_matches_durable_output_and_never_wins_against_kill() {
    use execution_provider::execution_store::Control;
    use tokio::sync::{mpsc, oneshot};

    use crate::{
        endpoint_stream::ResponseBody,
        interleaved_test_support::{Interleaved, Writers},
        test_support::single_slot_service,
    };

    for kill in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let port = Interleaved::new(sqlite_port(&root).await, Writers::Serialized);
        let service = single_slot_service(port.clone()).await;
        let store = ExecutionStore::new(port.clone());
        store
            .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
            .await
            .unwrap();
        let mut start = start_plan(1, None);
        start.now = TimestampMillis::now();
        start.node = Some(service.invoker.node);
        let StartCommitted::RunHere(owner) = store.commit_start(start).await.unwrap() else {
            panic!("expected owner")
        };
        let address = owner.fence.address();
        let mut wake = service.invoker.owner_wake(address);
        let mut run = ExecutionRun::new(*owner);
        let version = ProtocolVersion::V7;
        run.start_attempt(version, TimestampMillis::now()).unwrap();
        let (sdk, chunks) = mpsc::channel(2);
        for message in ["040100000000000572030a0137", "0003000000000000"] {
            sdk.send(Ok(frame(message).into_bytes())).await.unwrap();
        }
        let (reply, local) = oneshot::channel();
        let competing = port.clone();
        port.before_commit(async move {
            if kill {
                store
                    .control(address, Control::Kill, TimestampMillis::now())
                    .await
                    .unwrap();
            } else {
                competing.lose_reply();
            }
        });
        let timeouts = service.invoker.timeouts(&Default::default(), None);
        let outcome = Session::new(
            &service.invoker,
            &mut run,
            timeouts,
            (
                EndpointStream::accept(ResponseBody::Test(chunks), None),
                version,
            ),
            Some(reply),
        )
        .drive(&mut wake)
        .await;
        if kill {
            assert!(matches!(outcome, Err(AttemptError::Abandoned)));
            assert!(local.await.is_err());
        } else {
            assert!(matches!(outcome, Ok(None)));
            let direct = local.await.unwrap();
            let stored = service
                .find_output(address.namespace, address.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(direct.result.as_ref().ok().unwrap().as_ref(), b"7");
            assert_eq!(direct.result.ok(), stored.result.ok());
            assert_eq!(direct.content_type, stored.content_type);
            assert_eq!(direct.idempotency_expires, stored.idempotency_expires);
        }
    }
}

#[tokio::test]
async fn given_child_calls_when_stream_is_ready_or_pending_then_only_independent_ready_calls_share_commit()
 {
    use std::time::Duration;

    use execution_provider::{
        endpoint::{EndpointAddress, EndpointConnection, EndpointDefinition, TransportKind},
        errors::EndpointFault,
        service_definition::{
            HandlerDefinition, HandlerName, ServiceDefinition, ServiceKind, ServiceName,
        },
        wire::ProtocolMode,
    };
    use tokio::{sync::mpsc, time::timeout};

    use crate::{
        endpoint_stream::ResponseBody,
        interleaved_test_support::{Interleaved, Writers},
        test_support::single_slot_service,
    };
    for mode in [0, 1, 2] {
        let root = tempfile::tempdir().unwrap();
        let port = Interleaved::new(sqlite_port(&root).await, Writers::Serialized);
        let service = single_slot_service(port.clone()).await;
        let store = ExecutionStore::new(port.clone());
        let namespace = store
            .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
            .await
            .unwrap();
        let definition = EndpointDefinition {
            min_protocol_version: 7,
            max_protocol_version: 7,
            sdk_version: None,
            connection: EndpointConnection {
                address: EndpointAddress::parse("http://localhost").unwrap(),
                transport: TransportKind::Http1,
                headers: vec![],
            },
            mode: ProtocolMode::RequestResponse,
            version: ProtocolVersion::V7,
            services: vec![ServiceDefinition {
                name: ServiceName::parse("Echo".into()).unwrap(),
                kind: ServiceKind::Stateless,
                options: Default::default(),
                ingress_private: false,
                handlers: vec![HandlerDefinition {
                    name: HandlerName::parse("echo".into()).unwrap(),
                    access: None,
                    options: Default::default(),
                    input: None,
                    output: None,
                }],
            }],
        };
        let registered = store
            .register_endpoint(namespace, definition, Default::default())
            .await
            .unwrap();

        let mut parent = start_plan(1, None);
        parent.pin.endpoint = registered.id;
        parent.node = Some(service.invoker.node);
        parent.now = TimestampMillis::now();
        let StartCommitted::RunHere(owner) = store.commit_start(parent).await.unwrap() else {
            panic!("expected parent");
        };
        let mut wake = service.invoker.owner_wake(owner.fence.address());
        let commits = port.committed_writes();
        let mut run = ExecutionRun::new(*owner);
        run.start_attempt(ProtocolVersion::V7, TimestampMillis::now())
            .unwrap();
        let (sdk, chunks) = mpsc::channel(8);
        let (sender, mut replies) = mpsc::channel(8);
        // Scheduled sends never dispatch a local child. The duplicate key in
        // mode 2 makes the second send depend on the first committed start.
        let first = if mode == 2 {
            frame("040e0000000000180a044563686f12046563686f2080b08fe6b27750063a0178")
        } else {
            frame("040e0000000000150a044563686f12046563686f2080b08fe6b2775006")
        };
        let mut second_bytes = first.bytes().to_vec();
        // Notification index is the byte immediately before the optional key.
        let notification = if mode == 2 {
            second_bytes.len() - 4
        } else {
            second_bytes.len() - 1
        };
        second_bytes[notification] = 7;
        let second = Frame::from_bytes(second_bytes.into()).unwrap();
        sdk.send(Ok(first.into_bytes())).await.unwrap();
        if mode == 1 {
            let later = sdk.clone();
            port.before_commit(async move {
                later.send(Ok(second.into_bytes())).await.unwrap();
                later.send(Err(EndpointFault::Transport)).await.unwrap();
            });
        } else {
            sdk.send(Ok(second.into_bytes())).await.unwrap();
            sdk.send(Err(EndpointFault::Transport)).await.unwrap();
        }
        let timeouts = service.invoker.timeouts(&Default::default(), None);
        let outcome = timeout(
            Duration::from_secs(5),
            Session::new(
                &service.invoker,
                &mut run,
                timeouts,
                (
                    EndpointStream::accept(ResponseBody::Test(chunks), Some(sender)),
                    ProtocolVersion::V7,
                ),
                None,
            )
            .drive(&mut wake),
        )
        .await
        .unwrap();
        assert!(outcome.is_err());
        assert_eq!(run.owned().journal.len(), 5);
        assert_eq!(
            port.committed_writes() - commits,
            if mode == 0 { 1 } else { 2 }
        );
        let mut reader = execution_provider::wire::FrameReader::default();
        let mut received = Vec::new();
        while let Ok(chunk) = replies.try_recv() {
            reader.push(chunk);
            while let Some(frame) = reader.take_frame().unwrap() {
                received.push(frame);
            }
        }
        assert_eq!(received.len(), 2);
        assert_eq!(received[0].bytes(), run.owned().journal[2].bytes());
        assert_eq!(received[1].bytes(), run.owned().journal[4].bytes());
        assert!(reader.finish().unwrap().is_none());
    }
}
