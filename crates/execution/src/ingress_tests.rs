use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, EndpointDefinition, TransportKind},
    execution_address::ExecutionAddress,
    execution_id::PendingId,
    execution_record::ExecutionPhase,
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted},
    namespace::NamespaceName,
    service_definition::{
        HandlerDefinition, HandlerName, ServiceDefinition, ServiceKind, ServiceName,
    },
    wire::{Frame, ProtocolMode, ProtocolVersion},
};
use futures::FutureExt as _;
use storage_types::TimestampMillis;

use crate::{
    subscriber_tests::start_plan,
    test_support::{single_slot_service, sqlite_port},
};

#[tokio::test]
async fn delayed_child_stays_scheduled_without_pressuring_a_full_invoker() {
    let root = tempfile::tempdir().unwrap();
    let port = sqlite_port(&root).await;
    let service = single_slot_service(port.clone()).await;
    let store = ExecutionStore::new(port);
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
        panic!("expected parent")
    };
    let mut run = ExecutionRun::new(*owner);
    let now = TimestampMillis::now();
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let occupied = service.invoker.slots.clone().try_acquire_owned().unwrap();
    // One-way Echo.echo command, scheduled for 2100-01-01 UTC.
    let frame = Frame::from_bytes(
        hex::decode("040e0000000000150a044563686f12046563686f2080b08fe6b2775006")
            .unwrap()
            .into(),
    )
    .unwrap();
    let RunStep::Call {
        command,
        index,
        frame,
    } = run.apply(RunEvent::Frame(Ok(Some(frame))), now).unwrap()
    else {
        panic!("expected one-way call")
    };
    let due = TimestampMillis::from_timestamp(4_102_444_800_000);
    let Ok((child, local)) = service
        .invoker
        .prepare_child(run.owned(), index, command)
        .await
    else {
        panic!("prepare delayed child")
    };
    assert!(local.is_none() && child.node.is_none());
    assert_eq!(child.delay_until, Some(due));
    assert!(
        service
            .invoker
            .needs_slot
            .notified()
            .now_or_never()
            .is_none()
    );
    let PendingId::Known(id) = child.id else {
        panic!("expected deterministic child")
    };
    let plan = run.call_plan(frame, child, 6, now).unwrap();
    let receipt = store.commit_flush(plan).await.unwrap();
    assert!(receipt.children.is_empty());
    let record = store
        .find_record(ExecutionAddress { namespace, id })
        .await
        .unwrap();
    assert!(record.phase == ExecutionPhase::Scheduled(due));
    drop(occupied);
    assert_eq!(service.invoker.slots.available_permits(), 1);
}

#[tokio::test]
async fn given_independent_children_when_parent_flushes_then_both_starts_commit_together() {
    let root = tempfile::tempdir().unwrap();
    let store = ExecutionStore::new(sqlite_port(&root).await);
    store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let mut parent = start_plan(10, None);
    parent.now = TimestampMillis::now();
    let StartCommitted::RunHere(owner) = store.commit_start(parent).await.unwrap() else {
        panic!("expected running parent")
    };
    let mut run = ExecutionRun::new(*owner);
    let now = TimestampMillis::now();
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let first = start_plan(11, None);
    let second = start_plan(12, None);
    assert!(first.can_batch_with(&second));
    assert!(!first.can_batch_with(&first));
    let frame = Frame::from_bytes(hex::decode("040d000000000000").unwrap().into()).unwrap();
    run.stage_call(frame.clone(), &first, 6).unwrap();
    run.stage_call(frame, &second, 7).unwrap();
    let receipt = store
        .commit_flush(run.finish_calls(vec![first, second], now).unwrap())
        .await
        .unwrap();
    assert_eq!(receipt.children.len(), 2);
    assert_eq!(receipt.entries.len(), 4);
    assert!(receipt.children[0].fence.address() != receipt.children[1].fence.address());
    for child in &receipt.children {
        let stored = store.find_record(child.fence.address()).await.unwrap();
        assert_eq!(stored.random_seed, child.record.random_seed);
    }
    let committed = run.committed(receipt).unwrap();
    assert_eq!(committed.frames.len(), 2);
}
