//! Owner operations against the disposable FoundationDB fixture.
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

use execution_provider::{
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey},
    execution_port::{ExecutionAttempt as _, ExecutionPort, ExecutionRead},
    execution_record::{EndpointPin, ExecutionTarget},
    execution_store::{ExecutionStore, StartCommitted, StartPlan},
    namespace::NamespaceId,
    service_definition::{HandlerName, ServiceName},
    test_support::recorded_frame,
    wire::{Frame, ProtocolVersion},
};
use storage_types::{
    AttemptDeadlineSource as _, AttemptMode, AttemptPlan, DeadlineClass, TimestampMillis,
};

#[derive(Default)]
struct OwnerProbe {
    lose_reply: AtomicBool,
    events: Mutex<Vec<crate::KvNativeEvent>>,
}
impl crate::KvFaultProbe for OwnerProbe {
    fn fail(&self, _: crate::KvFaultCall) -> Option<storage_types::StorageError> {
        None
    }
    fn replace_commit_answer(&self) -> Option<i32> {
        self.lose_reply
            .swap(false, Ordering::SeqCst)
            .then_some(1021)
    }
    fn observe(&self, event: crate::KvNativeEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn assert_census(events: &[crate::KvNativeEvent], versions: usize, reads: usize, commits: usize) {
    for (kind, expected) in [
        (crate::KvWaveKind::ReadVersion, versions),
        (crate::KvWaveKind::ReadWave, reads),
        (crate::KvWaveKind::Commit, commits),
    ] {
        let actual = events.iter().filter(|event| matches!(event, crate::KvNativeEvent::Wave { kind: observed, .. } if *observed == kind)).count();
        assert_eq!(actual, expected, "{kind:?}: {events:?}");
    }
}

fn start_plan(id: PendingId) -> StartPlan {
    StartPlan {
        namespace_access: None,
        caller: None,
        namespace: NamespaceId(1),
        id,
        target: ExecutionTarget {
            limit_key: None,
            rules: vec![],
            access: execution_provider::limiter::StateAccess::Stateless,
            service: ServiceName::parse("Echo".into()).unwrap(),
            handler: HandlerName::parse("echo".into()).unwrap(),
            key: None,
            scope: None,
            idempotency_key: None,
        },
        pin: EndpointPin {
            endpoint: EndpointId([1; 16]),
            version: ProtocolVersion::negotiate(7, 7).unwrap(),
        },
        input: recorded_frame("input"),
        node: Some(NodeIncarnation([1; 10])),
        now: TimestampMillis::from_timestamp(1000),
        delay_until: None,
        content_type: None,
        set_content_type_if_empty: false,
        retention_ms: 60000,
        random_seed: 1,
    }
}

#[tokio::test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
async fn given_deterministic_start_when_reply_is_lost_then_duplicate_has_one_journal() {
    use futures::FutureExt as _;
    let namespace = storage_types::ambient::uuid_v4().to_string();
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    let probe = Arc::new(OwnerProbe::default());
    let backend = crate::foundationdb::FoundationDbBackend::initialize(
        crate::foundationdb::FoundationDbOptions {
            cluster_file: Some(&cluster),
            cache_read_version_ms: 100,
            subspace_prefix: Some(namespace.as_bytes()),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .with_fault_probe(probe.clone());
    let port = Arc::new(
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap(),
    );
    println!("OWNED_FIXTURE created foundationdb namespace={namespace}");
    let outcome = std::panic::AssertUnwindSafe(async {
        let store = ExecutionStore::new(port.clone());
        let namespace_id = store.create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        ).await.unwrap();
        assert_eq!(namespace_id.0, 1);
        let access = store.lookup_namespace_access(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        ).await.unwrap();
        let start_plan = |id| {
            let mut plan = start_plan(id);
            plan.namespace_access = Some(access);
            plan
        };
        // An unkeyed start publishes without loading an invocation record.
        probe.events.lock().unwrap().clear();
        let mut owned = match store.commit_start(start_plan(PendingId::Versionstamped(RoutingKey(2)))).await.unwrap() {
            StartCommitted::RunHere(owned) => owned,
            _ => panic!("new unkeyed start must return ownership"),
        };
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        assert_eq!(events.iter().filter(|event| matches!(event, crate::KvNativeEvent::Wave { kind: crate::KvWaveKind::Commit, .. })).count(), 1, "{events:?}");
        assert!(!events.iter().any(|event| matches!(event, crate::KvNativeEvent::KeysRead { .. } | crate::KvNativeEvent::RangesRead { .. })), "{events:?}");
        assert!(events.iter().any(|event| matches!(event, crate::KvNativeEvent::AttemptRequested { read_version: storage_types::ReadVersionPolicy::Cached, .. })), "unkeyed publication requests the cached version: {events:?}");
        let address = owned.fence.address();
        let command = recorded_frame("output");
        let entries = vec![command.clone(), Frame::timer_fired(7).unwrap(), Frame::timer_fired(8).unwrap()];
        for lose_reply in [false, true] {
            probe.events.lock().unwrap().clear();
            probe.lose_reply.store(lose_reply, Ordering::SeqCst);
            let plan = execution_provider::flush::FlushPlan::new(&mut owned, entries.clone(), execution_provider::flush::FlushKind::Commands, TimestampMillis::from_timestamp(1001)).unwrap();
            let receipt = store.commit_flush(plan).await.unwrap();
            let events = std::mem::take(&mut *probe.events.lock().unwrap());
            assert_eq!(events.iter().filter(|event| matches!(event, crate::KvNativeEvent::Wave { kind: crate::KvWaveKind::Commit, .. })).count(), 1, "{events:?}");
            assert!(events.iter().any(|event| matches!(event, crate::KvNativeEvent::AttemptRequested { read_version: storage_types::ReadVersionPolicy::Pinned(_), .. })), "{events:?}");
            if !lose_reply {
                assert_census(&events, 0, 0, 1);
                assert!(!events.iter().any(|event| matches!(event, crate::KvNativeEvent::Wave { kind: crate::KvWaveKind::ReadVersion, .. } | crate::KvNativeEvent::KeysRead { .. } | crate::KvNativeEvent::RangesRead { .. })), "pinned flush has no reads: {events:?}");
            } else {
                assert!(events.iter().any(|event| matches!(event, crate::KvNativeEvent::AttemptRequested { read_version: storage_types::ReadVersionPolicy::Fresh, .. })), "unknown reply resolves with a fresh observation: {events:?}");
            }
            owned.committed(receipt);
        }
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).start(port.attempt_deadlines());
        let journal = port.with_attempt(request, move |attempt| Box::pin(async move {
            attempt.load_wave(&[ExecutionRead::Journal { namespace: address.namespace, id: address.id, from: 0, limit: 10 }]).await
        })).await.unwrap();
        assert_eq!(journal.0[0].len(), 7, "both three-entry commits append once despite the lost reply");
        let expected: Vec<_> = entries.iter().chain(&entries).map(|frame| frame.bytes().clone()).collect();
        assert_eq!(&journal.0[0][1..], expected.as_slice());
        // Physical groups cover positions 1..=3 and 4..=6. Exercise reads
        // beginning and ending inside each group as well as across both.
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).start(port.attempt_deadlines());
        let observed = port.with_attempt(request, move |attempt| Box::pin(async move {
            use execution_provider::execution_port::ExecutionPart;
            use storage_types::ReadProtection;
            attempt.load_wave(&[
                ExecutionRead::JournalPage { namespace: address.namespace, id: address.id, from: 2, limit: 1 },
                ExecutionRead::JournalPage { namespace: address.namespace, id: address.id, from: 3, limit: 2 },
                ExecutionRead::Journal { namespace: address.namespace, id: address.id, from: 2, limit: 4 },
                ExecutionRead::Journal { namespace: address.namespace, id: address.id, from: 5, limit: 10 },
                ExecutionRead::Record(address.key(ExecutionPart::Journal(1)), ReadProtection::Snapshot),
                ExecutionRead::Record(address.key(ExecutionPart::Journal(2)), ReadProtection::Snapshot),
                ExecutionRead::Record(address.key(ExecutionPart::Journal(3)), ReadProtection::Snapshot),
                ExecutionRead::Record(address.key(ExecutionPart::Journal(4)), ReadProtection::Snapshot),
                ExecutionRead::Record(address.key(ExecutionPart::Journal(6)), ReadProtection::Snapshot),
            ]).await
        })).await.unwrap();
        assert_eq!(observed.0[0], expected[1..2]);
        assert_eq!(observed.0[1], expected[2..4]);
        assert_eq!(observed.0[2], expected[1..5]);
        assert_eq!(observed.0[3], expected[4..6]);
        for (row, position) in observed.0[4..].iter().zip([1, 2, 3, 4, 6]) {
            assert_eq!(row.as_slice(), &expected[position - 1..position]);
        }
        // A lost terminal reply is recoverable even though the commit left Running.
        let previous = owned.fence;
        let now = TimestampMillis::from_timestamp(12000);
        let renew = execution_provider::flush::FlushPlan::new(&mut owned, vec![], execution_provider::flush::FlushKind::Renew, now).unwrap();
        probe.lose_reply.store(true, Ordering::SeqCst);
        owned.committed(store.commit_flush(renew).await.unwrap());
        assert!(owned.fence.lease_due() > previous.lease_due());
        let end = execution_provider::flush::FlushPlan::new(&mut owned, vec![], execution_provider::flush::FlushKind::End(command.clone()), now).unwrap();
        probe.lose_reply.store(true, Ordering::SeqCst);
        owned.committed(store.commit_flush(end).await.unwrap());
        let execution_provider::execution_store::OutputState::Completed(output) = store.find_output(address).await.unwrap() else { panic!("missing terminal output") };
        assert_eq!(output.result.ok().unwrap(), bytes::Bytes::from_static(b"\"wire\""));
        let mut duplicate = start_plan(PendingId::Known(address.id));
        duplicate.node = None;
        assert!(matches!(store.commit_start(duplicate).await.unwrap(), StartCommitted::Existing(found, _) if found == address));
        let mut queued = start_plan(PendingId::Versionstamped(RoutingKey(11)));
        queued.node = None;
        let StartCommitted::Accepted(ready) = store.commit_start(queued).await.unwrap() else { panic!("expected durable acceptance"); };
        assert!(matches!(store.find_record(ready).await.unwrap().phase, execution_provider::execution_record::ExecutionPhase::Ready));
        let stamp = ready.id.uuid[..12].try_into().unwrap();
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).start(port.attempt_deadlines());
        let rows = port.with_attempt(request, move |attempt| Box::pin(async move {
            let shard = ready.id.routing.shard();
            use execution_provider::execution_port::ExecutionKey;
            use storage_types::ReadProtection::Snapshot;
            attempt.load_wave(&[
                ExecutionRead::Record(ExecutionKey::Ready(ready.namespace, shard, Some(stamp)), Snapshot),
                ExecutionRead::Record(ExecutionKey::WorkHint(ready.namespace, shard), Snapshot),
            ]).await
        })).await.unwrap();
        assert_eq!(rows.0.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1]);
        assert!(store.find_record(ready).await.unwrap().owner_marker.is_none());
        let mut queued = start_plan(PendingId::Versionstamped(RoutingKey(14)));
        queued.node = None;
        let pin = queued.pin;
        let StartCommitted::Accepted(second) = store.commit_start(queued).await.unwrap() else {
            panic!("second invocation must join the shard");
        };
        let now = TimestampMillis::from_timestamp(1001);
        probe.events.lock().unwrap().clear();
        let scan = store.scan_shard(ready.id.routing.shard(), None, 2, now).await.unwrap();
        let version = scan.version.expect("FoundationDB scan returns the shared read version");
        assert!(scan.ready.iter().map(|(address, _, _)| *address).eq([ready, second]));
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        // First read the active namespace hint, then its ready and timer rows.
        assert_census(&events, 1, 2, 0);
        for (address, stamp, _) in scan.ready {
            let claimed = store.commit_claim_at(address, stamp, NodeIncarnation([2; 10]), pin, now, Some(version)).await.unwrap();
            assert!(claimed.is_some(), "queued invocation must be claimed");
            let events = std::mem::take(&mut *probe.events.lock().unwrap());
            assert_census(&events, 0, 1, 1);
            assert!(events.iter().any(|event| matches!(event, crate::KvNativeEvent::AttemptRequested {
                read_version: storage_types::ReadVersionPolicy::Pinned(observed), ..
            } if *observed == version)));
        }

        // A separate owner absorbs duplicate callbacks once even when its flush reply is lost.
        let StartCommitted::RunHere(callback_owner) = store.commit_start(start_plan(PendingId::Versionstamped(RoutingKey(12)))).await.unwrap() else { panic!("expected callback owner"); };
        let callback_address = callback_owner.fence.address();
        let callback = execution_provider::execution_id::CallbackId::try_new(callback_address.id,
            execution_provider::execution_id::SignalIndex::try_new(17).unwrap()).unwrap();
        let value = bytes::Bytes::from_static(b"callback");
        store.complete_callback(callback_address.namespace, callback, Ok(value.clone()), None).await.unwrap();
        store.complete_callback(callback_address.namespace, callback, Ok(value.clone()), None).await.unwrap();
        let mut run = execution_provider::execution_run::ExecutionRun::new(*callback_owner);
        let now = TimestampMillis::from_timestamp(1001);
        let inbound = store.probe_inbound(&[callback_address]).await.unwrap();
        assert_eq!(inbound.ready.len(), 1);
        assert!(inbound.version.is_some());
        let execution_provider::execution_run::RunStep::Flush(plan) = run.apply(execution_provider::execution_run::RunEvent::Probed(inbound.version), now).unwrap() else { panic!("expected inbox flush"); };
        probe.events.lock().unwrap().clear();
        let delivered = run.committed(store.commit_flush(*plan).await.unwrap()).unwrap();
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        assert_census(&events, 0, 1, 1);
        let expected = Frame::signal(execution_provider::wire::NotificationId::Signal(17), Ok(value.clone())).unwrap();
        assert_eq!(delivered.frames.len(), 1);
        assert_eq!(delivered.frames[0].bytes(), expected.bytes());
        // A later duplicate is removed without another delivery or journal entry.
        store.complete_callback(callback_address.namespace, callback, Ok(value), None).await.unwrap();
        let execution_provider::execution_run::RunStep::Flush(plan) = run.apply(execution_provider::execution_run::RunEvent::Notified, now).unwrap() else { panic!("expected duplicate inbox flush"); };
        assert!(run.committed(store.commit_flush(*plan).await.unwrap()).unwrap().frames.is_empty());
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).start(port.attempt_deadlines());
        let rows = port.with_attempt(request, move |attempt| Box::pin(async move {
            attempt.load_wave(&[
                ExecutionRead::Journal { namespace: callback_address.namespace, id: callback_address.id, from: 0, limit: 10 },
                ExecutionRead::Inbound(callback_address.namespace, callback_address.id, storage_types::ReadProtection::Snapshot),
            ]).await
        })).await.unwrap();
        assert_eq!(rows.0[0].len(), 2);
        assert_eq!(&rows.0[0][1], expected.bytes());
        let marker = store.find_record(callback_address).await.unwrap().owner_marker.unwrap();
        assert_eq!(marker.marker.sequence, 2);
        assert!(rows.0[1].is_empty());
        // Also preserve lost-reply recovery for an inbox that delivers a new signal.
        let callback = execution_provider::execution_id::CallbackId::try_new(callback_address.id,
            execution_provider::execution_id::SignalIndex::try_new(19).unwrap()).unwrap();
        let value = bytes::Bytes::from_static(b"lost callback reply");
        store.complete_callback(callback_address.namespace, callback, Ok(value.clone()), None).await.unwrap();
        store.complete_callback(callback_address.namespace, callback, Ok(value.clone()), None).await.unwrap();
        let execution_provider::execution_run::RunStep::Flush(plan) = run.apply(execution_provider::execution_run::RunEvent::Notified, now).unwrap() else { panic!("expected inbox flush"); };
        probe.lose_reply.store(true, Ordering::SeqCst);
        let delivered = run.committed(store.commit_flush(*plan).await.unwrap()).unwrap();
        let expected = Frame::signal(execution_provider::wire::NotificationId::Signal(19), Ok(value.clone())).unwrap();
        assert_eq!(delivered.frames.len(), 1);
        assert_eq!(delivered.frames[0].bytes(), expected.bytes());
        store.complete_callback(callback_address.namespace, callback, Ok(value), None).await.unwrap();
        let execution_provider::execution_run::RunStep::Flush(plan) = run.apply(execution_provider::execution_run::RunEvent::Notified, now).unwrap() else { panic!("expected duplicate inbox flush"); };
        assert!(run.committed(store.commit_flush(*plan).await.unwrap()).unwrap().frames.is_empty());
        // End reads subscribers once, then fetches their target records in one wave.
        let StartCommitted::RunHere(mut ending) = store.commit_start(start_plan(PendingId::Versionstamped(RoutingKey(13)))).await.unwrap() else { panic!("expected ending owner"); };
        let ending_address = ending.fence.address();
        let recipient_generation = run.owned().record.random_seed;
        let request = AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::Transaction).start(port.attempt_deadlines());
        port.with_attempt(request, move |attempt| Box::pin(async move {
            use execution_provider::execution_port::{ExecutionKey, ExecutionWrite};
            attempt.stage_writes(vec![ExecutionWrite::Put(ExecutionKey::Subscriber(ending_address, callback_address.id, 18), bytes::Bytes::from([&[0][..], &recipient_generation.to_be_bytes()].concat()))])
        })).await.unwrap();
        let output = command.clone();
        let plan = execution_provider::flush::FlushPlan::new(&mut ending, vec![], execution_provider::flush::FlushKind::End(output), now).unwrap();
        probe.events.lock().unwrap().clear();
        ending.committed(store.commit_flush(plan).await.unwrap());
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        // Publication raced the pinned read. Only the fresh attempt sees the subscriber.
        let retry = events.iter().position(|event| matches!(event, crate::KvNativeEvent::CommitFailed { native_code: 1020, .. })).expect("pinned attempt conflicts");
        assert_census(&events[..retry], 0, 1, 1);
        assert_census(&events[retry + 1..], 1, 2, 1);
        assert!(matches!(store.find_output(ending_address).await.unwrap(), execution_provider::execution_store::OutputState::Completed(_)));
        // An unknown unkeyed start must not be replayed with another generated ID.
        probe.events.lock().unwrap().clear();
        probe.lose_reply.store(true, Ordering::SeqCst);
        assert!(matches!(store.commit_start(start_plan(PendingId::Versionstamped(RoutingKey(3)))).await, Err(execution_provider::errors::ExecutionError::UnknownOutcome)));
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        assert_eq!(events.iter().filter(|event| matches!(event, crate::KvNativeEvent::Wave { kind: crate::KvWaveKind::Commit, .. })).count(), 1, "unknown unkeyed publication is never replayed: {events:?}");
        let id = ExecutionId { routing: RoutingKey(1), uuid: [9; 16] };
        probe.lose_reply.store(true, Ordering::SeqCst);
        assert!(matches!(store.commit_start(start_plan(PendingId::Known(id))).await.unwrap(), StartCommitted::Existing(..)));
        assert!(matches!(store.commit_start(start_plan(PendingId::Known(id))).await.unwrap(), StartCommitted::Existing(..)));
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).start(port.attempt_deadlines());
        let journal = port.with_attempt(request, move |attempt| Box::pin(async move {
            attempt.load_wave(&[ExecutionRead::Journal { namespace: NamespaceId(1), id, from: 0, limit: 10 }]).await
        })).await.unwrap();
        assert_eq!(journal.0.len(), 1);
        assert_eq!(journal.0[0].len(), 1);
        assert_eq!(&journal.0[0][0], start_plan(PendingId::Known(id)).input.bytes());
        verify_child_delivery(&store, &probe, &command).await;
    }).catch_unwind().await;
    port.backend.delete_namespace_keys().await.unwrap();
    assert!(!port.backend.namespace_has_keys().await.unwrap());
    println!("OWNED_FIXTURE deleted foundationdb namespace={namespace}");
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
async fn given_deleting_namespace_when_grace_passes_then_data_and_hints_are_removed() {
    use std::sync::Arc;

    use bytes::Bytes;
    use execution_provider::{
        execution_id::Shard,
        execution_port::{ExecutionKey, ExecutionWrite},
        execution_store::ExecutionStore,
        namespace::NamespaceName,
    };
    use storage_types::{AttemptDeadlines, Clock, ReadProtection, TimestampMillis};
    let namespace = storage_types::ambient::uuid_v4().to_string();
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    let backend = crate::foundationdb::FoundationDbBackend::initialize(
        crate::foundationdb::FoundationDbOptions {
            cluster_file: Some(&cluster),
            subspace_prefix: Some(namespace.as_bytes()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let port = Arc::new(
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap(),
    );
    let store = ExecutionStore::new(port.clone());
    let name = NamespaceName::try_new("deleted".into()).unwrap();
    let id = store.create_namespace(name.clone()).await.unwrap();
    let request = || {
        AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default())
    };
    ExecutionPort::with_attempt(port.as_ref(), request(), move |attempt| {
        Box::pin(async move {
            attempt.stage_writes(vec![
                ExecutionWrite::Put(
                    ExecutionKey::Address(id, "endpoint".into()),
                    Bytes::from_static(b"value"),
                ),
                ExecutionWrite::Put(ExecutionKey::WorkHint(id, Shard(7)), Bytes::new()),
            ])
        })
    })
    .await
    .unwrap();
    store.delete_namespace(name.clone()).await.unwrap();
    assert!(store.lookup_namespace(name.clone()).await.is_err());
    assert!(store.create_namespace(name.clone()).await.is_err());
    store
        .reap_namespaces(TimestampMillis::from_timestamp(0))
        .await
        .unwrap();
    let early = ExecutionPort::with_attempt(port.as_ref(), request(), move |attempt| {
        Box::pin(async move {
            attempt
                .load_wave(&[ExecutionRead::Record(
                    ExecutionKey::Address(id, "endpoint".into()),
                    ReadProtection::Snapshot,
                )])
                .await
        })
    })
    .await
    .unwrap();
    assert_eq!(early.0[0].len(), 1);
    store.reap_namespaces(port.now() + 100_000).await.unwrap();
    let cleared = ExecutionPort::with_attempt(port.as_ref(), request(), move |attempt| {
        Box::pin(async move {
            attempt
                .load_wave(&[
                    ExecutionRead::Record(
                        ExecutionKey::Address(id, "endpoint".into()),
                        ReadProtection::Snapshot,
                    ),
                    ExecutionRead::Record(
                        ExecutionKey::WorkHint(id, Shard(7)),
                        ReadProtection::Snapshot,
                    ),
                    ExecutionRead::Record(ExecutionKey::Namespace(id), ReadProtection::Snapshot),
                ])
                .await
        })
    })
    .await
    .unwrap();
    assert!(cleared.0.iter().all(Vec::is_empty));
    let recreated = store.create_namespace(name).await.unwrap();
    assert!(recreated.0 > id.0);
}

// Each child ends using the version pinned by its start. Commit the parent
// change in between, so the overlap is deterministic without timing hooks.
async fn verify_child_delivery<P: ExecutionPort + 'static>(
    store: &ExecutionStore<P>,
    probe: &OwnerProbe,
    output: &Frame,
) {
    use execution_provider::{
        execution_record::ExecutionPhase,
        execution_store::{Control, ControlOutcome},
        flush::{FlushKind, FlushPlan},
        notification_effects::Caller,
        wire::NotificationId,
    };

    let now = TimestampMillis::from_timestamp(1001);
    #[derive(Debug, PartialEq, Eq)]
    enum Change {
        Progress,
        Suspend,
        Replace,
    }
    for (index, change) in [Change::Progress, Change::Suspend, Change::Replace]
        .into_iter()
        .enumerate()
    {
        let parent_id = ExecutionId::versionstamped(RoutingKey(200 + index as u64), [8; 10], 0);
        let id = PendingId::Known(parent_id);
        let StartCommitted::RunHere(mut parent) = store.commit_start(start_plan(id)).await.unwrap()
        else {
            panic!("parent must run locally")
        };
        let address = parent.fence.address();
        let mut child_start = start_plan(PendingId::Versionstamped(RoutingKey(210 + index as u64)));
        child_start.caller = Some(Caller {
            id: parent_id,
            generation: parent.record.random_seed,
            completion_id: 7,
        });
        let StartCommitted::RunHere(mut child) = store.commit_start(child_start).await.unwrap()
        else {
            panic!("child must run locally")
        };
        let kind = match change {
            Change::Progress => FlushKind::Commands,
            Change::Suspend => {
                Arc::make_mut(&mut parent.record)
                    .awaiting
                    .push(NotificationId::Completion(7));
                FlushKind::Suspend
            }
            Change::Replace => FlushKind::End(output.clone()),
        };
        let entry = Frame::timer_fired(123).unwrap();
        let plan = FlushPlan::new(&mut parent, vec![entry], kind, now).unwrap();
        parent.committed(store.commit_flush(plan).await.unwrap());
        if change == Change::Replace {
            assert_eq!(
                store.control(address, Control::Purge, now).await.unwrap(),
                ControlOutcome::Done
            );
            let mut replacement = start_plan(id);
            replacement.random_seed = 2;
            assert!(matches!(
                store.commit_start(replacement).await.unwrap(),
                StartCommitted::RunHere(_)
            ));
        }
        let end = FlushPlan::new(&mut child, vec![], FlushKind::End(output.clone()), now).unwrap();
        probe.events.lock().unwrap().clear();
        store.commit_flush(end).await.unwrap();
        let events = std::mem::take(&mut *probe.events.lock().unwrap());
        assert!(
            events.iter().any(|e| matches!(
                e,
                crate::KvNativeEvent::AttemptRequested {
                    read_version: storage_types::ReadVersionPolicy::Pinned(_),
                    ..
                }
            )),
            "child must observe the old parent version"
        );
        let conflicts = events
            .iter()
            .filter(|e| {
                matches!(
                    e,
                    crate::KvNativeEvent::CommitFailed {
                        native_code: 1020,
                        ..
                    }
                )
            })
            .count();
        assert_eq!(
            conflicts,
            usize::from(change != Change::Progress),
            "parent {change:?}: {events:?}"
        );
        let record = store.find_record(address).await.unwrap();
        assert_eq!(
            record.phase == ExecutionPhase::Ready,
            change == Change::Suspend
        );
        assert_eq!(
            store
                .probe_inbound(&[address])
                .await
                .unwrap()
                .ready
                .contains(&address),
            change != Change::Replace
        );
    }
}
