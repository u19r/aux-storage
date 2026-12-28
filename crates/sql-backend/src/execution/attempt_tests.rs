use bytes::Bytes;
use execution_provider::{
    execution_port::{
        ExecutionAttempt, ExecutionKey, ExecutionPort, ExecutionRead, ExecutionWrite,
    },
    namespace::NamespaceId,
};
use storage_types::{
    AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection, StorageError,
};

use crate::{SqlStore, sqlite::SqliteBackend};

#[tokio::test]
async fn catalog_attempt_commits_isolated_names_and_rolls_back_failed_writes() {
    let root = tempfile::tempdir().unwrap();
    let backend = SqliteBackend::initialize(
        root.path()
            .join("execution.db")
            .to_string_lossy()
            .into_owned(),
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store =
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::FOUR, false)
            .await
            .unwrap();
    let request = || {
        AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default())
    };
    ExecutionPort::with_attempt(&store, request(), |attempt| {
        Box::pin(async move {
            attempt.stage_writes(vec![
                ExecutionWrite::Put(
                    ExecutionKey::Address(NamespaceId(1), "same".into()),
                    Bytes::from_static(b"first"),
                ),
                ExecutionWrite::Put(
                    ExecutionKey::Address(NamespaceId(2), "same".into()),
                    Bytes::from_static(b"second"),
                ),
            ])
        })
    })
    .await
    .unwrap();
    let failed: storage_types::StorageResult<()> =
        ExecutionPort::with_attempt(&store, request(), |attempt| {
            Box::pin(async move {
                attempt.stage_writes(vec![ExecutionWrite::Put(
                    ExecutionKey::Address(NamespaceId(1), "same".into()),
                    Bytes::from_static(b"rollback"),
                )])?;
                Err(StorageError::internal("requested rollback"))
            })
        })
        .await;
    assert!(failed.is_err());
    let values = ExecutionPort::with_attempt(&store, request(), |attempt| {
        Box::pin(async move {
            attempt
                .load_wave(&[
                    ExecutionRead::Record(
                        ExecutionKey::Address(NamespaceId(1), "same".into()),
                        ReadProtection::Snapshot,
                    ),
                    ExecutionRead::Record(
                        ExecutionKey::Address(NamespaceId(2), "same".into()),
                        ReadProtection::Snapshot,
                    ),
                ])
                .await
        })
    })
    .await
    .unwrap();
    assert_eq!(
        values.0,
        vec![
            vec![Bytes::from_static(b"first")],
            vec![Bytes::from_static(b"second")]
        ]
    );
}

#[tokio::test]
async fn pending_execution_commit_returns_the_stored_identifier() {
    use execution_provider::{
        execution_id::{ExecutionId, PendingId, RoutingKey},
        execution_port::ExecutionPart,
    };
    let root = tempfile::tempdir().unwrap();
    let backend = SqliteBackend::initialize(
        root.path()
            .join("pending.db")
            .to_string_lossy()
            .into_owned(),
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store =
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::FOUR, false)
            .await
            .unwrap();
    let request = || {
        AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default())
    };
    let (_, commit) = ExecutionPort::with_committed_attempt(&store, request(), |attempt| {
        Box::pin(async move {
            attempt.stage_writes(vec![ExecutionWrite::Put(
                ExecutionKey::Invocation(
                    NamespaceId(1),
                    PendingId::Versionstamped(RoutingKey(42)),
                    ExecutionPart::Record,
                ),
                Bytes::from_static(b"record"),
            )])
        })
    })
    .await
    .unwrap();
    assert!(commit.version.is_none());
    let stamp = commit.versionstamp.unwrap();
    assert_eq!(stamp, [0, 0, 0, 0, 0, 0, 0, 1, 0, 0]);
    let id = ExecutionId::versionstamped(RoutingKey(42), stamp, 0);
    let values = ExecutionPort::with_attempt(&store, request(), move |attempt| {
        Box::pin(async move {
            attempt
                .load_wave(&[ExecutionRead::Record(
                    ExecutionKey::Invocation(
                        NamespaceId(1),
                        PendingId::Known(id),
                        ExecutionPart::Record,
                    ),
                    ReadProtection::Snapshot,
                )])
                .await
        })
    })
    .await
    .unwrap();
    assert_eq!(values.0, vec![vec![Bytes::from_static(b"record")]]);
}

#[tokio::test]
async fn stateless_start_and_end_commit_all_rows_and_recover_the_output() {
    use execution_provider::{
        execution_id::{EndpointId, NodeIncarnation, PendingId, RoutingKey},
        execution_record::{EndpointPin, ExecutionTarget},
        execution_store::{ExecutionStore, OutputState, StartCommitted, StartPlan},
        flush::{FlushKind, FlushPlan},
        service_definition::{HandlerName, ServiceName},
        wire::{Frame, ProtocolVersion},
    };
    let root = tempfile::tempdir().unwrap();
    let backend = SqliteBackend::initialize(
        root.path().join("run.db").to_string_lossy().into_owned(),
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let port =
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::FOUR, false)
            .await
            .unwrap();
    let store = ExecutionStore::new(std::sync::Arc::new(port));
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    let now = storage_types::TimestampMillis::now();
    let plan = StartPlan {
        namespace_access: None,
        caller: None,
        namespace: NamespaceId(1),
        id: PendingId::Versionstamped(RoutingKey(u64::MAX)),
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
            version: ProtocolVersion::V7,
        },
        input: Frame::input(vec![], Bytes::from_static(b"input")).unwrap(),
        node: Some(NodeIncarnation([1; 10])),
        now,
        delay_until: None,
        retention_ms: 60000,
        content_type: Some("application/json".into()),
        set_content_type_if_empty: false,
        random_seed: 1,
    };
    let StartCommitted::RunHere(mut owned) = store.commit_start(plan).await.unwrap() else {
        panic!("start should run here");
    };
    let address = owned.fence.address();
    assert!(matches!(
        store.find_output(address).await.unwrap(),
        OutputState::Pending
    ));
    let output = Frame::from_bytes(Bytes::from_static(
        b"\x04\x01\0\0\0\0\0\x0a\x72\x08\x0a\x06\"wire\"",
    ))
    .unwrap();
    let plan = FlushPlan::new(
        &mut owned,
        vec![output.clone()],
        FlushKind::End(output),
        now,
    )
    .unwrap();
    store.commit_flush(plan).await.unwrap();
    let OutputState::Completed(output) = store.find_output(address).await.unwrap() else {
        panic!("missing output")
    };
    assert_eq!(output.content_type.as_deref(), Some("application/json"));
    assert_eq!(output.result.ok().unwrap(), Bytes::from_static(b"\"wire\""));
}

#[tokio::test]
async fn given_deleting_namespace_when_grace_passes_then_data_and_hints_are_removed() {
    use std::sync::Arc;

    use execution_provider::{
        execution_id::Shard, execution_store::ExecutionStore, namespace::NamespaceName,
    };
    use storage_types::{Clock, TimestampMillis};
    let root = tempfile::tempdir().unwrap();
    let backend = SqliteBackend::initialize(
        root.path()
            .join("namespace.db")
            .to_string_lossy()
            .into_owned(),
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let port = Arc::new(
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::FOUR, false)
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
