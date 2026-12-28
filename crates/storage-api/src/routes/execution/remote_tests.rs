//! A library client that uses this service instead of a native store.
use std::sync::Arc;

use bytes::Bytes;
use execution_sdk::{
    EndpointAddress, EndpointConnection, ExecutionError, Executions, HandlerContext,
    HandlerEndpoint, HandlerError, HandlerTarget, NamespaceName, RegisterFlags, ServiceHandlers,
    StartRequest, TransportKind, test_support::run_handler_programs,
};
use storage::{
    DatabaseManager, DatabaseManagerRuntimeOptions,
    execution::{ExecutionConfig, HandlerListenerSettings, RemoteExecutionSettings, open},
};
use storage_provider::{RemoteCredentialStrategy, RemoteStorageSettings, StorageBackend};

use super::test_support::{make_config, open_service, serve, sqlite_config};

struct RemoteFixture {
    executions: Arc<dyn Executions>,
    service: Arc<execution::ExecutionService>,
    _client: DatabaseManager,
    _root: tempfile::TempDir,
}

impl RemoteFixture {
    async fn open() -> Self {
        let root = tempfile::tempdir().unwrap();
        let (server, service) = open_service(sqlite_config(&root)).await;
        service.start_workers();
        let (admin_url, _) = serve(super::admin::router(service.clone())).await;
        let (ingress_url, _) = serve(super::ingress::router(service.clone())).await;

        let storage = crate::server_router(Arc::new(crate::AppState::new(Arc::new(server))), false);
        let (storage_url, _) = serve(storage).await;
        let mut config = make_config(StorageBackend::Remote);
        config.remote = Some(RemoteStorageSettings {
            endpoint_urls: vec![storage_url],
            region: None,
            tls: false,
            credentials: RemoteCredentialStrategy::DefaultChain,
            timeouts: None,
        });
        let client = DatabaseManager::new_with_config_and_runtime_options(
            config,
            DatabaseManagerRuntimeOptions::builder()
                .enable_database_jobs(false)
                .build(),
        )
        .await
        .unwrap();
        let settings = RemoteExecutionSettings {
            ingress_url,
            admin_url,
            handlers: Some(HandlerListenerSettings {
                bind: "127.0.0.1:0".parse().unwrap(),
                public_url: None,
            }),
        };
        let executions = open(
            &client,
            ExecutionConfig {
                remote: Some(settings),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        Self {
            executions,
            service,
            _client: client,
            _root: root,
        }
    }

    async fn close(self) {
        self.executions.shutdown().await;
        self.service.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn given_a_remote_store_when_programs_run_then_they_behave_as_in_process() {
    let fixture = RemoteFixture::open().await;
    run_handler_programs(fixture.executions.as_ref()).await;
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn given_a_remote_store_when_the_catalog_changes_then_listings_match() {
    let fixture = RemoteFixture::open().await;
    let executions = &fixture.executions;
    let namespace = NamespaceName::try_new("catalog".into()).unwrap();
    executions.create_namespace(&namespace).await.unwrap();
    executions.create_namespace(&namespace).await.unwrap();
    let echo = ServiceHandlers::stateless("Echo")
        .handler("echo", |_: HandlerContext, body: Bytes| async move {
            Ok::<_, HandlerError>(body)
        });
    let endpoint = HandlerEndpoint::builder("catalog").service(echo).build();
    let endpoint = Arc::new(endpoint.unwrap_or_else(|error| panic!("{error}")));

    let served = executions
        .serve(&namespace, endpoint.clone(), RegisterFlags::default())
        .await
        .unwrap();
    assert!(served.created);
    let again = executions
        .serve(&namespace, endpoint, RegisterFlags::default())
        .await
        .unwrap();
    assert!(!again.created);
    assert!(again.id == served.id);

    let endpoints = executions.list_endpoints(&namespace).await.unwrap();
    assert_eq!(endpoints.len(), 1);
    assert!(endpoints[0].id == served.id);
    assert!(endpoints[0].transport == TransportKind::Http2);
    let services = executions.list_services(&namespace).await.unwrap();
    assert_eq!(services.len(), 1);
    assert_eq!(services[0].name.as_str(), "Echo");
    assert_eq!(services[0].handlers[0].as_str(), "echo");

    executions
        .retire_endpoint(&namespace, served.id)
        .await
        .unwrap();
    assert!(
        executions
            .list_services(&namespace)
            .await
            .unwrap()
            .is_empty()
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn given_a_remote_store_when_requests_fail_then_errors_keep_their_kind() {
    let fixture = RemoteFixture::open().await;
    let executions = &fixture.executions;
    let namespace = NamespaceName::try_new("errors".into()).unwrap();
    let request = || {
        let target = HandlerTarget::parse("Missing", "run").unwrap();
        StartRequest::new(namespace.clone(), target, Bytes::new())
    };
    assert!(matches!(
        executions.start(request()).await,
        Err(ExecutionError::NamespaceNotFound)
    ));
    executions.create_namespace(&namespace).await.unwrap();
    assert!(matches!(
        executions.start(request()).await,
        Err(ExecutionError::ServiceNotFound)
    ));
    let unreachable = EndpointConnection {
        address: EndpointAddress::parse("http://127.0.0.1:1").unwrap(),
        transport: TransportKind::Http1,
        headers: Vec::new(),
    };
    let registered = executions
        .register_endpoint(&namespace, unreachable, RegisterFlags::default())
        .await;
    assert!(matches!(
        registered,
        Err(ExecutionError::EndpointUnavailable(_))
    ));
    fixture.close().await;
}
