use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    routing::get,
};
use serde::Deserialize;
use storage::DatabaseManager;
#[cfg(feature = "foundationdb")]
use storage_provider::StorageBackend;
use storage_provider::StorageConfig;
use tower::ServiceExt;

#[cfg(feature = "foundationdb")]
use super::test_support::make_config;
use super::test_support::open_service;
#[cfg(feature = "sqlite")]
use super::test_support::sqlite_config;

#[derive(Deserialize)]
struct Registration {
    id: String,
}
#[derive(Deserialize)]
struct Services {
    services: Vec<Service>,
}
#[derive(Deserialize)]
struct Service {
    name: String,
    revision: u32,
    ty: String,
}

async fn open_node(config: StorageConfig) -> (DatabaseManager, Router) {
    let (manager, service) = open_service(config).await;
    (manager, super::admin::router(service))
}

async fn call(app: &Router, method: &str, path: &str, body: String) -> (StatusCode, Vec<u8>) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    (
        status,
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
}

async fn register(app: &Router, uri: &str, flags: &str) -> (StatusCode, Vec<u8>) {
    call(
        app,
        "POST",
        "/catalog/deployments",
        format!(r#"{{"uri":"{uri}","use_http_11":true{flags}}}"#),
    )
    .await
}

async fn assert_catalog_contract(config: StorageConfig) {
    let (first_manager, first) = open_node(config.clone()).await;
    let (second_manager, second) = open_node(config).await;
    let count = Arc::new(AtomicUsize::new(0));
    let manifest = Arc::new(std::sync::RwLock::new(
        include_str!("../../../../execution-provider/fixtures/service-manifest.json").to_owned(),
    ));
    let mock_count = Arc::clone(&count);
    let mock_manifest = Arc::clone(&manifest);
    let mock = Router::new().route(
        "/{*path}",
        get(move || {
            let count = Arc::clone(&mock_count);
            let manifest = Arc::clone(&mock_manifest);
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                manifest.read().unwrap().clone()
            }
        }),
    );
    let (uri, server) = super::test_support::serve(mock).await;
    assert_eq!(
        call(&first, "PUT", "/namespaces/catalog", String::new())
            .await
            .0,
        StatusCode::CREATED
    );
    let default_service = execution::ExecutionService::try_new(
        second_manager.execution_store().unwrap(),
        execution::request_signer::RequestSigner::load(None)
            .await
            .unwrap(),
        Some(execution_provider::namespace::NamespaceName::try_new("catalog".to_owned()).unwrap()),
        super::mounts::settings(&Default::default()),
    )
    .await
    .unwrap();
    let default_app = super::admin::router(Arc::new(default_service));
    assert!(
        call(&default_app, "GET", "/deployments", String::new())
            .await
            .0
            .is_success()
    );
    let (status, body) = register(&first, &uri, "").await;
    assert_eq!(status, StatusCode::CREATED);
    let original: Registration = serde_json::from_slice(&body).unwrap();
    let (status, body) = register(&second, &uri, "").await;
    assert_eq!(status, StatusCode::OK);
    let duplicate: Registration = serde_json::from_slice(&body).unwrap();
    assert_eq!(original.id, duplicate.id);
    assert_eq!(count.load(Ordering::SeqCst), 2);
    let read_services = || async {
        let (status, body) = call(&second, "GET", "/catalog/services", String::new()).await;
        assert!(status.is_success());
        serde_json::from_slice::<Services>(&body).unwrap().services
    };
    let services = read_services().await;
    assert_eq!(services[0].name, "WireFacts20261219");
    let revision = services[0].revision;
    assert!(
        register(&first, &uri, r#", "force":true,"dry_run":true"#)
            .await
            .0
            .is_success()
    );
    assert_eq!(read_services().await[0].revision, revision);
    assert!(
        register(&first, &uri, r#", "force":true"#)
            .await
            .0
            .is_success()
    );
    assert!(read_services().await[0].revision > revision);
    let original_manifest = manifest.read().unwrap().clone();
    let extra = original_manifest.replace(
        r#""services":["#,
        r#""services":[{"name":"Omitted","ty":"SERVICE","handlers":[{"name":"test"}]},"#,
    );
    *manifest.write().unwrap() = extra;
    assert_eq!(
        register(&first, &uri, r#", "force":true"#).await.0,
        StatusCode::OK
    );
    assert_eq!(read_services().await.len(), 2);
    *manifest.write().unwrap() = original_manifest;
    assert_eq!(
        register(&first, &uri, r#", "force":true"#).await.0,
        StatusCode::OK
    );
    assert_eq!(read_services().await.len(), 1);
    let changed_manifest = manifest
        .read()
        .unwrap()
        .replace("\"SERVICE\"", "\"VIRTUAL_OBJECT\"");
    *manifest.write().unwrap() = changed_manifest;
    // A different address bypasses duplicate registration and checks the
    // changed service type.
    let changed_uri = format!("{uri}/changed");
    assert_eq!(
        register(&first, &changed_uri, "").await.0,
        StatusCode::CONFLICT
    );
    assert!(
        register(&first, &changed_uri, r#", "breaking":true"#)
            .await
            .0
            .is_success()
    );
    assert_eq!(read_services().await[0].ty, "VirtualObject");
    let changed: Registration =
        serde_json::from_slice(&register(&second, &changed_uri, "").await.1).unwrap();
    assert_eq!(
        call(
            &first,
            "DELETE",
            &format!("/catalog/deployments/{}", changed.id),
            String::new()
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert!(
        call(
            &first,
            "DELETE",
            &format!("/catalog/deployments/{}", original.id),
            String::new()
        )
        .await
        .0
        .is_success()
    );
    assert!(read_services().await.is_empty());
    assert_eq!(
        call(&first, "DELETE", "/namespaces/catalog", String::new())
            .await
            .0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        call(&second, "DELETE", "/namespaces/catalog", String::new())
            .await
            .0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        call(&second, "GET", "/catalog/services", String::new())
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    server.abort();
    first_manager.shutdown_background_services().await.unwrap();
    second_manager.shutdown_background_services().await.unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn given_sqlite_nodes_when_catalog_changes_then_http_reads_agree() {
    let directory = tempfile::tempdir().unwrap();
    let config = sqlite_config(&directory);
    assert_catalog_contract(config).await;
}

#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires TEST_FDB_CLUSTER_FILE for an owned FoundationDB fixture"]
async fn given_foundationdb_nodes_when_catalog_changes_then_http_reads_agree() {
    let mut config = make_config(StorageBackend::FoundationDb);
    config.foundationdb = Some(storage_provider::FoundationDbSettings {
        cluster_file: Some(
            std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned"),
        ),
        subspace_prefix: Some(format!("catalog-http-{}", uuid::Uuid::new_v4())),
        ..Default::default()
    });
    assert_catalog_contract(config).await;
}

#[cfg(all(feature = "sqlite", feature = "foundationdb"))]
#[tokio::test]
#[ignore = "requires three SDK images and owned FoundationDB"]
async fn given_sdk_images_when_registering_then_both_catalogs_discover_counter() {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = sqlite_config(&directory);
    let mut fdb = make_config(StorageBackend::FoundationDb);
    fdb.foundationdb = Some(storage_provider::FoundationDbSettings {
        cluster_file: Some(std::env::var("TEST_FDB_CLUSTER_FILE").expect("use owned fixture")),
        subspace_prefix: Some(format!("sdk-{}", uuid::Uuid::new_v4())),
        ..Default::default()
    });
    let ports = std::env::var("EXECUTION_SDK_TEST_PORTS").expect("use execution SDK fixture");
    assert_eq!(ports.split(',').count(), 3);
    for config in [sqlite, fdb] {
        let (manager, app) = open_node(config).await;
        for (name, port) in ["node", "java", "rust"].into_iter().zip(ports.split(',')) {
            let port = port.parse::<u16>().unwrap();
            let namespace = format!("/namespaces/{name}");
            assert_eq!(
                call(&app, "PUT", &namespace, String::new()).await.0,
                StatusCode::CREATED
            );
            let request = format!(r#"{{"uri":"http://127.0.0.1:{port}"}}"#);
            let (status, _) = call(&app, "POST", &format!("/{name}/deployments"), request).await;
            assert_eq!(status, StatusCode::CREATED, "{name}");
            let (status, body) =
                call(&app, "GET", &format!("/{name}/services"), String::new()).await;
            assert_eq!(status, StatusCode::OK);
            let services: Services = serde_json::from_slice(&body).unwrap();
            assert!(
                services
                    .services
                    .iter()
                    .any(|service| service.name == "Counter" && service.ty == "VirtualObject")
            );
        }
        manager.shutdown_background_services().await.unwrap();
    }
}

async fn assert_rule_contract(config: StorageConfig) {
    let (manager, app) = open_node(config).await;
    assert_eq!(
        call(&app, "PUT", "/namespaces/rules", String::new())
            .await
            .0,
        StatusCode::CREATED
    );
    let store = manager.execution_store().unwrap();
    let name = execution_provider::namespace::NamespaceName::try_new("rules".into()).unwrap();
    let namespace = store.lookup_namespace(name.clone()).await.unwrap();
    let service = execution::ExecutionService::try_new(
        store.clone(),
        execution::request_signer::RequestSigner::load(None)
            .await
            .unwrap(),
        None,
        super::mounts::settings(&Default::default()),
    )
    .await
    .unwrap();
    assert!(
        service
            .resolve_limits(namespace, Some("orders"), None)
            .await
            .unwrap()
            .is_empty()
    );
    service
        .put_rule(
            name.clone(),
            execution_provider::rules::ConcurrencyRule {
                pattern: "orders".into(),
                capacity: 2,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        service
            .resolve_limits(namespace, Some("orders"), None)
            .await
            .unwrap()[0]
            .capacity,
        2
    );
    assert_eq!(
        call(
            &app,
            "PUT",
            "/rules/limits/orders/*",
            r#"{"capacity":3}"#.into()
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(store.list_rules(namespace).await.unwrap().len(), 2);
    assert_eq!(
        call(
            &app,
            "PUT",
            "/rules/limits/orders/bad!",
            r#"{"capacity":3}"#.into()
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&app, "DELETE", "/rules/limits/orders/*", String::new())
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(store.list_rules(namespace).await.unwrap().len(), 1);
    service.delete_rule(name, "orders".into()).await.unwrap();
    assert!(
        service
            .resolve_limits(namespace, Some("orders"), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        service
            .resolve_limits(namespace, None, None)
            .await
            .unwrap()
            .is_empty()
    );
    manager.shutdown_background_services().await.unwrap();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn given_sqlite_when_rules_change_then_catalog_and_local_cache_follow() {
    let directory = tempfile::tempdir().unwrap();
    assert_rule_contract(sqlite_config(&directory)).await;
}

#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires TEST_FDB_CLUSTER_FILE for an owned FoundationDB fixture"]
async fn given_foundationdb_when_rules_change_then_catalog_and_local_cache_follow() {
    let mut config = make_config(StorageBackend::FoundationDb);
    config.foundationdb = Some(storage_provider::FoundationDbSettings {
        cluster_file: Some(
            std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned"),
        ),
        subspace_prefix: Some(format!("rules-http-{}", uuid::Uuid::new_v4())),
        ..Default::default()
    });
    assert_rule_contract(config).await;
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn oversized_sdk_reply_pauses_without_appending_or_retrying() {
    use execution_provider::{
        execution_address::ExecutionAddress,
        execution_record::ExecutionPhase,
        namespace::NamespaceName,
        service_definition::{HandlerName, ServiceName},
        wire::ProtocolVersion,
    };
    let directory = tempfile::tempdir().unwrap();
    let (manager, service) = open_service(sqlite_config(&directory)).await;
    let namespace = NamespaceName::try_new("catalog".into()).unwrap();
    service.create_namespace(namespace.clone()).await.unwrap();
    let mock = Router::new().route(
        "/{*path}",
        get(|| async {
            include_str!("../../../../execution-provider/fixtures/service-manifest.json")
        })
        .post(|| async {
            // Advertise a payload one byte beyond the protocol ceiling.
            let mut header = vec![4, 1, 0, 0];
            header.extend_from_slice(
                &(execution_provider::constants::MAX_ENTRY_BYTES as u32 + 1).to_be_bytes(),
            );
            (
                [("content-type", ProtocolVersion::V9.content_type())],
                header,
            )
        }),
    );
    let (uri, server) = super::test_support::serve(mock).await;
    let admin = super::admin::router(service.clone());
    assert_eq!(register(&admin, &uri, "").await.0, StatusCode::CREATED);
    let started = service
        .start(execution::StartRequest {
            namespace: namespace.clone(),
            service: ServiceName::parse("WireFacts20261219".into()).unwrap(),
            handler: HandlerName::parse("echo".into()).unwrap(),
            key: None,
            scope: None,
            limit_key: None,
            idempotency_key: None,
            headers: vec![],
            body: Default::default(),
            delay: None,
        })
        .await
        .unwrap();
    let address = ExecutionAddress {
        namespace: service.namespace_id(namespace).await.unwrap(),
        id: started.id,
    };
    let store = manager.execution_store().unwrap();
    let record = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let record = store.find_record(address).await.unwrap();
            if !matches!(record.phase, ExecutionPhase::Running(_)) {
                break record;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(record.phase, ExecutionPhase::Paused));
    assert_eq!((record.entries, record.retries), (1, 0));
    let path = format!("/catalog/invocations/{}", started.id);
    for (method, suffix) in [("PATCH", "/restart-as-new"), ("DELETE", "?mode=purge")] {
        assert_eq!(
            call(&admin, method, &format!("{path}{suffix}"), String::new())
                .await
                .0,
            StatusCode::CONFLICT
        );
    }
    assert!(matches!(
        store.find_record(address).await.unwrap().phase,
        ExecutionPhase::Paused
    ));
    service.shutdown().await;
    manager.shutdown_background_services().await.unwrap();
    server.abort();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn delayed_send_retry_reports_original_execution_time() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Scheduled {
        invocation_id: String,
        execution_time: String,
        status: String,
    }

    let directory = tempfile::tempdir().unwrap();
    let (manager, service) = open_service(sqlite_config(&directory)).await;
    let admin = super::admin::router(service.clone());
    let ingress = super::ingress::router(service.clone());
    let mock = Router::new().route(
        "/{*path}",
        get(|| async {
            include_str!("../../../../execution-provider/fixtures/service-manifest.json")
        }),
    );
    let (uri, server) = super::test_support::serve(mock).await;
    assert_eq!(
        call(&admin, "PUT", "/namespaces/catalog", String::new())
            .await
            .0,
        StatusCode::CREATED
    );
    assert_eq!(register(&admin, &uri, "").await.0, StatusCode::CREATED);
    let mut responses = vec![];
    for delay in ["5m", "7m"] {
        let response = ingress
            .clone()
            .oneshot(
                Request::post(format!(
                    "/catalog/WireFacts20261219/echo/send?delay={delay}"
                ))
                .header("content-type", "application/json")
                .header("idempotency-key", "retry")
                .body(Body::from("7"))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        responses.push(
            serde_json::from_slice::<Scheduled>(
                &to_bytes(response.into_body(), 1024).await.unwrap(),
            )
            .unwrap(),
        );
    }
    assert_eq!(responses[0].status, "Accepted");
    assert_eq!(responses[1].status, "PreviouslyAccepted");
    assert_eq!(responses[0].invocation_id, responses[1].invocation_id);
    assert_eq!(responses[0].execution_time, responses[1].execution_time);
    let id = &responses[0].invocation_id;
    let lookup = "/catalog/restate/output";
    let mut target = serde_json::json!({
        "target": "idempotentInvocation",
        "service": "WireFacts20261219",
        "handler": "echo",
        "idempotencyKey": "retry",
    });
    assert_eq!(
        call(&ingress, "GET", &format!("{lookup}/{id}"), String::new())
            .await
            .0
            .as_u16(),
        470
    );
    assert_eq!(
        call(&ingress, "POST", lookup, target.to_string())
            .await
            .0
            .as_u16(),
        470
    );
    assert_eq!(
        call(
            &ingress,
            "POST",
            &format!("{lookup}/{id}"),
            target.to_string()
        )
        .await
        .0,
        StatusCode::METHOD_NOT_ALLOWED
    );
    target["scope"] = "other".into();
    assert_eq!(
        call(&ingress, "POST", lookup, target.to_string()).await.0,
        StatusCode::NOT_FOUND
    );
    target["scope"] = "".into();
    assert_eq!(
        call(&ingress, "POST", lookup, target.to_string()).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(&ingress, "POST", lookup, "{}".into()).await.0,
        StatusCode::BAD_REQUEST
    );
    service.shutdown().await;
    manager.shutdown_background_services().await.unwrap();
    server.abort();
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn given_recorded_sdk_exchange_when_invoking_echo_then_the_original_body_returns() {
    use execution_provider::wire::{FrameReader, MessageKind, ProtocolVersion};

    let samples: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../execution-provider/fixtures/exchanges.json"
    ))
    .unwrap();
    let reply = hex::decode(samples["echoResponse"].as_str().unwrap()).unwrap();
    let endpoint = Router::new()
        .route(
            "/discover",
            get(|| async {
                // This mock consumes the entire request before replying.
                include_str!("../../../../execution-provider/fixtures/service-manifest.json")
                    .replace("BIDI_STREAM", "REQUEST_RESPONSE")
            }),
        )
        .route(
            "/invoke/WireFacts20261219/echo",
            axum::routing::post(move |body: axum::body::Bytes| async move {
                let mut reader = FrameReader::default();
                reader.push(body);
                assert_eq!(
                    reader.take_frame().unwrap().unwrap().header().kind(),
                    MessageKind::Start
                );
                let input = reader.take_frame().unwrap().unwrap();
                assert_eq!(input.input_parts().unwrap().1, r#""wire""#);
                assert!(reader.finish().unwrap().is_none());
                (
                    [("content-type", ProtocolVersion::V9.content_type())],
                    reply,
                )
            }),
        );
    let (uri, server) = super::test_support::serve(endpoint).await;
    let directory = tempfile::tempdir().unwrap();
    let (manager, service) = open_service(sqlite_config(&directory)).await;
    let admin = super::admin::router(service.clone());
    let ingress = super::ingress::router(service.clone());
    assert_eq!(
        call(&admin, "PUT", "/namespaces/catalog", String::new())
            .await
            .0,
        StatusCode::CREATED
    );
    assert_eq!(register(&admin, &uri, "").await.0, StatusCode::CREATED);
    let (status, reply) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        call(
            &ingress,
            "POST",
            "/catalog/WireFacts20261219/echo",
            r#""wire""#.into(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply, br#""wire""#);
    service.shutdown().await;
    manager.shutdown_background_services().await.unwrap();
    server.abort();
}
