use std::sync::Arc;

use axum::{
    body::{self, Bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode},
};
use serde_json::{Value, json};
#[cfg(any(feature = "rocksdb", feature = "sqlite", feature = "remote"))]
use storage::DatabaseManager;
#[cfg(any(feature = "rocksdb", feature = "sqlite"))]
use storage::DatabaseManagerRuntimeOptions;
#[cfg(feature = "rocksdb")]
use storage_provider::RocksdbSettings;
#[cfg(feature = "sqlite")]
use storage_provider::SqliteSettings;
#[cfg(all(feature = "remote", feature = "sqlite"))]
use storage_provider::{RemoteCredentialStrategy, RemoteStaticCredentials, RemoteStorageSettings};
#[cfg(any(feature = "sqlite", feature = "rocksdb"))]
use storage_provider::{StorageBackend, StorageConfig};

use crate::{
    routes::{dynamodb::dynamodb_endpoint, routes_tests::for_each_conformance_backend},
    types::AppState,
};

#[tokio::test]
async fn public_system_stream_scope_action_returns_scope_for_followup_page() {
    for_each_conformance_backend(|backend, db| async move {
        let app_state = Arc::new(AppState::new(db));

        let scope = execute_json(
            app_state.clone(),
            "DynamoDB_20120810.DescribeSystemStream",
            json!({}),
        )
        .await
        .unwrap_or_else(|error| panic!("{backend} scope discovery should succeed: {error}"));
        let source_scope = scope
            .get("SourceScope")
            .cloned()
            .unwrap_or_else(|| panic!("{backend} scope response should contain SourceScope"));

        assert_eq!(source_scope["Version"], 1, "backend: {backend}");
        assert!(
            source_scope["ScopeId"]
                .as_str()
                .is_some_and(|id| !id.is_empty()),
            "backend: {backend}"
        );
        assert!(
            source_scope["Generation"]
                .as_u64()
                .is_some_and(|generation| generation > 0),
            "backend: {backend}"
        );

        let page = execute_json(
            app_state,
            "DynamoDB_20120810.GetStreamRecords",
            json!({
                "SystemStream": true,
                "SourceScope": source_scope,
                "Limit": 1,
            }),
        )
        .await
        .unwrap_or_else(|error| {
            panic!("{backend} discovered scope should authorize a SystemStream page: {error}")
        });

        assert_eq!(page["Records"], json!([]), "backend: {backend}");
        assert_eq!(page["SourceScope"]["Version"], 1, "backend: {backend}");
        assert!(page["Checkpoint"].is_string(), "backend: {backend}");
    })
    .await;
}

#[tokio::test]
async fn given_terminal_system_stream_page_when_resuming_then_checkpoint_prevents_replay() {
    for limit in [10, 8_192] {
        for_each_conformance_backend(|backend, db| async move {
            let state = Arc::new(AppState::new(db));
            let table = "terminal_checkpoint_records";
            execute_json(
                state.clone(),
                "DynamoDB_20120810.CreateTable",
                json!({
                    "TableName": table,
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "BillingMode": "PAY_PER_REQUEST",
                    "StreamSpecification": {
                        "StreamEnabled": true,
                        "StreamViewType": "NEW_AND_OLD_IMAGES"
                    }
                }),
            )
            .await
            .expect("create streamed table");
            crate::dynamodb_test_support::wait_for_table_active(
                &crate::server_router(state.clone(), false),
                table,
            )
            .await;
            for key in ["first", "second"] {
                put_terminal_poll_item(state.clone(), table, key).await;
            }
            let described = execute_json(
                state.clone(),
                "DynamoDB_20120810.DescribeSystemStream",
                json!({}),
            )
            .await
            .expect("describe stream");
            let mut request = json!({
                "SystemStream": true,
                "SourceScope": described["SourceScope"],
                "Limit": limit
            });
            let first = execute_json(
                state.clone(),
                "DynamoDB_20120810.GetStreamRecords",
                request.clone(),
            )
            .await
            .expect("nonempty terminal page");
            let records = first["Records"].as_array().expect("records");
            let keys: Vec<_> = records
                .iter()
                .filter(|record| record["SourceTableName"] == table)
                .map(|record| record["Keys"]["pk"]["S"].as_str().expect("key"))
                .collect();
            assert_eq!(keys, ["first", "second"], "{backend}, limit {limit}");
            assert!(records.len() < limit as usize);
            assert!(first.get("LastEvaluatedKey").is_none());
            let checkpoint = first["Checkpoint"]
                .as_str()
                .unwrap_or_else(|| panic!("{backend}, limit {limit}: terminal checkpoint missing"));
            request["Checkpoint"] = json!(checkpoint);
            let caught_up = execute_json(
                state.clone(),
                "DynamoDB_20120810.GetStreamRecords",
                request.clone(),
            )
            .await
            .expect("resume persisted terminal checkpoint");
            assert_eq!(caught_up["Records"], json!([]));
            assert_eq!(caught_up["Checkpoint"], checkpoint);
            assert_eq!(caught_up["SourceScope"], described["SourceScope"]);

            put_terminal_poll_item(state.clone(), table, "third").await;
            let appended =
                execute_json(state.clone(), "DynamoDB_20120810.GetStreamRecords", request)
                    .await
                    .expect("terminal checkpoint remains resumable after append");
            let records = appended["Records"].as_array().expect("appended records");
            assert_eq!(records.len(), 1, "prior records must not be replayed");
            assert_eq!(records[0]["SourceTableName"], table);
            assert_eq!(records[0]["Keys"]["pk"]["S"], "third");
            assert_ne!(appended["Checkpoint"], first["Checkpoint"]);
            assert!(appended["Checkpoint"].is_string());
        })
        .await;
    }
}

async fn put_terminal_poll_item(state: Arc<AppState>, table: &str, key: &str) {
    execute_json(
        state,
        "DynamoDB_20120810.PutItem",
        json!({"TableName": table, "Item": {"pk": {"S": key}}}),
    )
    .await
    .expect("append item to logical stream");
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn public_system_stream_scope_action_is_stable_after_sqlite_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("scope.sqlite");
    let config = StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::SQLite,
        connection_string: Some(path.to_string_lossy().into_owned()),
        file_path: None,
        sqlite: Some(SqliteSettings {}),
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };

    assert_scope_survives_reopen(config).await;
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
async fn public_system_stream_scope_action_returns_scope_for_rocksdb() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("rocksdb");
    let config = StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::RocksDB,
        connection_string: None,
        file_path: Some(path.to_string_lossy().into_owned()),
        sqlite: None,
        postgres: None,
        turso: None,
        rocksdb: Some(RocksdbSettings::default()),
        foundationdb: None,
        remote: None,
    };
    assert_scope_survives_reopen(config).await;
}

#[cfg(any(feature = "rocksdb", feature = "sqlite"))]
async fn assert_scope_survives_reopen(config: StorageConfig) {
    async fn open(config: StorageConfig) -> Arc<DatabaseManager> {
        let options = DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build();
        Arc::new(
            DatabaseManager::new_with_config_and_runtime_options(config, options)
                .await
                .expect("open persistent store"),
        )
    }

    let first_scope = {
        let first = open(config.clone()).await;
        let scope = discover_scope(first.clone()).await;
        // Table lifecycle workers can still hold the RocksDB directory lock.
        first.shutdown_background_services().await.unwrap();
        scope
    };
    let second = open(config).await;
    let scope = discover_scope(second.clone()).await;
    assert_eq!(scope, first_scope);
    assert_eq!(scope["Version"], 1);

    let page = execute_json(
        Arc::new(AppState::new(second.clone())),
        "DynamoDB_20120810.GetStreamRecords",
        json!({"SystemStream": true, "SourceScope": scope, "Limit": 1}),
    )
    .await
    .expect("reopened scope should authorize a SystemStream page");
    assert_eq!(page["Records"], json!([]));
    second.shutdown_background_services().await.unwrap();
}

#[tokio::test]
async fn public_system_stream_page_without_scope_remains_a_bad_request() {
    for_each_conformance_backend(|backend, db| async move {
        let error = execute_json(
            Arc::new(AppState::new(db)),
            "DynamoDB_20120810.GetStreamRecords",
            json!({"SystemStream": true, "Limit": 1}),
        )
        .await
        .expect_err("SystemStream must require discovered scope");
        assert!(
            error.contains("SourceScope is required"),
            "backend {backend}: unexpected error: {error}"
        );
    })
    .await;
}

#[cfg(all(feature = "remote", feature = "sqlite"))]
#[tokio::test]
async fn given_remote_connection_when_reading_system_stream_then_scope_and_errors_are_preserved() {
    let native = Arc::new(DatabaseManager::new_for_test().await.unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            crate::server_router(Arc::new(AppState::new(native)), false),
        )
        .await
        .unwrap();
    });
    let db = Arc::new(
        DatabaseManager::new_for_test_with_remote(RemoteStorageSettings {
            endpoint_urls: vec![endpoint],
            region: None,
            tls: false,
            credentials: RemoteCredentialStrategy::Static(RemoteStaticCredentials {
                access_key_id: "test-access".into(),
                secret_access_key: "test-secret".into(),
                session_token: None,
            }),
            timeouts: None,
        })
        .await
        .expect("construct remote manager"),
    );
    let state = Arc::new(AppState::new(db));
    let scope = execute_json(
        state.clone(),
        "DynamoDB_20120810.DescribeSystemStream",
        json!({}),
    )
    .await
    .expect("remote scope discovery must succeed")["SourceScope"]
        .clone();
    let page = execute_json(
        state.clone(),
        "DynamoDB_20120810.GetStreamRecords",
        json!({
            "SystemStream": true, "SourceScope": scope.clone(), "Limit": 1
        }),
    )
    .await
    .expect("remote stream page must succeed");
    assert_eq!(page["Records"], json!([]));
    assert!(page["Checkpoint"].is_string());
    let mut foreign_scope = scope;
    foreign_scope["Generation"] = json!(foreign_scope["Generation"].as_u64().unwrap() + 1);
    let error = execute_json(
        state.clone(),
        "DynamoDB_20120810.GetStreamRecords",
        json!({
            "SystemStream": true, "SourceScope": foreign_scope, "Limit": 1
        }),
    )
    .await
    .expect_err("foreign scope must be rejected by remote storage");
    assert!(error.contains("400 Bad Request"), "{error}");
    let error = execute_json(
        state.clone(),
        "DynamoDB_20120810.GetStreamRecords",
        json!({
            "SystemStream": true, "Limit": 1
        }),
    )
    .await
    .expect_err("missing scope must be rejected");
    assert!(error.contains("SourceScope is required"), "{error}");
    server.abort();
    let error = execute_json(state, "DynamoDB_20120810.DescribeSystemStream", json!({}))
        .await
        .expect_err("unavailable remote storage must fail");
    assert!(
        !error.contains("stream operations are unavailable"),
        "{error}"
    );
}

#[cfg(any(feature = "rocksdb", feature = "sqlite"))]
async fn discover_scope(db: Arc<DatabaseManager>) -> Value {
    execute_json(
        Arc::new(AppState::new(db)),
        "DynamoDB_20120810.DescribeSystemStream",
        json!({}),
    )
    .await
    .expect("scope discovery should succeed")
    .get("SourceScope")
    .cloned()
    .expect("scope response should contain SourceScope")
}

async fn execute_json(
    app_state: Arc<AppState>,
    target: &'static str,
    payload: Value,
) -> Result<Value, String> {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-target", HeaderValue::from_static(target));
    let body = Bytes::from(serde_json::to_vec(&payload).expect("payload should serialize"));
    let response = dynamodb_endpoint(State(app_state), headers, body)
        .await
        .map_err(|error| {
            let (status, _headers, body) = error.into_parts();
            format!("{status}: {}", body.0.message)
        })?;
    if response.status() != StatusCode::OK {
        return Err(format!("unexpected response status {}", response.status()));
    }
    let body = body::to_bytes(response.into_body(), usize::MAX)
        .await
        .map_err(|error| error.to_string())?;
    serde_json::from_slice(&body).map_err(|error| error.to_string())
}
