//! The SDK must generate fresh invocation and callback IDs for these cases.
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use axum::http::StatusCode;
use execution_provider::{
    execution_id::ExecutionId,
    execution_port::{ExecutionAttempt as _, ExecutionPort as _, ExecutionRead},
    namespace::{NamespaceId, NamespaceName},
    wire::Frame,
};
use serde_json::{Value, json};
use storage_provider::{StorageBackend, StorageConfig};
use storage_types::{
    AttemptDeadlineSource as _, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection,
};

use super::test_support::{open_service, serve, sqlite_config};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    operation: String,
    path: String,
    input: Value,
    status: u16,
    body: Value,
    headers: std::collections::BTreeMap<String, String>,
    commands: Vec<String>,
    notifications: Vec<String>,
}

#[tokio::test]
#[ignore = "requires the reference SDK fixture on FROZEN_PORT"]
async fn given_sqlite_when_sdk_operations_complete_then_results_and_journals_match() {
    let directory = tempfile::tempdir().unwrap();
    verify_operations(sqlite_config(&directory)).await;
}

#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires the reference SDK fixture and owned FoundationDB"]
async fn given_foundationdb_when_sdk_operations_complete_then_results_match() {
    let mut config = super::test_support::make_config(StorageBackend::FoundationDb);
    config.foundationdb = Some(storage_provider::FoundationDbSettings {
        cluster_file: Some(
            std::env::var("TEST_FDB_CLUSTER_FILE").expect("use owned FoundationDB fixture"),
        ),
        subspace_prefix: Some(format!("durable-call-{}", uuid::Uuid::new_v4())),
        ..Default::default()
    });
    verify_operations(config).await;
}

async fn verify_operations(config: StorageConfig) {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let journal = if matches!(config.backend_type, StorageBackend::SQLite) {
        let backend = sql_backend::sqlite::SqliteBackend::initialize(
            config.connection_string.clone().unwrap(),
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .unwrap();
        Some(
            sql_backend::SqlStore::initialize_schema(
                backend,
                storage_types::InitialStreamLineages::FOUR,
                false,
            )
            .await
            .unwrap(),
        )
    } else {
        None
    };
    let (manager, service) = open_service(config).await;
    let (admin, admin_task) = serve(super::admin::router(Arc::clone(&service))).await;
    let (ingress, ingress_task) = serve(super::ingress::router(service.clone())).await;
    let namespace = NamespaceName::try_new("baseline".into()).unwrap();
    let namespace = service.create_namespace(namespace).await.unwrap();
    let port = std::env::var("FROZEN_PORT")
        .expect("start the SDK fixture")
        .parse::<u16>()
        .unwrap();
    let admin = format!("{admin}/baseline");
    let ingress = format!("{ingress}/baseline");
    let registration = client
        .post(format!("{admin}/deployments"))
        .json(&json!({
            "uri": format!("http://127.0.0.1:{port}"),
            "use_http_11": std::env::var("FROZEN_HTTP_11").as_deref() == Ok("1")
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        registration.status(),
        StatusCode::CREATED,
        "{}",
        registration.text().await.unwrap()
    );
    service.start_workers();
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../../../fixtures/execution-operations.json")).unwrap();
    assert_eq!(cases.len(), 8);
    for case in cases {
        let id = invoke(&client, &ingress, &admin, &case).await;
        if let Some(store) = &journal {
            assert_journal(store, namespace, id, &case).await;
        }
    }
    ingress_task.abort();
    admin_task.abort();
    service.shutdown().await;
    manager.shutdown_background_services().await.unwrap();
}

async fn invoke(client: &reqwest::Client, ingress: &str, admin: &str, case: &Case) -> ExecutionId {
    let key = uuid::Uuid::new_v4().to_string();
    let url = format!("{ingress}{}", case.path.replace("{key}", &key));
    let name = case.operation.as_str();
    let input = if name == "callback" {
        json!({"auxPort":reqwest::Url::parse(ingress).unwrap().port().unwrap(),"value":case.input})
    } else {
        case.input.clone()
    };
    let started = Instant::now();
    let request = client.post(url).json(&input).send();
    let mut response = if name == "workflow" {
        let (run, resolve) = tokio::join!(
            request,
            client
                .post(format!("{ingress}/FrozenWorkflow/{key}/resolve"))
                .json(&7)
                .send()
        );
        let resolve = resolve.unwrap();
        assert_eq!(resolve.status(), StatusCode::OK);
        assert_eq!(resolve.json::<u32>().await.unwrap(), 7);
        run.unwrap()
    } else {
        request.await.unwrap()
    };
    assert!(
        response.status().is_success(),
        "{name} failed with {}",
        response.status()
    );
    let id = response
        .headers()
        .get("x-restate-id")
        .or_else(|| response.headers().get("restate-invocation-id"))
        .unwrap()
        .to_str()
        .unwrap()
        .parse::<ExecutionId>()
        .unwrap();
    if name == "delayed" {
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let accepted = response.json::<Value>().await.unwrap();
        assert_eq!(accepted["status"], "Accepted");
        assert_eq!(accepted["invocationId"], id.to_string());
        accepted["executionTime"]
            .as_str()
            .unwrap()
            .parse::<jiff::Timestamp>()
            .unwrap();
        response = client
            .get(format!("{ingress}/restate/invocation/{id}/attach"))
            .send()
            .await
            .unwrap();
    }
    assert_eq!(response.status().as_u16(), case.status, "{name}");
    let headers = response
        .headers()
        .iter()
        .filter(|(k, _)| {
            k.as_str() == "content-type"
                || (k.as_str().starts_with("x-restate-") && k.as_str() != "x-restate-id")
        })
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap().to_owned()))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(headers, case.headers, "{name}");
    let mut body = response.json::<Value>().await.unwrap();
    if matches!(name, "sleep" | "delayed") {
        assert!(started.elapsed() >= Duration::from_secs(1));
    }
    if name == "callback" {
        assert_eq!(body["value"], json!(7));
        let captures = body["captures"].as_array().expect("callback captures");
        assert_eq!(captures.len(), 2);
        assert_eq!(captures[0]["url"], captures[1]["url"]);
        for capture in captures {
            assert_eq!(capture["status"], 202);
            assert_eq!(capture["body"], 7);
            assert_eq!(capture["method"], "POST");
            assert_eq!(capture["responseBody"], "");
            let url = reqwest::Url::parse(capture["url"].as_str().expect("callback url")).unwrap();
            let token = url
                .path()
                .strip_prefix("/baseline/restate/a/sign_1")
                .and_then(|path| path.strip_suffix("/resolve"))
                .expect("callback path");
            assert!(
                token.len() == 38
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            );
        }
        body = json!({"value":7,"statuses":[202,202]});
    }
    assert_eq!(body, case.body, "{name}");
    if name == "workflow" {
        assert_workflow(client, ingress, admin, &key).await;
    }
    id
}

async fn assert_workflow(client: &reqwest::Client, ingress: &str, admin: &str, key: &str) {
    for operation in ["attach", "output"] {
        let result = client
            .get(format!(
                "{ingress}/restate/workflow/FrozenWorkflow/{key}/{operation}"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(result.status(), StatusCode::OK);
        assert_eq!(result.json::<u32>().await.unwrap(), 7);
    }
    let duplicate = client
        .post(format!("{ingress}/FrozenWorkflow/{key}/run/send"))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::ACCEPTED);
    let accepted = duplicate.json::<serde_json::Value>().await.unwrap();
    assert_eq!(accepted["status"], "PreviouslyAccepted");
    let id = accepted["invocationId"].as_str().unwrap();
    let restart = client
        .patch(format!("{admin}/invocations/{id}/restart-as-new"))
        .send()
        .await
        .unwrap();
    assert_eq!(restart.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

async fn assert_journal(
    store: &sql_backend::SqlStore<sql_backend::sqlite::SqliteBackend>,
    namespace: NamespaceId,
    id: ExecutionId,
    case: &Case,
) {
    let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead)
        .start(store.attempt_deadlines());
    let limit = u32::try_from(case.commands.len() + case.notifications.len() + 1).unwrap();
    let rows = store
        .with_attempt(request, move |attempt| {
            Box::pin(async move {
                attempt
                    .load_wave(&[
                        ExecutionRead::Journal {
                            namespace,
                            id,
                            from: 0,
                            limit,
                        },
                        ExecutionRead::Inbound(namespace, id, ReadProtection::Snapshot),
                    ])
                    .await
            })
        })
        .await
        .unwrap();
    let mut commands = Vec::new();
    let mut notifications = Vec::new();
    assert_eq!(rows.0[1].len() % 2, 0);
    for bytes in rows.0[0].iter().chain(rows.0[1].iter().skip(1).step_by(2)) {
        let kind = Frame::from_bytes(bytes.clone()).unwrap().header().kind();
        if (kind as u16) < 0x8000 {
            commands.push(format!("{kind:?}"));
        } else {
            notifications.push(format!("{kind:?}"));
        }
    }
    notifications.sort();
    assert_eq!(commands, case.commands, "{}", case.operation);
    assert_eq!(notifications, case.notifications, "{}", case.operation);
}

#[cfg(feature = "turso")]
#[tokio::test]
#[ignore = "requires the frozen SDK on FROZEN_PORT"]
async fn frozen_execution_turso() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::test_support::make_config(StorageBackend::Turso);
    config.connection_string = Some(
        directory
            .path()
            .join("execution.db")
            .to_string_lossy()
            .into_owned(),
    );
    config.turso = Some(storage_provider::TursoSettings::default());
    verify_operations(config).await;
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
#[ignore = "requires the frozen SDK on FROZEN_PORT"]
async fn frozen_execution_rocksdb() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::test_support::make_config(StorageBackend::RocksDB);
    config.file_path = Some(
        directory
            .path()
            .join("execution")
            .to_string_lossy()
            .into_owned(),
    );
    config.rocksdb = Some(storage_provider::RocksdbSettings::default());
    verify_operations(config).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires the frozen SDK and a disposable TEST_POSTGRES_DSN"]
async fn frozen_execution_postgres() {
    let dsn = std::env::var("TEST_POSTGRES_DSN").expect("owned Postgres fixture");
    let (admin, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let schema = format!("execution_{}", uuid::Uuid::new_v4().simple());
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    let mut scoped = reqwest::Url::parse(&dsn).unwrap();
    scoped
        .query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let mut config = super::test_support::make_config(StorageBackend::Postgres);
    config.postgres = Some(storage_provider::PostgresSettings {
        dsn: scoped.to_string(),
        max_pool_size: 16,
        tls: false,
    });
    verify_operations(config).await;
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
    drop(admin);
    task.await.unwrap().unwrap();
}
