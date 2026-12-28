use std::sync::{Arc, atomic::AtomicBool};

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use metrics_exporter_prometheus::PrometheusBuilder;
use storage::DatabaseManager;
use tower::ServiceExt;

#[cfg(feature = "openapi")]
use crate::router::openapi;
use crate::{
    AppState,
    router::{
        MetricsEndpointConfig, PrometheusMetricsEndpointConfig, server_router,
        server_router_with_metrics,
    },
    routes::routes_tests::for_each_conformance_backend,
};

#[tokio::test]
async fn given_no_auth_headers_when_metrics_request_sent_to_router_then_request_is_accepted() {
    for_each_conformance_backend(|_, db| async move {
        let app_state = Arc::new(AppState::new(db));
        let metrics_handle = PrometheusBuilder::new().build_recorder().handle();
        let app = server_router_with_metrics(
            app_state,
            false,
            MetricsEndpointConfig {
                enabled: true,
                prometheus: Some(PrometheusMetricsEndpointConfig {
                    handle: metrics_handle,
                }),
            },
        );
        let request = Request::builder()
            .method("GET")
            .uri("/metrics")
            .body(Body::empty())
            .expect("metrics request");

        let response = app.oneshot(request).await.expect("router response");

        assert_eq!(response.status(), StatusCode::OK);
    })
    .await;
}

#[tokio::test]
async fn given_no_auth_headers_when_dynamodb_request_sent_to_router_then_request_is_accepted() {
    for_each_conformance_backend(|_, db| async move {
        let app_state = Arc::new(AppState::new(db));
        let request = Request::builder()
            .method("POST")
            .uri("/")
            .header("x-amz-target", "DynamoDB_20120810.ListTables")
            .body(Body::from("{}"))
            .expect("DynamoDB request");

        let response = server_router(app_state, false)
            .oneshot(request)
            .await
            .expect("router response");

        assert_eq!(response.status(), StatusCode::OK);
    })
    .await;
}

#[tokio::test]
async fn given_startup_is_not_ready_when_dynamodb_request_sent_then_request_is_rejected() {
    for_each_conformance_backend(|_, db| async move {
        let readiness = Arc::new(AtomicBool::new(false));
        let app_state = Arc::new(AppState::new(db).with_startup_readiness(readiness));
        let request = Request::builder()
            .method("POST")
            .uri("/")
            .header("x-amz-target", "DynamoDB_20120810.ListTables")
            .body(Body::from("{}"))
            .expect("DynamoDB request");

        let response = server_router(app_state, false)
            .oneshot(request)
            .await
            .expect("router response");

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    })
    .await;
}

#[tokio::test]
async fn given_legacy_replication_routes_when_requested_then_routes_are_absent() {
    let db = Arc::new(DatabaseManager::new_for_test().await.expect("database"));
    let state = Arc::new(AppState::new(db));
    for path in [
        "/_internal/storage/replication/heartbeat",
        "/_internal/sync/health",
    ] {
        let response = server_router(state.clone(), true)
            .oneshot(
                Request::builder()
                    .uri(format!("/storage{path}"))
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
}

#[test]
#[cfg(feature = "openapi")]
fn given_dynamodb_openapi_when_security_surface_is_inspected_then_only_target_header_remains() {
    let spec = serde_json::to_value(openapi()).expect("storage OpenAPI JSON");
    let operation = &spec["paths"]["/storage"]["post"];
    let parameters = operation["parameters"]
        .as_array()
        .expect("DynamoDB OpenAPI parameters");

    assert_eq!(
        parameters
            .iter()
            .map(|parameter| parameter["name"].as_str().expect("parameter name"))
            .collect::<Vec<_>>(),
        ["x-amz-target"]
    );
    for status in ["401", "403"] {
        assert!(operation["responses"].get(status).is_none());
    }
    assert!(operation.get("security").is_none());
}

#[test]
#[cfg(feature = "openapi")]
fn storage_openapi_documents_admission_overload_response() {
    let spec = serde_json::to_value(openapi()).expect("storage OpenAPI JSON");
    assert!(
        spec["paths"]["/storage"]["post"]["responses"]
            .get("503")
            .is_some_and(serde_json::Value::is_object)
    );
}

#[test]
#[cfg(feature = "openapi")]
fn storage_openapi_does_not_document_scheduled_job_store_routes() {
    let spec = serde_json::to_value(openapi()).expect("storage OpenAPI JSON");
    for path in [
        "/storage/_internal/scheduled-job-store/v1/capabilities",
        "/storage/_internal/scheduled-job-store/v1/get",
        "/storage/_internal/scheduled-job-store/v1/get-many",
        "/storage/_internal/scheduled-job-store/v1/range",
        "/storage/_internal/scheduled-job-store/v1/commit",
    ] {
        assert!(
            !spec["paths"]
                .get(path)
                .is_some_and(serde_json::Value::is_object),
            "scheduled job store route must not be documented: {path}"
        );
    }
}

#[tokio::test]
async fn given_default_switches_when_queue_and_pubsub_are_requested_then_routes_answer_not_enabled()
{
    for_each_conformance_backend(|_, db| async move {
        let state = Arc::new(AppState::new(db));
        assert!(state.queue_manager.is_none() && state.pubsub_manager.is_none());
        for (path, body, expected) in [
            ("/queue", "{}", "queue route is not enabled"),
            (
                "/pubsub",
                "Action=ListTopics",
                "pubsub route is not enabled",
            ),
        ] {
            let request = Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(body))
                .expect("messaging request");
            let response = server_router(state.clone(), false)
                .oneshot(request)
                .await
                .expect("router response");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("response body");
            assert!(String::from_utf8_lossy(&bytes).contains(expected), "{path}");
        }
    })
    .await;
}

#[test]
#[cfg(feature = "openapi")]
fn storage_openapi_artifacts_match_the_runtime_document() {
    let runtime = serde_json::to_value(openapi()).expect("runtime OpenAPI JSON");
    let json: serde_json::Value = serde_json::from_str(include_str!("../openapi-storage-api.json"))
        .expect("committed OpenAPI JSON");
    let yaml_text = include_str!("../openapi-storage-api.yaml");
    let yaml: serde_json::Value = yaml_serde::from_str(yaml_text).expect("committed OpenAPI YAML");
    assert!(
        serde_json::from_str::<serde_json::Value>(yaml_text).is_err(),
        "emit the YAML artifact as YAML rather than JSON"
    );

    assert_eq!(json, runtime, "regenerate openapi-storage-api.json");
    assert_eq!(yaml, runtime, "regenerate openapi-storage-api.yaml");
}

async fn discovery_server() -> (String, tokio::task::JoinHandle<()>) {
    let db = Arc::new(DatabaseManager::new_for_test().await.unwrap());
    let mut state = AppState::new(db);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    state.dynamodb_discovery_authority = Some(address.clone());
    let router = server_router(Arc::new(state), false);
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (address, task)
}

#[cfg(feature = "sdk-tests")]
fn discovery_client(url: &str) -> aws_sdk_dynamodb::Client {
    use aws_sdk_dynamodb::{
        Client, Config,
        config::{BehaviorVersion, Credentials, Region},
    };
    Client::from_conf(
        Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .region(Region::new("us-east-1"))
            .endpoint_url(url)
            .build(),
    )
}

#[cfg(feature = "sdk-tests")]
async fn discovery_request(
    client: &reqwest::Client,
    url: &str,
    action: &str,
    body: serde_json::Value,
    expected: StatusCode,
) -> serde_json::Value {
    let reply = client
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{action}"))
        .header("content-type", "application/x-amz-json-1.0")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), expected, "{action}");
    assert_eq!(
        reply.headers()["content-type"],
        "application/x-amz-json-1.0"
    );
    assert!(!reply.headers()["x-amzn-requestid"].is_empty());
    let crc = reply.headers()["x-amz-crc32"]
        .to_str()
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let bytes = reply.bytes().await.unwrap();
    assert_eq!(crc, crc32fast::hash(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

#[cfg(feature = "sdk-tests")]
async fn wait_for_active_table(client: &reqwest::Client, url: &str, table: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let described = discovery_request(
                client,
                url,
                "DescribeTable",
                serde_json::json!({"TableName": table}),
                StatusCode::OK,
            )
            .await;
            if described["Table"]["TableStatus"] == "ACTIVE" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("created table becomes ACTIVE");
}

#[cfg(feature = "sdk-tests")]
#[tokio::test]
async fn given_mounted_sdk_client_when_discovering_endpoints_then_root_serves_next_request() {
    use serde_json::json;
    let (address, task) = discovery_server().await;
    let mounted = format!("http://{address}/storage");
    let sdk = discovery_client(&mounted);
    let discovered = sdk.describe_endpoints().send().await.unwrap();
    let [endpoint] = discovered.endpoints() else {
        panic!("expected a single endpoint")
    };
    assert_eq!(endpoint.address(), address);
    assert_eq!(endpoint.cache_period_in_minutes(), 60);
    let root = format!("http://{}", endpoint.address());
    let raw = reqwest::Client::new();
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    for url in [&mounted, &root] {
        assert_eq!(
            discovery_request(&raw, url, "DescribeEndpoints", json!({}), ok).await,
            json!({"Endpoints":[{"Address":endpoint.address(),"CachePeriodInMinutes":endpoint.cache_period_in_minutes()}]})
        );
    }
    let table = "EndpointOrders";
    discovery_request(&raw,&mounted,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}),ok).await;
    wait_for_active_table(&raw, &mounted, table).await;
    assert_eq!(
        sdk.describe_endpoints().send().await.unwrap().endpoints(),
        discovered.endpoints()
    );
    let item = json!({"pk":{"S":"device#7"},"reading":{"N":"42"},"blob":{"B":"AAFkaXNjb3ZlcmVk/w=="},
        "flags":{"L":[{"BOOL":true},{"NULL":true}]},"meta":{"M":{"site":{"S":"north"}}}});
    discovery_request(
        &raw,
        &mounted,
        "PutItem",
        json!({"TableName":table,"Item":item}),
        ok,
    )
    .await;
    let read = |key: &str| json!({"TableName":table,"Key":{"pk":{"S":key}},"ConsistentRead":true});
    assert_eq!(
        discovery_request(&raw, &root, "GetItem", read("device#7"), ok).await,
        json!({"Item":item})
    );
    discovery_request(
        &raw,
        &mounted,
        "DeleteItem",
        json!({"TableName":table,"Key":{"pk":item["pk"]}}),
        ok,
    )
    .await;
    let first = json!({"pk":{"S":"order-1"},"state":{"S":"open"},"qty":{"N":"3"}});
    discovery_request(
        &raw,
        &root,
        "PutItem",
        json!({"TableName":table,"Item":first}),
        ok,
    )
    .await;
    assert_eq!(
        discovery_request(&raw, &mounted, "GetItem", read("order-1"), ok).await,
        json!({"Item":first})
    );
    let put_if_absent = |item: &serde_json::Value| {
        json!({"TableName":table,"Item":item,
        "ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"})
    };
    let clash = json!({"pk":{"S":"order-1"},"state":{"S":"duplicate"},"qty":{"N":"9"}});
    for url in [&root, &mounted] {
        let refusal = discovery_request(&raw, url, "PutItem", put_if_absent(&clash), bad).await;
        assert_eq!(
            refusal["__type"],
            "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException"
        );
        assert_eq!(refusal["message"], "The conditional request failed");
        assert_eq!(refusal["Item"], first);
        assert_eq!(
            discovery_request(&raw, url, "GetItem", read("order-1"), ok).await,
            json!({"Item":first})
        );
    }
    let fresh = json!({"pk":{"S":"order-2"},"state":{"S":"open"},"qty":{"N":"1"}});
    discovery_request(&raw, &root, "PutItem", put_if_absent(&fresh), ok).await;
    assert_eq!(
        discovery_request(&raw, &mounted, "GetItem", read("order-2"), ok).await,
        json!({"Item":fresh})
    );
    for url in [&root, &mounted] {
        let page = discovery_request(
            &raw,
            url,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
            ok,
        )
        .await;
        let mut keys: Vec<_> = page["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["pk"]["S"].as_str().unwrap())
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["order-1", "order-2"]);
    }
    discovery_request(
        &raw,
        &mounted,
        "DeleteTable",
        json!({"TableName":table}),
        ok,
    )
    .await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match sdk.describe_table().table_name(table).send().await {
                Ok(response) => assert_eq!(
                    response.table().and_then(|table| table.table_status()),
                    Some(&aws_sdk_dynamodb::types::TableStatus::Deleting)
                ),
                Err(error)
                    if error
                        .as_service_error()
                        .is_some_and(|error| error.is_resource_not_found_exception()) =>
                {
                    break;
                }
                Err(error) => panic!("describe deleted table: {error:?}"),
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("deleted table disappears");
    assert_eq!(
        discovery_request(
            &raw,
            &root,
            "DescribeTable",
            json!({"TableName":table}),
            bad
        )
        .await["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        sdk.describe_endpoints().send().await.unwrap().endpoints(),
        discovered.endpoints()
    );
    task.abort();
}

#[cfg(feature = "sdk-tests")]
#[tokio::test]
#[ignore = "requires the AWS CLI executable"]
async fn given_cli_item_writes_when_cli_and_sdk_read_then_typed_attributes_round_trip() {
    use aws_sdk_dynamodb::types::AttributeValue;
    use serde_json::json;
    let (address, task) = discovery_server().await;
    let url = format!("http://{address}");
    let table = "CliRoundTrip";
    let cli_output = |args: Vec<&str>| {
        let mut command = tokio::process::Command::new("aws");
        command
            .args([
                "--endpoint-url",
                &url,
                "--no-sign-request",
                "--region",
                "us-east-1",
                "--output",
                "json",
                "dynamodb",
            ])
            .env("AWS_PAGER", "")
            .args(args);
        async move { command.output().await.expect("run AWS CLI") }
    };
    let cli = |args: Vec<&str>| {
        let output = cli_output(args);
        async move {
            let out = output.await;
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            if out.stdout.is_empty() {
                json!({})
            } else {
                serde_json::from_slice(&out.stdout).unwrap()
            }
        }
    };
    cli(vec![
        "create-table",
        "--table-name",
        table,
        "--billing-mode",
        "PAY_PER_REQUEST",
        "--attribute-definitions",
        "AttributeName=pk,AttributeType=S",
        "--key-schema",
        "AttributeName=pk,KeyType=HASH",
    ])
    .await;
    wait_for_active_table(&reqwest::Client::new(), &url, table).await;
    cli(vec![
        "get-item",
        "--table-name",
        table,
        "--key",
        r#"{"pk":{"S":"x"}}"#,
    ])
    .await;
    let missing = cli_output(vec![
        "get-item",
        "--table-name",
        "does-not-exist-sim2real",
        "--key",
        r#"{"pk":{"S":"x"}}"#,
    ])
    .await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("ResourceNotFoundException"));
    let first = json!({"pk":{"S":"cli-key"},"data":{"N":"42"}});
    let first_wire = first.to_string();
    cli(vec![
        "put-item",
        "--table-name",
        table,
        "--item",
        &first_wire,
    ])
    .await;
    let got = cli(vec![
        "get-item",
        "--table-name",
        table,
        "--key",
        r#"{"pk":{"S":"cli-key"}}"#,
    ])
    .await;
    assert_eq!(got["Item"], first);
    cli(vec![
        "put-item",
        "--table-name",
        table,
        "--item",
        r#"{"pk":{"S":"cli-wrote"},"val":{"S":"interop-test"}}"#,
    ])
    .await;
    let got = discovery_client(&url)
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S("cli-wrote".into()))
        .consistent_read(true)
        .send()
        .await
        .unwrap();
    let item = got.item().unwrap();
    assert_eq!(item.get("pk"), Some(&AttributeValue::S("cli-wrote".into())));
    assert_eq!(
        item.get("val"),
        Some(&AttributeValue::S("interop-test".into()))
    );
    task.abort();
}

#[tokio::test]
#[ignore = "needs DYNAMODB_SDK_PYTHON with boto3"]
async fn given_lost_write_acknowledgements_when_botocore_retries_then_only_a_transaction_token_suppresses_reapplication()
 {
    run_local_dynamodb_sdk_check("dynamodb-retry-sdk-check.py", &[]).await;
}

#[tokio::test]
#[ignore = "needs DYNAMODB_SDK_PYTHON with boto3 and the AWS CLI"]
async fn given_cli_and_sdk_tables_when_addressing_arns_and_composite_keys_then_controls_match() {
    run_local_dynamodb_sdk_check("dynamodb-table-sdk-check.py", &[]).await;
}

#[tokio::test]
#[ignore = "needs DYNAMODB_SDK_PYTHON with boto3 and Node with @aws-sdk/client-dynamodb"]
async fn given_two_sdk_clients_when_describing_a_table_then_both_decode_the_same_time_and_missing_table()
 {
    run_local_dynamodb_sdk_check("dynamodb-table-sdk-check.py", &["--wire-clients"]).await;
}

async fn run_local_dynamodb_sdk_check(filename: &str, arguments: &[&str]) {
    let python = std::env::var("DYNAMODB_SDK_PYTHON").expect("DYNAMODB_SDK_PYTHON");
    let (address, server) = discovery_server().await;
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts")
        .join(filename);
    let output = tokio::process::Command::new(python)
        .arg("-I")
        .arg(script)
        .arg(format!("http://{address}/storage"))
        .args(arguments)
        .output()
        .await
        .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
