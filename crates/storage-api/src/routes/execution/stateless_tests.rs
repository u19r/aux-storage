use std::{sync::Arc, time::Duration};

use axum::http::StatusCode;
use storage_provider::{StorageBackend, StorageConfig};

use super::test_support::serve;

async fn assert_stateless_contract(config: StorageConfig) {
    let (manager, service) = super::test_support::open_service(config).await;
    let (admin, admin_task) = serve(super::admin::router(Arc::clone(&service))).await;
    let (ingress, ingress_task) = serve(super::ingress::router(service)).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let ports = std::env::var("EXECUTION_SDK_TEST_PORTS").expect("use execution SDK fixtures");
    assert_eq!(ports.split(',').count(), 3);
    for (sdk, port) in ["node", "java", "rust"].into_iter().zip(ports.split(',')) {
        assert_eq!(
            client
                .put(format!("{admin}/namespaces/{sdk}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CREATED
        );
        let registration = client.post(format!("{admin}/{sdk}/deployments"))
            .json(&serde_json::json!({"uri": format!("http://127.0.0.1:{}", port.parse::<u16>().unwrap())}))
            .send().await.unwrap();
        assert_eq!(registration.status(), StatusCode::CREATED, "{sdk}");
        assert_counter(&client, &format!("{ingress}/{sdk}/Counter")).await;
        let target = format!("{ingress}/{sdk}/TestUtilsService");
        let raw = (0..=255).collect::<Vec<u8>>();
        let binary = client
            .post(format!("{target}/rawEcho"))
            .header("content-type", "application/octet-stream")
            .header("idempotency-key", "raw")
            .body(raw.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(binary.status(), StatusCode::OK, "{sdk}");
        assert_eq!(binary.bytes().await.unwrap().as_ref(), raw);
        let headers = client
            .post(format!("{target}/echoHeaders"))
            .header("x-my-custom-header", "x-my-custom-value")
            .header("idempotency-key", "headers")
            .send()
            .await
            .unwrap();
        assert_eq!(headers.status(), StatusCode::OK, "{sdk}");
        assert_eq!(
            headers.json::<serde_json::Value>().await.unwrap()["x-my-custom-header"],
            "x-my-custom-value"
        );
        for increments in [3, 7] {
            let count = client
                .post(format!("{target}/countExecutedSideEffects"))
                .header("idempotency-key", "three-runs")
                .json(&increments)
                .send()
                .await
                .unwrap();
            assert_eq!(count.status(), StatusCode::OK, "{sdk}");
            assert_eq!(count.json::<u32>().await.unwrap(), 3, "{sdk}");
        }
        let echo = format!("{ingress}/{sdk}/TestUtilsService/echo");
        let pattern = format!("{admin}/{sdk}/limits/shop%2Forders%2F*");
        assert_eq!(
            client
                .put(&pattern)
                .json(&serde_json::json!({"capacity": 1}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NO_CONTENT
        );
        let scoped = format!("{ingress}/{sdk}/restate/scope/shop");
        let response = client
            .post(format!(
                "{scoped}/call/TestUtilsService/echo?limit-key=orders%2Fwrite"
            ))
            .header("idempotency-key", "scoped")
            .json("scoped")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{sdk}");
        let scoped_id = response.headers()["x-restate-id"].clone();
        assert_eq!(response.json::<String>().await.unwrap(), "scoped");
        let replay = client
            .post(format!("{scoped}/send/TestUtilsService/echo"))
            .header("x-restate-limit-key", "orders/write")
            .header("idempotency-key", "scoped")
            .json("duplicate")
            .send()
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::ACCEPTED);
        assert_eq!(replay.headers()["x-restate-id"], scoped_id);
        assert_eq!(
            client.delete(&pattern).send().await.unwrap().status(),
            StatusCode::NO_CONTENT
        );
        let direct = client.post(&echo).json("hello").send().await.unwrap();
        assert_eq!(direct.status(), StatusCode::OK, "{sdk}");
        assert!(direct.headers().contains_key("x-restate-id"));
        assert_eq!(direct.json::<String>().await.unwrap(), "hello");
        let send = format!("{echo}/send");
        let delayed = client
            .post(format!("{send}?delay=60s"))
            .json("delayed")
            .send()
            .await
            .unwrap();
        assert_eq!(delayed.status(), StatusCode::ACCEPTED);
        let delayed: serde_json::Value = delayed.json().await.unwrap();
        let pending_id = delayed["invocationId"].as_str().unwrap();
        let pending = client
            .get(format!(
                "{ingress}/{sdk}/restate/invocation/{pending_id}/output"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(pending.status().as_u16(), 470);
        assert_eq!(pending.headers()["x-restate-error-source"], "ingress");
        assert!(!pending.headers().contains_key("x-restate-id"));
        let first = client
            .post(&send)
            .header("idempotency-key", "same-request")
            .json("first")
            .send()
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::ACCEPTED);
        let first_id = first.headers()["x-restate-id"].to_str().unwrap().to_owned();
        let first: serde_json::Value = first.json().await.unwrap();
        assert_eq!(first["invocationId"], first_id);
        let replay = client
            .post(&send)
            .header("idempotency-key", "same-request")
            .json("changed")
            .send()
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::ACCEPTED);
        let replay: serde_json::Value = replay.json().await.unwrap();
        assert_eq!(first["invocationId"], replay["invocationId"]);
        assert_eq!(replay["status"], "PreviouslyAccepted");
        let id = first["invocationId"].as_str().unwrap();
        for operation in ["attach", "output"] {
            let response = client
                .get(format!(
                    "{ingress}/{sdk}/restate/invocation/{id}/{operation}"
                ))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{sdk} {operation}");
            assert_eq!(response.headers()["x-restate-id"], id);
            assert!(response.headers().contains_key("idempotency-expires"));
            assert_eq!(response.json::<String>().await.unwrap(), "first");
        }
        assert_eq!(
            client.get(&echo).send().await.unwrap().status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        assert!(
            client
                .post(format!("{echo}?delay=1s"))
                .json("invalid")
                .send()
                .await
                .unwrap()
                .status()
                .is_client_error()
        );
        assert!(
            client
                .post(format!("{ingress}/{sdk}/Missing/echo"))
                .json("invalid")
                .send()
                .await
                .unwrap()
                .status()
                .is_client_error()
        );
        assert!(
            client
                .get(format!("{ingress}/{sdk}/restate/invocation/invalid/attach"))
                .send()
                .await
                .unwrap()
                .status()
                .is_client_error()
        );
    }
    ingress_task.abort();
    admin_task.abort();
    manager.shutdown_background_services().await.unwrap();
}

#[cfg(all(feature = "sqlite", feature = "foundationdb"))]
#[tokio::test]
#[ignore = "requires three SDK images and owned FoundationDB"]
async fn given_sdk_stateless_services_when_http_calls_replay_then_both_stores_return_original_output()
 {
    let directory = tempfile::tempdir().unwrap();
    let sqlite = super::test_support::sqlite_config(&directory);
    let mut fdb = super::test_support::make_config(StorageBackend::FoundationDb);
    fdb.foundationdb = Some(storage_provider::FoundationDbSettings {
        cluster_file: Some(std::env::var("TEST_FDB_CLUSTER_FILE").expect("use owned fixture")),
        subspace_prefix: Some(format!("stateless-http-{}", uuid::Uuid::new_v4())),
        ..Default::default()
    });
    for config in [fdb, sqlite] {
        assert_stateless_contract(config).await;
    }
}

async fn assert_counter(client: &reqwest::Client, counter: &str) {
    let object = format!("{counter}/key%2Fwith+plus");
    let mut jobs = tokio::task::JoinSet::new();
    for index in 0..12 {
        let request = client
            .post(format!("{object}/add"))
            .header("idempotency-key", format!("increment-{index}"))
            .json(&1);
        jobs.spawn(async move {
            let response = request.send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let json = response.json::<serde_json::Value>().await.unwrap();
            let old = json["oldValue"].as_u64().unwrap();
            assert_eq!(json["newValue"], old + 1);
            old
        });
    }
    let mut observed = Vec::new();
    while let Some(result) = jobs.join_next().await {
        observed.push(result.unwrap());
    }
    observed.sort_unstable();
    assert_eq!(observed, (0..12).collect::<Vec<_>>());
    for (key, expected) in [("key%2Fwith%2Bplus", 12), ("key%2Fwith%20plus", 0)] {
        let value = client
            .post(format!("{counter}/{key}/get"))
            .send()
            .await
            .unwrap();
        assert_eq!(value.status(), StatusCode::OK);
        assert_eq!(value.json::<u32>().await.unwrap(), expected);
    }
}
