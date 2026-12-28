use axum::{body::Bytes, http::HeaderMap};
use execution::StartRequest;
use execution_provider::{
    namespace::NamespaceName,
    service_definition::{HandlerName, ServiceName},
};

use super::ingress_models::InvocationInput;

fn request(path: &str, header: Option<&str>) -> StartRequest {
    let mut headers = HeaderMap::new();
    if let Some(value) = header {
        headers.insert("x-restate-limit-key", value.parse().unwrap());
    }
    InvocationInput {
        uri: path.parse().unwrap(),
        headers,
        body: Bytes::new(),
    }
    .request(
        NamespaceName::try_new("default".into()).unwrap(),
        ServiceName::parse("Orders".into()).unwrap(),
        HandlerName::parse("create".into()).unwrap(),
        None,
        Some("shop".into()),
        true,
    )
    .unwrap()
}

#[test]
fn limit_key_query_overrides_header_and_scope_is_preserved() {
    let request = request(
        "/restate/scope/shop/send/Orders/create?limit-key=tenant%2Fuser",
        Some("other"),
    );
    assert_eq!(request.scope.as_deref(), Some("shop"));
    assert_eq!(request.limit_key.as_deref(), Some("tenant/user"));
    assert!(
        !request
            .headers
            .iter()
            .any(|(name, _)| name == "x-restate-limit-key")
    );
}

#[test]
fn limit_key_header_is_used_without_query() {
    assert_eq!(
        request("/Orders/create", Some("tenant"))
            .limit_key
            .as_deref(),
        Some("tenant")
    );
    assert_eq!(request("/Orders/create", None).limit_key, None);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn given_recorded_object_paths_when_routing_then_equivalent_keys_share_a_counter() {
    use super::{
        ingress_models::{IngressPath, Target},
        test_support::{open_service, sqlite_config},
    };

    #[derive(serde::Deserialize)]
    struct Increment {
        key: String,
        value: usize,
    }

    let cases: Vec<Increment> =
        serde_json::from_str(include_str!("../../../fixtures/execution-object-keys.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let (manager, service) = open_service(sqlite_config(&directory)).await;
    service
        .create_namespace(NamespaceName::try_new("catalog".into()).unwrap())
        .await
        .unwrap();
    let mut counts = std::collections::HashMap::<String, usize>::new();
    for case in cases {
        let uri = format!("/catalog/FrozenObject/{}/increment", case.key)
            .parse()
            .unwrap();
        let path = IngressPath::parse(&uri, &service).await.unwrap();
        let Target::Handler { key: Some(key), .. } = path.target else {
            panic!("missing object key for {}", case.key);
        };
        let count = counts.entry(key).or_default();
        *count += 1;
        assert_eq!(*count, case.value, "{}", case.key);
    }
    manager.shutdown_background_services().await.unwrap();
}
