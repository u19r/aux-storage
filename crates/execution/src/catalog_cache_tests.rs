use std::sync::Arc;

use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, EndpointDefinition, TransportKind},
    execution_store::{ExecutionStore, RegisterFlags},
    namespace::NamespaceName,
    service_definition::{
        HandlerDefinition, HandlerName, ServiceDefinition, ServiceKind, ServiceName,
    },
    wire::{ProtocolMode, ProtocolVersion},
};

use crate::{
    catalog_cache::CatalogCache,
    interleaved_test_support::{Interleaved, Writers},
    test_support::sqlite_port,
};

fn definition(header: &'static str) -> EndpointDefinition {
    EndpointDefinition {
        min_protocol_version: 7,
        max_protocol_version: 7,
        sdk_version: None,
        connection: EndpointConnection {
            address: EndpointAddress::parse("http://localhost").unwrap(),
            transport: TransportKind::Http1,
            headers: vec![(
                http::HeaderName::from_static("x-revision"),
                http::HeaderValue::from_static(header),
            )],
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
    }
}

#[tokio::test]
async fn given_lookup_in_flight_when_endpoint_is_replaced_then_stale_record_is_not_cached() {
    let root = tempfile::tempdir().unwrap();
    let port = Interleaved::new(sqlite_port(&root).await, Writers::Serialized);
    let store = Arc::new(ExecutionStore::new(port.clone()));
    let namespace = store
        .create_namespace(NamespaceName::try_new("fixture".into()).unwrap())
        .await
        .unwrap();
    let name = ServiceName::parse("Echo".into()).unwrap();
    let force = RegisterFlags {
        force: true,
        ..Default::default()
    };
    let id = store
        .register_endpoint(namespace, definition("1"), force)
        .await
        .unwrap()
        .id;
    for pinned in [false, true] {
        let cache = Arc::new(CatalogCache::new(store.clone()));
        let revision = async || {
            let headers = if pinned {
                let endpoint = cache.get_pinned(namespace, id).await.unwrap();
                endpoint.connection.headers.clone()
            } else {
                let service = cache.get_service(namespace, &name).await.unwrap();
                service.1.connection.headers.clone()
            };
            headers[0].1.clone()
        };
        let (before, after) = if pinned { ("2", "3") } else { ("1", "2") };
        let (competitor, invalidated) = (store.clone(), cache.clone());
        port.after_read(async move {
            competitor
                .register_endpoint(namespace, definition(after), force)
                .await
                .unwrap();
            invalidated.invalidate_namespace(namespace);
        });
        assert_eq!(revision().await, before);
        assert_eq!(revision().await, after);
    }
}
