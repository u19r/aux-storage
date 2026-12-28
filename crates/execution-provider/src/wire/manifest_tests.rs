use super::models::EndpointManifest;
use crate::service_definition::ServiceKind;

#[test]
fn captured_discovery_converts_to_domain_services() {
    let manifest =
        EndpointManifest::parse(include_bytes!("../../fixtures/service-manifest.json")).unwrap();
    let services = manifest.into_services().unwrap();
    assert_eq!(services.len(), 1);
    assert_eq!(services[0].name.as_str(), "WireFacts20261219");
    assert_eq!(services[0].kind, ServiceKind::Stateless);
    assert_eq!(services[0].handlers.len(), 4);
}

#[test]
fn duplicate_handlers_are_rejected() {
    let input = br#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Test","ty":"SERVICE","handlers":[{"name":"echo"},{"name":"echo"}]}]}"#;
    assert!(
        EndpointManifest::parse(input)
            .unwrap()
            .into_services()
            .is_err()
    );
}

#[test]
fn handler_access_must_match_service_kind() {
    let input = br#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Test","ty":"SERVICE","handlers":[{"name":"echo","ty":"EXCLUSIVE"}]}]}"#;
    assert!(
        EndpointManifest::parse(input)
            .unwrap()
            .into_services()
            .is_err()
    );
}

#[test]
fn workflow_schema_and_retry_options_survive_discovery() {
    let input = br#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Orders","ty":"WORKFLOW","retryPolicyInitialInterval":15,"retryPolicyExponentiationFactor":2,"retryPolicyOnMaxAttempts":"PAUSE","handlers":[{"name":"run","ty":"WORKFLOW","workflowCompletionRetention":500,"input":{"required":true,"jsonSchema":{"type":"object"}},"output":{"setContentTypeIfEmpty":true,"jsonSchema":{"type":"string"}}},{"name":"status","ty":"SHARED"}]}]}"#;
    let manifest = EndpointManifest::parse(input).unwrap();
    let services = manifest.into_services().unwrap();
    let handler = &services[0].handlers[0];
    let input = handler.input.as_ref().unwrap();
    let output = handler.output.as_ref().unwrap();
    assert!(input.required);
    assert!(output.set_content_type_if_empty);
    assert_eq!(input.json_schema.as_deref(), Some(r#"{"type":"object"}"#));
    assert_eq!(output.json_schema.as_deref(), Some(r#"{"type":"string"}"#));
    assert_eq!(services[0].kind, ServiceKind::Workflow);
    assert_eq!(
        services[0].options.retry.as_ref().unwrap().initial_interval,
        Some(std::time::Duration::from_millis(15))
    );
    assert_eq!(
        services[0].handlers[0].options.workflow_retention,
        Some(std::time::Duration::from_millis(500))
    );
}

#[test]
fn invalid_catalog_contracts_are_rejected() {
    for input in [
        r#"{"minProtocolVersion":1,"maxProtocolVersion":2,"services":[]}"#,
        r#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Test","ty":"SERVICE","handlers":[]},{"name":"Test","ty":"SERVICE","handlers":[]}]}"#,
        r#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Test","ty":"WORKFLOW","handlers":[]}]}"#,
        r#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"Test","ty":"WORKFLOW","handlers":[{"name":"a"},{"name":"b"}]}]}"#,
        r#"{"minProtocolVersion":7,"maxProtocolVersion":9,"services":[{"name":"bad/name","ty":"SERVICE","handlers":[]}]}"#,
    ] {
        assert!(
            EndpointManifest::parse(input.as_bytes())
                .unwrap()
                .into_services()
                .is_err()
        );
    }
}

#[test]
fn captured_workflow_retains_content_types() {
    let manifest =
        EndpointManifest::parse(include_bytes!("../../fixtures/workflow-manifest.json")).unwrap();
    let services = manifest.into_services().unwrap();
    let run = &services[0].handlers[0];
    assert_eq!(services[0].kind, ServiceKind::Workflow);
    assert_eq!(
        run.input.as_ref().unwrap().content_type.as_deref(),
        Some("application/json")
    );
    assert_eq!(
        run.output.as_ref().unwrap().content_type.as_deref(),
        Some("application/json")
    );
}

#[test]
fn given_captured_services_when_encoded_as_a_manifest_then_discovery_reads_the_same() {
    for input in [
        include_bytes!("../../fixtures/service-manifest.json").as_slice(),
        include_bytes!("../../fixtures/workflow-manifest.json"),
    ] {
        let services = EndpointManifest::parse(input)
            .unwrap()
            .into_services()
            .unwrap();
        let encoded = EndpointManifest::encode(&services).unwrap();
        let decoded = EndpointManifest::parse(&encoded)
            .unwrap()
            .into_services()
            .unwrap();
        assert!(decoded == services);
    }
}
