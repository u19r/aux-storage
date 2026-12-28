use execution_provider::endpoint::TransportKind;

use super::models::RegisterDeploymentBody;

#[test]
fn registration_checks_transport_and_reserved_headers() {
    for body in [
        r#"{"uri":"http://example.com","use_http_3":true}"#,
        r#"{"uri":"https://example.com","use_http_3":true,"use_http_11":true}"#,
        r#"{"uri":"http://example.com","additional_headers":{"Host":"other"}}"#,
        r#"{"uri":"http://example.com","additional_headers":{"X-Restate-Jwt-V1":"override"}}"#,
        r#"{"uri":"http://example.com","additional_headers":{"authorization":"bad\r\nheader"}}"#,
        r#"{"uri":"http://user:password@example.com"}"#,
    ] {
        let body: RegisterDeploymentBody = serde_json::from_str(body).unwrap();
        assert!(body.into_request().is_err());
    }
}

#[test]
fn registration_preserves_flags_and_custom_headers() {
    let body: RegisterDeploymentBody = serde_json::from_str(r#"{"uri":"https://example.com/endpoint/","additional_headers":{"authorization":"Bearer example"},"use_http_3":true,"force":true,"breaking":true,"dry_run":true}"#).unwrap();
    let (connection, flags) = body.into_request().unwrap();
    assert!(matches!(connection.transport, TransportKind::Http3));
    assert_eq!(connection.address.as_str(), "https://example.com/endpoint");
    assert_eq!(connection.headers.len(), 1);
    assert!(flags.force && flags.breaking && flags.dry_run);
}

#[test]
fn registration_defaults_to_http_two() {
    let body: RegisterDeploymentBody =
        serde_json::from_str(r#"{"uri":"http://example.com"}"#).unwrap();
    let (connection, flags) = body.into_request().unwrap();
    assert!(matches!(connection.transport, TransportKind::Http2));
    assert!(!flags.force && !flags.breaking && !flags.dry_run);
}
