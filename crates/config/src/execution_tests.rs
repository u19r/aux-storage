use crate::execution::{ExecutionConfig, RetryLimitAction};

#[test]
fn retry_settings_reject_invalid_factors() {
    for factor in [0.5, f64::NAN, f64::INFINITY] {
        let config = ExecutionConfig {
            default_retry_factor: Some(factor),
            ..Default::default()
        };
        assert!(config.validate().is_err());
    }
}

#[test]
fn retry_settings_read_harness_overrides() {
    let config: ExecutionConfig = serde_json::from_str(
        r#"{
        "default_retry_max_attempts": 1,
        "default_retry_on_max_attempts": "kill",
        "default_retry_initial_interval_ms": 1
    }"#,
    )
    .unwrap();
    config.validate().unwrap();
    assert_eq!(config.default_retry_max_attempts.unwrap().get(), 1);
    assert!(matches!(
        config.default_retry_on_max_attempts,
        Some(RetryLimitAction::Kill)
    ));
    assert_eq!(config.default_retry_initial_interval_ms, Some(1));
    assert!(
        serde_json::from_str::<ExecutionConfig>(r#"{"default_retry_max_attempts":0}"#).is_err()
    );
}

#[test]
fn endpoint_http2_connections_default_to_one_and_reject_zero() {
    let config: ExecutionConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(config.endpoint_http2_connections.get(), 1);
    assert!(
        serde_json::from_str::<ExecutionConfig>(r#"{"endpoint_http2_connections":0}"#).is_err()
    );
}
