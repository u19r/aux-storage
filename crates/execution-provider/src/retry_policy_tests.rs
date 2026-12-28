use std::time::Duration;

use crate::{
    retry_policy::ResolvedRetryPolicy,
    service_definition::{RetryLimitAction, RetryPolicy},
};

#[test]
fn defaults_allow_sixty_nine_retries_then_pause() {
    let policy = ResolvedRetryPolicy::resolve(None, None);
    assert_eq!(policy.delay(0, None), Some(Duration::from_millis(500)));
    assert_eq!(policy.delay(68, None), Some(Duration::from_secs(60)));
    assert_eq!(policy.delay(69, None), None);
    assert_eq!(policy.on_limit, RetryLimitAction::Pause);
}

#[test]
fn handler_fields_override_service_fields_independently() {
    let service = RetryPolicy {
        initial_interval: Some(Duration::from_secs(2)),
        max_attempts: Some(3),
        on_max_attempts: Some(RetryLimitAction::Kill),
        ..Default::default()
    };
    let handler = RetryPolicy {
        max_interval: Some(Duration::from_secs(5)),
        ..Default::default()
    };
    let policy = ResolvedRetryPolicy::resolve(Some(&handler), Some(&service));
    assert_eq!(policy.delay(0, None), Some(Duration::from_secs(2)));
    assert_eq!(policy.delay(1, Some(80_000)), Some(Duration::from_secs(80)));
    assert_eq!(policy.delay(2, Some(0)), None);
    assert_eq!(policy.on_limit, RetryLimitAction::Kill);
}

#[test]
fn configured_defaults_apply_only_to_unset_manifest_fields() {
    let configured = ResolvedRetryPolicy {
        attempts: 1,
        on_limit: RetryLimitAction::Kill,
        ..ResolvedRetryPolicy::resolve(None, None)
    };
    let policy = ResolvedRetryPolicy::resolve_with(None, None, configured);
    assert_eq!(policy.delay(0, None), None);
    assert_eq!(policy.on_limit, RetryLimitAction::Kill);
    let handler = RetryPolicy {
        max_attempts: Some(2),
        ..Default::default()
    };
    assert_eq!(
        ResolvedRetryPolicy::resolve_with(Some(&handler), None, configured).delay(0, None),
        Some(Duration::from_millis(500))
    );
}
