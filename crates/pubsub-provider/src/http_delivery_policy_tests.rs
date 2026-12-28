use super::http_delivery_policy::*;

#[test]
fn given_inherited_retry_policy_when_partial_override_is_set_then_only_supplied_fields_change() {
    let topic = TopicHttpDeliveryPolicy::parse(r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":10,"minDelayTarget":1,"maxDelayTarget":2},"defaultRequestPolicy":{"headerContentType":"application/json"}}}"#).unwrap();
    let effective = HttpDeliveryPolicy::effective(
        Some(&topic),
        Some(r#"{"healthyRetryPolicy":{"numNoDelayRetries":5}}"#),
    )
    .unwrap();
    let retry = effective.retry.unwrap();
    assert_eq!(retry.num_retries, 10);
    assert_eq!(retry.num_no_delay_retries, 5);
    assert_eq!(retry.min_delay_target, 1);
    assert_eq!(effective.content_type.as_deref(), Some("application/json"));
}

#[test]
fn given_disabled_subscription_overrides_when_policy_is_selected_then_topic_values_apply() {
    let topic = TopicHttpDeliveryPolicy::parse(r#"{"http":{"disableSubscriptionOverrides":true,"defaultHealthyRetryPolicy":{"numRetries":2},"defaultThrottlePolicy":{"maxReceivesPerSecond":5}}}"#).unwrap();
    let effective = HttpDeliveryPolicy::effective(Some(&topic), Some(r#"{"healthyRetryPolicy":{"numRetries":9},"throttlePolicy":{"maxReceivesPerSecond":100}}"#)).unwrap();
    assert_eq!(effective.retry.unwrap().num_retries, 2);
    assert_eq!(effective.max_receives_per_second, Some(5));
    assert_eq!(
        HttpDeliveryPolicy::effective(Some(&topic), Some("not JSON")).unwrap(),
        topic.defaults
    );
}

#[test]
fn given_retry_phases_when_scheduled_then_limits_and_phase_boundaries_apply() {
    let policy = HttpDeliveryPolicy::effective(None, Some(r#"{"healthyRetryPolicy":{"minDelayTarget":2,"maxDelayTarget":8,"numRetries":6,"numNoDelayRetries":1,"numMinDelayRetries":1,"numMaxDelayRetries":1,"backoffFunction":"linear"}}"#)).unwrap();
    let retry = policy.retry.unwrap();
    assert_eq!(retry.next_delay(1, 0).unwrap().as_millis(), 0);
    assert_eq!(retry.next_delay(2, 0).unwrap().as_millis(), 1000);
    assert_eq!(retry.next_delay(3, 0).unwrap().as_millis(), 1000);
    assert_eq!(retry.next_delay(5, 0).unwrap().as_millis(), 4000);
    assert_eq!(retry.next_delay(6, 0).unwrap().as_millis(), 4000);
    assert_eq!(retry.next_delay(7, 0), None);
}

#[test]
fn given_invalid_effective_policy_when_checked_then_duration_and_phase_errors_are_rejected() {
    for raw in [
        r#"{"healthyRetryPolicy":{"numRetries":101}}"#,
        r#"{"healthyRetryPolicy":{"numRetries":1,"numNoDelayRetries":2}}"#,
        r#"{"healthyRetryPolicy":{"minDelayTarget":21,"maxDelayTarget":20}}"#,
        r#"{"healthyRetryPolicy":{"minDelayTarget":3600,"maxDelayTarget":3600,"numRetries":2}}"#,
        r#"{"throttlePolicy":{"maxReceivesPerSecond":0}}"#,
    ] {
        assert!(
            HttpDeliveryPolicy::effective(None, Some(raw)).is_err(),
            "{raw}"
        );
    }
    assert!(
        HttpDeliveryPolicy::effective(None, None)
            .unwrap()
            .retry
            .is_none(),
        "the named one-hour Aux default remains active without a configured retry policy"
    );
}

#[test]
fn given_managed_sqs_default_when_schedule_is_simulated_then_existing_jittered_difference_is_explicit()
 {
    let policy = crate::DeliveryRetryPolicy::SQS;
    // AWS documents three immediate retries, then two one-second retries,
    // ten exponential retries and 100,000 twenty-second retries. Aux retains
    // its existing equal-jitter schedule and the same 23-day recovery horizon.
    let total = (1..=100_015).fold(std::time::Duration::ZERO, |elapsed, attempt| {
        elapsed + policy.next_delay(attempt, u32::MAX)
    });
    assert!(policy.next_delay(1, 0) > std::time::Duration::ZERO);
    assert!(total < policy.lifetime);
    assert_eq!(
        policy.lifetime,
        std::time::Duration::from_secs(23 * 24 * 60 * 60)
    );
    eprintln!(
        "sqs_schedule attempts=100015 deterministic_total_ms={} retry_horizon_ms={}",
        total.as_millis(),
        policy.lifetime.as_millis()
    );
}

#[test]
fn given_unconfigured_topic_when_effective_policy_is_read_then_aux_retry_exception_is_explicit() {
    let attributes = TopicHttpDeliveryPolicy::effective_attributes(None);
    assert!(attributes["http"]["defaultHealthyRetryPolicy"].is_null());
    assert_eq!(attributes["http"]["disableSubscriptionOverrides"], false);
    assert!(attributes["http"].get("healthyRetryPolicy").is_none());
}

#[test]
fn given_explicit_empty_retry_policy_when_read_then_topic_and_subscription_use_their_own_names() {
    let topic = TopicHttpDeliveryPolicy::parse(
        r#"{"http":{"defaultHealthyRetryPolicy":{},"disableSubscriptionOverrides":true}}"#,
    )
    .unwrap();
    let attributes = TopicHttpDeliveryPolicy::effective_attributes(Some(&topic));
    assert_eq!(
        attributes["http"]["defaultHealthyRetryPolicy"]["numRetries"],
        3
    );
    assert_eq!(
        attributes["http"]["defaultHealthyRetryPolicy"]["minDelayTarget"],
        20
    );
    assert_eq!(attributes["http"]["disableSubscriptionOverrides"], true);
    let effective = HttpDeliveryPolicy::effective(Some(&topic), None).unwrap();
    assert_eq!(
        effective.attributes()["healthyRetryPolicy"],
        attributes["http"]["defaultHealthyRetryPolicy"]
    );
}

#[test]
fn given_null_or_omitted_retry_fields_when_inherited_then_existing_values_remain() {
    let topic = TopicHttpDeliveryPolicy::parse(
        r#"{"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":1,"maxDelayTarget":4,"numRetries":8,"numNoDelayRetries":1,"numMinDelayRetries":2,"numMaxDelayRetries":1,"backoffFunction":"exponential"},"defaultThrottlePolicy":{"maxReceivesPerSecond":5},"defaultRequestPolicy":{"headerContentType":"application/json"}}}"#,
    )
    .unwrap();
    for raw in [
        r#"{}"#,
        r#"{"healthyRetryPolicy":null,"throttlePolicy":null,"requestPolicy":null}"#,
        r#"{"healthyRetryPolicy":{},"throttlePolicy":{},"requestPolicy":{}}"#,
        r#"{"healthyRetryPolicy":{"minDelayTarget":null,"maxDelayTarget":null,"numRetries":null,"numNoDelayRetries":null,"numMinDelayRetries":null,"numMaxDelayRetries":null,"backoffFunction":null},"throttlePolicy":{"maxReceivesPerSecond":null},"requestPolicy":{"headerContentType":null}}"#,
    ] {
        assert_eq!(
            HttpDeliveryPolicy::effective(Some(&topic), Some(raw)).unwrap(),
            topic.defaults,
            "{raw}"
        );
    }
}

#[test]
fn given_no_inherited_retry_when_empty_section_is_supplied_then_explicit_defaults_apply() {
    for raw in [r#"{}"#, r#"{"healthyRetryPolicy":null}"#] {
        assert_eq!(HttpDeliveryPolicy::parse(raw).unwrap().retry, None);
    }
    for raw in [
        r#"{"healthyRetryPolicy":{}}"#,
        r#"{"healthyRetryPolicy":{"numRetries":null}}"#,
    ] {
        assert_eq!(
            HttpDeliveryPolicy::effective(None, Some(raw))
                .unwrap()
                .retry,
            Some(HttpRetryPolicy::default())
        );
    }
}

#[test]
fn given_queue_delivery_policy_when_normalized_then_ignored_sections_and_partial_fields_survive() {
    let identity = storage_types::MessagingIdentity::default();
    let subscription = crate::Subscription::try_new(
        crate::SubscribeRequest {
            topic_arn: crate::TopicArn::new("arn:aws:sns:us-east-1:000000000000:orders")
                .unwrap(),
            protocol: crate::SubscriptionProtocol::Queue,
            endpoint: "arn:aws:sqs:us-east-1:000000000000:orders".to_owned(),
            attributes: std::collections::HashMap::from([(
                "DeliveryPolicy".to_owned(),
                r#"{"healthyRetryPolicy":{"numNoDelayRetries":5},"sicklyRetryPolicy":{"numRetries":101},"guaranteed":true}"#.to_owned(),
            )]),
            extra_json: serde_json::Value::Null,
        },
        &identity,
    )
    .unwrap();
    let raw = subscription.delivery_policy.as_deref().unwrap();
    let normalized: serde_json::Value = serde_json::from_str(raw).unwrap();
    assert_eq!(normalized["sicklyRetryPolicy"]["numRetries"], 101);
    assert_eq!(normalized["guaranteed"], true);
    assert!(normalized["healthyRetryPolicy"]["numRetries"].is_null());
    assert!(HttpDeliveryPolicy::effective(None, Some(raw)).is_err());
    let topic = TopicHttpDeliveryPolicy::parse(
        r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":8}}}"#,
    )
    .unwrap();
    let retry = HttpDeliveryPolicy::effective(Some(&topic), Some(raw))
        .unwrap()
        .retry
        .unwrap();
    assert_eq!(retry.num_no_delay_retries, 5);
    assert_eq!(retry.num_retries, 8);
}

#[test]
fn given_invalid_delivery_policy_when_attributes_are_parsed_then_aws_errors_remain_specific() {
    for (raw, reason) in [
        ("null", "failed to parse JSON."),
        (r#"{"guaranteed":null}"#, "Unrecognized section guaranteed"),
        (
            r#"{"healthyRetryPolicy":{"numRetries":null}}"#,
            "Invalid value for healthyRetryPolicy.numRetries",
        ),
        (
            r#"{"healthyRetryPolicy":{"numRetries":101}}"#,
            "healthyRetryPolicy.numRetries must be less than or equal to 100",
        ),
        (
            r#"{"healthyRetryPolicy":{"minDelayTarget":4294967296}}"#,
            "invalid healthy retry policy",
        ),
        (
            r#"{"requestPolicy":{"headerContentType":"unsupported"}}"#,
            "unsupported headerContentType",
        ),
    ] {
        let attributes =
            std::collections::HashMap::from([("DeliveryPolicy".to_owned(), raw.to_owned())]);
        let error = crate::SubscriptionAttributes::parse(
            &attributes,
            &storage_types::MessagingIdentity::default(),
        )
        .unwrap_err();
        assert_eq!(
            error.aws_query_message(),
            format!("Invalid parameter: DeliveryPolicy: {reason}"),
            "{raw}"
        );
    }
}
#[test]
fn given_started_rate_window_when_one_second_passes_then_it_expires_at_the_exact_boundary() {
    let started = storage_types::TimestampMillis::from_timestamp(1_700_000_000_123);
    let window = crate::HttpDeliveryWindow {
        started_at: Some(started),
        deliveries: 1,
    };
    assert!(!window.is_expired(started + 999));
    assert!(window.is_expired(started + 1_000));
    assert!(crate::HttpDeliveryWindow::default().is_expired(started));
}

/// Specular CR-D-13: a stored policy whose phases exceed its retries is
/// refused, and its delays are still computed without an underflow.
#[test]
fn given_stored_policy_with_too_many_phases_when_used_then_it_is_refused_without_underflow() {
    let retry: HttpRetryPolicy = serde_json::from_str(
        r#"{"numRetries":3,"numNoDelayRetries":1,"numMinDelayRetries":2,"numMaxDelayRetries":5}"#,
    )
    .unwrap();
    assert!(retry.validate().is_err());
    for attempt in 1..=3 {
        assert!(retry.next_delay(attempt, 0).is_some());
    }
}
