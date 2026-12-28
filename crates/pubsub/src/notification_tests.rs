use std::{collections::HashMap, sync::Mutex};

use pubsub_provider::{
    PublishRequest, PubsubError, PubsubMessageId, PubsubResult, Subscription, SubscriptionArn,
    SubscriptionConfirmation, SubscriptionProtocol, TopicArn,
};
use serde_json::Value;
use storage_types::TimestampMillis;

use crate::{
    delivery_config::PubsubDeliveryConfig,
    notification::{
        ConfirmationRenderContext, NotificationRenderContext, PubsubNotificationSignRequest,
        PubsubNotificationSigner, confirmation_body, confirmation_headers,
        confirmation_string_to_sign, notification_body, notification_headers,
    },
};

#[derive(Default)]
struct RecordingSigner {
    inputs: Mutex<Vec<String>>,
    fail: bool,
}

impl PubsubNotificationSigner for RecordingSigner {
    fn sign(&self, request: PubsubNotificationSignRequest<'_>) -> PubsubResult<String> {
        assert_eq!(request.signature_version, "1");
        self.inputs
            .lock()
            .unwrap()
            .push(request.string_to_sign.to_string());
        if self.fail {
            Err(PubsubError::storage("signing unavailable"))
        } else {
            Ok("signature".to_string())
        }
    }
}

fn create_subscription() -> Subscription {
    Subscription {
        subscription_arn: SubscriptionArn::new(
            "arn:aws:sns:us-east-1:000000000000:orders:subscription",
        )
        .unwrap(),
        topic_arn: TopicArn::new("arn:aws:sns:us-east-1:000000000000:orders").unwrap(),
        protocol: SubscriptionProtocol::Https,
        endpoint: "https://example.com/hook".to_string(),
        raw_message_delivery: false,
        filter_policy: None,
        filter_policy_scope: pubsub_provider::FilterPolicyScope::default(),
        redrive_policy: None,
        delivery_policy: None,
        effective_http_policy: None,
        confirmation: SubscriptionConfirmation::Confirmed,
        extra_json: Value::Null,
        created_at: TimestampMillis::from_timestamp(0),
    }
}

#[test]
fn given_signed_and_unsigned_notifications_when_rendered_then_signature_and_fields_match() {
    let subscription = create_subscription();
    let message_id = PubsubMessageId::new_from_string("message-id").unwrap();
    let config = PubsubDeliveryConfig::default();
    for subject in [None, Some("subject\n\"雪".to_string())] {
        let request = PublishRequest {
            message_group_id: None,
            topic_arn: subscription.topic_arn.clone(),
            message: "body\n\"雪".to_string(),
            subject,
            message_attributes: HashMap::from([
                ("z".to_string(), "雪".to_string().into()),
                ("a".to_string(), "\"".to_string().into()),
            ]),
        };
        let signer = RecordingSigner::default();
        for signed in [false, true] {
            let body = notification_body(NotificationRenderContext {
                published_at: storage_types::TimestampMillis::from_timestamp(1_700_000_000_123),
                request: &request,
                message_id: &message_id,
                subscription: &subscription,
                delivery_config: &config,
                signer: signed.then_some(&signer),
            })
            .unwrap();
            let value: Value = serde_json::from_str(&body).unwrap();
            let subject_field = if request.subject.is_some() {
                "  \"Subject\" : \"subject\\n\\\"雪\",\n"
            } else {
                ""
            };
            let expected = concat!(
                "{\n",
                "  \"Type\" : \"Notification\",\n",
                "  \"MessageId\" : \"message-id\",\n",
                "  \"TopicArn\" : \"arn:aws:sns:us-east-1:000000000000:orders\",\n",
                "<SUBJECT>",
                "  \"Message\" : \"body\\n\\\"雪\",\n",
                "  \"Timestamp\" : \"2023-11-14T22:13:20.123Z\",\n",
                "  \"SignatureVersion\" : \"1\",\n",
                "  \"Signature\" : \"<SIGNATURE>\",\n",
                "  \"SigningCertURL\" : \"\",\n",
                "  \"UnsubscribeURL\" : \"\",\n",
                "  \"MessageAttributes\" : {\n",
                "    \"a\" : {\"Type\":\"String\",\"Value\":\"\\\"\"},\n",
                "    \"z\" : {\"Type\":\"String\",\"Value\":\"雪\"}\n",
                "  }\n}"
            )
            .replace("<SUBJECT>", subject_field)
            .replace("<SIGNATURE>", if signed { "signature" } else { "" });
            assert_eq!(body, expected);
            assert_eq!(value["Message"], request.message);
            assert_eq!(
                value["Subject"],
                serde_json::to_value(&request.subject).unwrap()
            );
            assert_eq!(value["SignatureVersion"], "1");
            assert_eq!(value["Signature"], if signed { "signature" } else { "" });
            assert!(body.find("\"a\" :").unwrap() < body.find("\"z\" :").unwrap());
            if signed {
                assert_eq!(
                    signer.inputs.lock().unwrap().as_slice(),
                    &[format!(
                        concat!(
                            "Message\nbody\n\"雪\nMessageId\nmessage-id\n{}",
                            "Timestamp\n2023-11-14T22:13:20.123Z\n",
                            "TopicArn\narn:aws:sns:us-east-1:000000000000:orders\n",
                            "Type\nNotification",
                        ),
                        if request.subject.is_some() {
                            "Subject\nsubject\n\"雪\n"
                        } else {
                            ""
                        },
                    )]
                );
            } else {
                assert!(signer.inputs.lock().unwrap().is_empty());
            }
        }
        let failed = RecordingSigner {
            fail: true,
            ..RecordingSigner::default()
        };
        assert!(
            notification_body(NotificationRenderContext {
                published_at: storage_types::TimestampMillis::from_timestamp(1_700_000_000_123),
                request: &request,
                message_id: &message_id,
                subscription: &subscription,
                delivery_config: &config,
                signer: Some(&failed),
            })
            .is_err()
        );
    }
}

#[test]
fn given_signed_and_unsigned_confirmations_when_rendered_then_canonical_input_and_errors_match() {
    let subscription = create_subscription();
    let message_id = PubsubMessageId::new_from_string("message-id").unwrap();
    let config = PubsubDeliveryConfig::default();
    for signed in [false, true] {
        let signer = RecordingSigner::default();
        let body = confirmation_body(ConfirmationRenderContext {
            sent_at: TimestampMillis::now(),
            topic_arn: &subscription.topic_arn,
            message_id: &message_id,
            token: "token雪",
            delivery_config: &config,
            signer: signed.then_some(&signer),
        })
        .unwrap();
        let value: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(value["SignatureVersion"], "1");
        assert_eq!(value["Signature"], if signed { "signature" } else { "" });
        assert_eq!(value["Token"], "token雪");
        if signed {
            let expected = confirmation_string_to_sign(
                value["Message"].as_str().unwrap(),
                &message_id,
                value["SubscribeURL"].as_str().unwrap(),
                value["Timestamp"].as_str().unwrap(),
                "token雪",
                &subscription.topic_arn,
            );
            assert_eq!(signer.inputs.lock().unwrap().as_slice(), &[expected]);
        } else {
            assert!(signer.inputs.lock().unwrap().is_empty());
        }
    }
    let failed = RecordingSigner {
        fail: true,
        ..RecordingSigner::default()
    };
    assert!(
        confirmation_body(ConfirmationRenderContext {
            sent_at: TimestampMillis::now(),
            topic_arn: &subscription.topic_arn,
            message_id: &message_id,
            token: "token",
            delivery_config: &config,
            signer: Some(&failed),
        })
        .is_err()
    );
}

#[test]
fn given_invalid_header_characters_when_headers_rendered_then_errors_are_preserved() {
    let subscription = create_subscription();
    let invalid = PubsubMessageId::new_from_string("invalid\nheader").unwrap();
    let request = PublishRequest {
        message_group_id: None,
        topic_arn: subscription.topic_arn.clone(),
        message: "message".to_string(),
        subject: None,
        message_attributes: HashMap::new(),
    };
    assert!(notification_headers(&invalid, &subscription, &request).is_err());
    assert!(confirmation_headers(&invalid, &subscription.topic_arn).is_err());
}

/// AWS behavioral/sns__sqs/
/// check_sqs_envelope_raw_bytes_are_pretty_printed_in_canonical_key_order.py
#[test]
fn given_whole_and_fractional_seconds_when_notification_timestamp_is_formatted_then_exact_milliseconds_and_utc_suffix_are_written()
 {
    for (millis, expected) in [
        (0, "1970-01-01T00:00:00.000Z"),
        (123, "1970-01-01T00:00:00.123Z"),
    ] {
        assert_eq!(
            crate::notification::format_notification_timestamp(TimestampMillis::from_timestamp(
                millis
            )),
            expected
        );
    }
}
