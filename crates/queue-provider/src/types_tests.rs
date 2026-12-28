use std::collections::HashMap;

use alloc_counter::AllocationGuard;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::json;
use storage_types::TimestampMillis;

use crate::{
    ReceiptHandle,
    request_validation::QueueRequestValidation,
    types::{
        ChangeMessageVisibilityBatchRequest, CreateQueueRequest, DeleteMessageBatchRequest,
        MessageAttributeValue, MessageResponse, ReceiveMessageRequest, SendMessageBatchRequest,
        SendMessageRequest, md5_of_message_attributes,
    },
};

/// The typed decode and the one validation of the wire owner.
fn decode<T: serde::de::DeserializeOwned + QueueRequestValidation>(
    value: serde_json::Value,
) -> Result<T, http_error::HttpApiError> {
    let mut request: T = serde_json::from_value(value)
        .map_err(|error| http_error::HttpApiError::validation_error(error.to_string()))?;
    request
        .validate_request()
        .map_err(http_error::HttpApiError::from)?;
    Ok(request)
}

#[test]
fn given_sqs_requests_when_wire_decoded_then_supported_fields_and_errors_are_preserved() {
    #[derive(serde::Deserialize)]
    struct Case {
        action: String,
        request: serde_json::Value,
        code: Option<String>,
        message: Option<String>,
    }
    let cases: Vec<Case> =
        serde_json::from_str(include_str!("../fixtures/sqs_request_validation.json")).unwrap();
    for case in cases {
        let target = format!("AmazonSQS.{}", case.action);
        let body = serde_json::to_vec(&case.request).unwrap();
        let result = crate::wire::decode_wire_request(crate::wire::WireRequestParts {
            content_type: Some("application/x-amz-json-1.0"),
            target: Some(&target),
            body: &body,
            queue_url: None,
        });
        match (case.code, case.message) {
            (Some(code), Some(message)) => {
                let error = result.unwrap_err().error;
                assert_eq!(error.error_type, code, "{}: {}", case.action, case.request);
                assert_eq!(error.message, message, "{}: {}", case.action, case.request);
                assert_eq!(error.status_code, 400);
            }
            (None, None) => {
                let request = result
                    .unwrap_or_else(|error| panic!("{}: {}: {error:?}", case.action, case.request));
                assert_eq!(request.request.action().name(), case.action);
            }
            _ => panic!("{}: expected both code and message", case.action),
        }
    }
}

#[test]
fn given_queue_names_when_decoded_then_limits_and_characters_are_checked() {
    for name in [
        "valid-queue_name".to_owned(),
        "a".repeat(80),
        "Valid-Queue_Name123".to_owned(),
    ] {
        let request = decode::<CreateQueueRequest>(json!({"QueueName": name})).unwrap();
        assert_eq!(request.queue_name, name);
    }
    for (name, message) in [
        ("".to_owned(), "Queue name cannot be empty"),
        (
            "a".repeat(81),
            "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length",
        ),
        (
            "invalid@queue".to_owned(),
            "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length",
        ),
        ("jobs.fifo".to_owned(), "FIFO queues are not supported"),
    ] {
        assert_eq!(
            decode::<CreateQueueRequest>(json!({"QueueName": name}))
                .unwrap_err()
                .message,
            message,
            "{name}"
        );
    }
}

#[test]
fn send_message_request_body_too_large() {
    let large_body = "a".repeat(1_048_577); // 1 byte over limit
    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "MessageBody": large_body
    });

    let result = decode::<SendMessageRequest>(json);
    assert!(result.is_err());
    let error = result.unwrap_err();
    // The AWS text, observed live on 2026-11-10.
    assert_eq!(
        error.message,
        "One or more parameters are invalid. Reason: Message must be shorter than 1048576 bytes."
    );
}

#[test]
fn send_message_request_body_max_size() {
    let max_body = "a".repeat(1_048_576); // Exactly at limit
    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "MessageBody": max_body
    });

    let result = decode::<SendMessageRequest>(json);
    assert!(result.is_ok());
}

#[test]
fn delete_message_batch_request_rejects_too_many_entries() {
    let entries: Vec<_> = (0..11)
        .map(|index| {
            json!({
                "Id": format!("entry_{index}"),
                "ReceiptHandle": format!("handle-{index}")
            })
        })
        .collect();
    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "Entries": entries
    });

    let result = decode::<DeleteMessageBatchRequest>(json);
    assert!(result.is_err());
    assert_eq!(
        result.unwrap_err().message,
        "Maximum number of entries per request are 10. You have sent 11."
    );
}

#[test]
fn given_oversized_visibility_timeout_when_batch_decodes_then_entry_validation_refuses_it() {
    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "Entries": [
            {
                "Id": "entry",
                "ReceiptHandle": "handle",
                "VisibilityTimeout": 43201
            }
        ]
    });

    let result = decode::<ChangeMessageVisibilityBatchRequest>(json);
    let request = result.expect("the batch envelope remains valid");
    assert_eq!(
        request.entries[0]
            .validate()
            .unwrap_err()
            .aws_query_message(),
        "Value 43201 for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must \
         be an integer between 0 and 43200."
    );
}

#[test]
fn given_negative_or_non_integer_delay_when_decoded_then_range_or_type_error() {
    let base = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "MessageBody": "Hello"
    });

    for value in [json!(-1), json!(901), json!(u64::from(u32::MAX) + 1)] {
        let mut request = base.clone();
        request["DelaySeconds"] = value.clone();
        assert_eq!(
            decode::<SendMessageRequest>(request).unwrap_err().message,
            format!(
                "Value {value} for parameter DelaySeconds is invalid. Reason: DelaySeconds must \
                 be >= 0 and <= 900."
            )
        );
    }

    for value in [json!(1.5), json!("not-a-number")] {
        let mut request = base.clone();
        request["DelaySeconds"] = value;
        assert!(decode::<SendMessageRequest>(request).is_err());
    }

    for request in [
        base.clone(),
        json!({
            "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
            "MessageBody": "Hello",
            "DelaySeconds": null
        }),
    ] {
        assert!(decode::<SendMessageRequest>(request).is_ok());
    }
}

#[test]
fn send_message_batch_request_negative_delay_fails_its_entry_alone() {
    let mut request = decode::<SendMessageBatchRequest>(json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "Entries": [{
            "Id": "entry",
            "MessageBody": "Hello",
            "DelaySeconds": -1
        }]
    }))
    .expect("entry faults are per entry");
    let error = request.entries[0].validate(1).unwrap_err();
    assert!(error.to_string().contains("DelaySeconds"), "{error}");
}

#[test]
fn message_attribute_md5_matches_aws_canonical_encoding_for_strings() {
    let mut attributes = HashMap::new();
    attributes.insert(
        "Author".to_string(),
        MessageAttributeValue {
            string_value: Some("Alice".to_string()),
            binary_value: None,
            data_type: "String".to_string(),
        },
    );
    attributes.insert(
        "Priority".to_string(),
        MessageAttributeValue {
            string_value: Some("7".to_string()),
            binary_value: None,
            data_type: "Number.int".to_string(),
        },
    );

    assert_eq!(
        md5_of_message_attributes(&attributes).as_deref(),
        Some("59f4208f3c9087f6253ce0fce97917da")
    );
}

#[test]
fn message_attribute_md5_streams_binary_and_string_values() {
    let mut attributes = HashMap::new();
    attributes.insert(
        "binary".to_string(),
        MessageAttributeValue {
            string_value: None,
            binary_value: Some(STANDARD.encode([0, 1, 2, 255])),
            data_type: "Binary.custom".to_string(),
        },
    );
    attributes.insert(
        "string".to_string(),
        MessageAttributeValue {
            string_value: Some("value".to_string()),
            binary_value: None,
            data_type: "String".to_string(),
        },
    );

    assert_eq!(
        md5_of_message_attributes(&attributes).as_deref(),
        Some("a8beef9d4043d63918b317984cb34641")
    );
}

#[test]
fn message_attribute_md5_rejects_missing_value_without_hashing_partial_input() {
    let mut attributes = HashMap::new();
    attributes.insert(
        "missing".to_string(),
        MessageAttributeValue {
            string_value: None,
            binary_value: None,
            data_type: "String".to_string(),
        },
    );

    assert_eq!(md5_of_message_attributes(&attributes), None);
}

#[test]
fn message_response_preserves_the_body_receipt_and_send_time() {
    let receipt = ReceiptHandle("current".to_owned());
    let buffer = receipt.0.as_ptr();
    let now = TimestampMillis::from_timestamp(1_700_000_000_123);
    let policy = crate::queue_send::QueueSendPolicy::try_from(&crate::QueueCatalogRecord {
        has_message_groups: false,
        queue: crate::Queue::default(),
        completed_count: None,
        id: crate::QueueId::new(),
        incarnation: crate::QueueIncarnation::new(),
        last_purged_at: None,
        retention_version: 0,
    })
    .unwrap();
    let message = policy.prepare_message(crate::QueueMessage {
        body: "payload".to_owned(),
        created_at: now,
        ..Default::default()
    });
    let response = MessageResponse::from_message(
        &message.state,
        message.body,
        receipt,
        &crate::ReceiveMessageRequest {
            attribute_names: Some(vec!["SentTimestamp".to_owned()]),
            ..Default::default()
        },
    );
    assert_eq!(response.receipt_handle.as_ptr(), buffer);
    let wire = serde_json::to_value(response).unwrap();
    assert_eq!(wire["ReceiptHandle"], "current");
    assert_eq!(wire["Body"], "payload");
    assert_eq!(wire["Attributes"]["SentTimestamp"], "1700000000123");
}

#[test]
fn hashing_attributes_does_not_copy_the_payload() {
    let attributes = HashMap::from([(
        "name".to_owned(),
        MessageAttributeValue {
            string_value: Some("v".repeat(64 * 1024)),
            binary_value: None,
            data_type: "String".to_owned(),
        },
    )]);
    let guard = AllocationGuard::start(module_path!(), "attribute_md5", file!(), line!(), None);
    let hash = md5_of_message_attributes(&attributes);
    let report = guard.finish();
    assert!(hash.is_some());
    assert!(report.allocated_bytes < 1024);
}

#[test]
fn send_message_request_too_many_message_attributes() {
    let mut attributes = HashMap::new();
    for i in 0..11 {
        attributes.insert(
            format!("attr{i}"),
            json!({
                "StringValue": "value",
                "DataType": "String"
            }),
        );
    }

    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "MessageBody": "Hello",
        "MessageAttributes": attributes
    });

    let result = decode::<SendMessageRequest>(json);
    assert!(result.is_err());
    let error = result.unwrap_err();
    assert_eq!(
        error.message,
        "Number of message attributes [11] exceeds the allowed maximum [10]."
    );
}

#[test]
fn given_receive_parameters_when_decoded_then_defaults_and_bounds_are_checked() {
    let base = json!({"QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue"});
    assert!(decode::<ReceiveMessageRequest>(base.clone()).is_ok());
    for (field, value) in [
        ("MaxNumberOfMessages", 5),
        ("VisibilityTimeout", 30),
        ("WaitTimeSeconds", 10),
    ] {
        let mut request = base.clone();
        request[field] = json!(value);
        assert!(decode::<ReceiveMessageRequest>(request).is_ok(), "{field}");
    }
    for (field, value, reason) in [
        (
            "MaxNumberOfMessages",
            11,
            "Must be between 1 and 10, if provided.",
        ),
        (
            "MaxNumberOfMessages",
            0,
            "Must be between 1 and 10, if provided.",
        ),
        (
            "VisibilityTimeout",
            43201,
            "VisibilityTimeout must be an integer between 0 and 43200.",
        ),
        (
            "WaitTimeSeconds",
            21,
            "Must be >= 0 and <= 20, if provided.",
        ),
    ] {
        let mut request = base.clone();
        request[field] = json!(value);
        assert_eq!(
            decode::<ReceiveMessageRequest>(request)
                .unwrap_err()
                .message,
            format!("Value {value} for parameter {field} is invalid. Reason: {reason}")
        );
    }
}

#[test]
fn given_negative_visibility_timeout_when_batch_decodes_then_entry_validation_refuses_it() {
    let result = decode::<ChangeMessageVisibilityBatchRequest>(json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "Entries": [{
            "Id": "entry",
            "ReceiptHandle": "handle",
            "VisibilityTimeout": "-1"
        }]
    }));
    assert_eq!(
        result.unwrap().entries[0]
            .validate()
            .unwrap_err()
            .aws_query_message(),
        "Value -1 for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must be \
         an integer between 0 and 43200."
    );
}

#[test]
fn message_attribute_name_too_long() {
    let long_name = "a".repeat(257);
    let json = json!({
        "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
        "MessageBody": "Hello",
        "MessageAttributes": {
            long_name: {
                "StringValue": "value",
                "DataType": "String"
            }
        }
    });

    let result = decode::<SendMessageRequest>(json);
    assert!(result.is_err());
    let error = result.unwrap_err();
    assert_eq!(
        error.message,
        "Message (user) attribute name must be shorter than 256 bytes."
    );
}

#[test]
fn given_attribute_types_and_values_when_decoded_then_invalid_combinations_are_rejected() {
    let invalid_type = "The type of message (user) attribute 'test' is invalid. You must use only \
                        the following supported type prefixes: Binary, Number, String.";
    for (attribute, message) in [
        (
            json!({"StringValue": "value", "DataType": ""}),
            invalid_type,
        ),
        (
            json!({"StringValue": "value", "DataType": "Invalid"}),
            invalid_type,
        ),
        (
            json!({"StringValue": "value", "BinaryValue": "dGVzdA==", "DataType": "String"}),
            "Message (user) attribute 'test' with type 'String' must use field 'String'.",
        ),
        (
            json!({"DataType": "String"}),
            "Message (user) attribute 'test' must contain a non-empty value of type 'String'.",
        ),
    ] {
        let request = json!({
            "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
            "MessageBody": "Hello",
            "MessageAttributes": {"test": attribute}
        });
        assert_eq!(
            decode::<SendMessageRequest>(request).unwrap_err().message,
            message
        );
    }
}

#[test]
fn given_only_unknown_fields_when_decoded_then_required_member_is_missing() {
    // The wire maps this to `MissingParameter` (route protocol tests).
    let error = decode::<CreateQueueRequest>(json!({"InvalidField": "value"})).unwrap_err();
    assert!(
        error.message.starts_with("missing field `QueueName`"),
        "{error:?}"
    );
}

/// D3 and probe 12: AWS ignores an unknown top-level member.
#[test]
fn given_unknown_field_when_decoded_then_it_is_ignored() {
    let request =
        decode::<CreateQueueRequest>(json!({"QueueName": "MyQueue", "UnknownMember": {"a": "1"}}))
            .unwrap();
    assert_eq!(request.queue_name, "MyQueue");
}

#[test]
fn given_wrong_member_type_when_decoded_then_request_is_rejected() {
    assert!(decode::<CreateQueueRequest>(json!({"QueueName": 10})).is_err());
}

#[test]
fn given_attribute_type_and_value_when_validated_then_only_supported_combinations_are_accepted() {
    for (data_type, string_value, binary_value, valid) in [
        ("Number", Some("not-a-number"), None, false),
        ("Binary", None, Some("!!!!"), false),
        ("Number", Some("42.5"), None, true),
        ("Binary", None, Some("YQ=="), true),
        ("StringGarbage", Some("value"), None, false),
        ("NumberGarbage", Some("1"), None, false),
        ("String", None, Some("AQID"), false),
        ("Binary", Some("AQID"), None, false),
    ] {
        let mut attribute = MessageAttributeValue {
            data_type: data_type.to_owned(),
            string_value: string_value.map(str::to_owned),
            binary_value: binary_value.map(str::to_owned),
        };
        assert_eq!(
            attribute.validate_named("attr").is_ok(),
            valid,
            "{data_type}"
        );
    }
}

#[test]
fn given_number_text_when_single_or_batch_send_is_validated_then_its_canonical_value_is_retained() {
    for (value, expected) in [("0005.00", "5"), ("-0.00", "0"), ("1.2500e2", "125")] {
        let members = json!({
            "MessageBody": "x",
            "MessageAttributes": {"number": {"DataType": "Number.float", "StringValue": value}}
        });
        let mut single = members.clone();
        single["QueueUrl"] = json!("queue");
        let single = decode::<SendMessageRequest>(single).unwrap();
        let mut entry = members;
        entry["Id"] = json!("entry");
        let mut batch = decode::<SendMessageBatchRequest>(json!({
            "QueueUrl": "queue", "Entries": [entry]
        }))
        .unwrap();
        batch.entries[0].validate(1).unwrap();
        for attributes in [
            single.message_attributes.as_ref(),
            batch.entries[0].message_attributes.as_ref(),
        ] {
            let attribute = &attributes.unwrap()["number"];
            assert_eq!(attribute.string_value.as_deref(), Some(expected));
            assert_eq!(attribute.data_type, "Number.float");
        }
    }
}

#[test]
fn given_sqs_number_attributes_when_validated_then_sqs_magnitude_and_precision_limits_apply() {
    for (value, valid) in [
        ("1e-128", true),
        ("-1e126", true),
        ("0", true),
        ("1e-129", false),
        ("1.1e126", false),
        ("1e127", false),
        ("123456789012345678901234567890123456789", false),
    ] {
        let mut attribute = MessageAttributeValue {
            data_type: "Number".into(),
            string_value: Some(value.into()),
            binary_value: None,
        };
        assert_eq!(attribute.validate_named("attr").is_ok(), valid, "{value}");
    }
}

/// W2 D8 (C3): the sum of body and attribute bytes of a batch is at most
/// 1,048,576; one byte more is `BatchRequestTooLong` with the AWS text.
#[test]
fn given_batch_payload_at_and_over_the_limit_when_validated_then_only_the_larger_is_rejected() {
    let batch = |second_body: usize| {
        json!({
            "QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/MyQueue",
            "Entries": [
                {
                    "Id": "first",
                    "MessageBody": "a".repeat(524_288 - 8),
                    "MessageAttributes": {
                        "k": {"DataType": "String", "StringValue": "v"}
                    }
                },
                {"Id": "second", "MessageBody": "b".repeat(second_body)}
            ]
        })
    };
    // Attribute bytes count: name (1), data type (6), and value (1).
    assert!(decode::<SendMessageBatchRequest>(batch(524_288)).is_ok());
    let error = decode::<SendMessageBatchRequest>(batch(524_289)).unwrap_err();
    assert_eq!(
        error.message,
        "Batch requests cannot be longer than 1048576 bytes. You have sent 1048577 bytes."
    );
    assert_eq!(
        crate::sqs_validation_error_type(&error.message),
        "AWS.SimpleQueueService.BatchRequestTooLong"
    );
    assert_eq!(
        crate::sqs_json_error_type(crate::sqs_validation_error_type(&error.message)),
        "com.amazonaws.sqs#BatchRequestTooLong"
    );
}
