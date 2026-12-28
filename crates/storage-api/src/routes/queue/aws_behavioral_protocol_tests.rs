//! AWS emulator behavioural suite ports (JSON protocol).
//!
//! Only wire-level assertions live here: the HTTP status, the XML error
//! envelope, the `x-amzn-query-error` header, and the state shared by the
//! two protocols. Error codes and messages of single actions are asserted
//! for every provider in `storage-rewrite-conformance`
//! (`aws_behavioral_queue_api_tests.rs`).

use axum::http::StatusCode;
use serde_json::{Value, json};

use super::test_support::QueueRoute;

/// AWS behavioural: check_query_and_json_protocol_clients_share_one_queue.py
#[tokio::test]
async fn given_query_and_json_clients_when_they_share_a_queue_then_each_reads_the_others_writes() {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("protocol-share", json!({"VisibilityTimeout": "30"}))
        .await;

    let query_body = "<tag> & \"quoted\" + % = &#xD;\r\n\té中🧪";
    let json_body = "</tag> & 'single' + % = &amp;\r\n\té中🧪";

    // Query -> JSON
    let sent = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessage"),
                ("QueueUrl", &url),
                ("MessageBody", query_body),
                ("MessageAttribute.1.Name", "proto"),
                ("MessageAttribute.1.Value.DataType", "String"),
                ("MessageAttribute.1.Value.StringValue", "query"),
            ],
        )
        .await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.body);
    let result = "SendMessageResponse/SendMessageResult";
    let query_id = sent.xml(&format!("{result}/MessageId")).expect("MessageId");
    let query_body_md5 = sent
        .xml(&format!("{result}/MD5OfMessageBody"))
        .expect("MD5OfMessageBody");
    // MD5 of the original UTF-8 body, before form encoding.
    assert_eq!(query_body_md5, "1296a28ac02d2de670530931e1328dae");
    let query_attributes_md5 = sent
        .xml(&format!("{result}/MD5OfMessageAttributes"))
        .expect("MD5OfMessageAttributes");

    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10,
                "MessageAttributeNames": ["All"]}),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message["Body"], query_body);
    assert_eq!(message["MessageId"], query_id.as_str());
    assert_eq!(message["MD5OfBody"], query_body_md5.as_str());
    assert_eq!(
        message["MD5OfMessageAttributes"],
        query_attributes_md5.as_str()
    );
    assert_eq!(
        message["MessageAttributes"],
        json!({"proto": {"DataType": "String", "StringValue": "query"}})
    );
    route
        .post_json_ok(
            "DeleteMessage",
            &json!({"QueueUrl": url, "ReceiptHandle": message["ReceiptHandle"]}),
        )
        .await;

    // JSON -> Query
    let json_sent = route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": json_body,
                "MessageAttributes": {"proto": {"DataType": "Number", "StringValue": "42"}}}),
        )
        .await;
    let query_received = route
        .post_form(
            "/queue",
            &[
                ("Action", "ReceiveMessage"),
                ("QueueUrl", &url),
                ("MaxNumberOfMessages", "10"),
                ("MessageAttributeName.1", "All"),
            ],
        )
        .await;
    assert_eq!(
        query_received.status,
        StatusCode::OK,
        "{}",
        query_received.body
    );
    let message = "ReceiveMessageResponse/ReceiveMessageResult/Message";
    assert_eq!(
        query_received.xml_all(&format!("{message}/Body")),
        [json_body]
    );
    for (xml_name, json_name) in [
        ("MessageId", "MessageId"),
        ("MD5OfBody", "MD5OfMessageBody"),
        ("MD5OfMessageAttributes", "MD5OfMessageAttributes"),
    ] {
        assert_eq!(
            query_received
                .xml(&format!("{message}/{xml_name}"))
                .as_deref(),
            json_sent[json_name].as_str(),
            "{xml_name}"
        );
    }
    assert_eq!(
        query_received.xml_all(&format!("{message}/MessageAttribute/Name")),
        ["proto"]
    );
    for (field, expected) in [("DataType", "Number"), ("StringValue", "42")] {
        assert_eq!(
            query_received
                .xml(&format!("{message}/MessageAttribute/Value/{field}"))
                .as_deref(),
            Some(expected),
            "{field}"
        );
    }
    let handle = query_received
        .xml(&format!("{message}/ReceiptHandle"))
        .expect("ReceiptHandle");
    let query_deleted = route
        .post_form(
            "/queue",
            &[
                ("Action", "DeleteMessage"),
                ("QueueUrl", &url),
                ("ReceiptHandle", &handle),
            ],
        )
        .await;
    assert_eq!(
        query_deleted.status,
        StatusCode::OK,
        "{}",
        query_deleted.body
    );

    // A Query write is a JSON read.
    let set = route
        .post_form(
            "/queue",
            &[
                ("Action", "SetQueueAttributes"),
                ("QueueUrl", &url),
                ("Attribute.1.Name", "VisibilityTimeout"),
                ("Attribute.1.Value", "45"),
            ],
        )
        .await;
    assert_eq!(set.status, StatusCode::OK, "{}", set.body);
    let read = route
        .post_json(
            "GetQueueAttributes",
            &json!({"QueueUrl": url, "AttributeNames": [
                "VisibilityTimeout",
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible"]}),
        )
        .await;
    assert_eq!(
        read.json()["Attributes"],
        json!({"VisibilityTimeout": "45",
            "ApproximateNumberOfMessages": "0",
            "ApproximateNumberOfMessagesNotVisible": "0"})
    );
}

#[tokio::test]
async fn given_empty_queue_when_received_as_json_then_messages_member_is_omitted() {
    let route = QueueRoute::start().await;
    let url = route.create_queue("empty-json", json!({})).await;
    let received = route
        .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
        .await;
    assert_eq!(received, json!({}));
}

#[tokio::test]
async fn given_unicode_queue_names_when_created_or_selected_then_ascii_grammar_rejects_them() {
    let route = QueueRoute::start().await;
    for name in ["café", "東京", "queue١"] {
        for (action, request) in [
            ("CreateQueue", json!({"QueueName": name})),
            ("GetQueueUrl", json!({"QueueName": name})),
            ("ListQueues", json!({"QueueNamePrefix": name})),
        ] {
            let response = route.post_json(action, &request).await;
            assert_eq!(
                response.status,
                StatusCode::BAD_REQUEST,
                "{action}: {}",
                response.body
            );
            if action == "GetQueueUrl" {
                assert_eq!(
                    response.header("x-amzn-query-error"),
                    Some("AWS.SimpleQueueService.NonExistentQueue;Sender")
                );
            } else {
                assert_eq!(
                    response.header("x-amzn-query-error"),
                    Some("InvalidParameterValue;Sender")
                );
            }
        }
        for action in ["CreateQueue", "GetQueueUrl", "ListQueues"] {
            let member = if action == "ListQueues" {
                "QueueNamePrefix"
            } else {
                "QueueName"
            };
            let response = route
                .post_form("/queue", &[("Action", action), (member, name)])
                .await;
            assert_eq!(
                response.status,
                StatusCode::BAD_REQUEST,
                "{action}: {}",
                response.body
            );
        }
    }
}

#[tokio::test]
async fn given_redelivered_message_when_system_attributes_selected_then_original_first_receive_is_returned()
 {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("receive-time-attributes", json!({}))
        .await;
    route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": "timestamps"}),
        )
        .await;
    let unselected = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "VisibilityTimeout": 0}),
        )
        .await;
    assert!(unselected["Messages"][0].get("Attributes").is_none());
    let mut first_received_at = None;
    let mut sent_at = None;
    for (selector, names) in [
        ("MessageSystemAttributeNames", json!(["All"])),
        (
            "MessageSystemAttributeNames",
            json!(["ApproximateFirstReceiveTimestamp", "SentTimestamp"]),
        ),
        ("AttributeNames", json!(["All"])),
    ] {
        let mut request = json!({"QueueUrl": url, "VisibilityTimeout": 0});
        request[selector] = names;
        let received = route.post_json_ok("ReceiveMessage", &request).await;
        let attributes = &received["Messages"][0]["Attributes"];
        let first = attributes["ApproximateFirstReceiveTimestamp"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(first.parse::<i64>().unwrap() > 1_000_000_000_000);
        assert_eq!(
            first_received_at.get_or_insert(first.clone()).as_str(),
            first.as_str()
        );
        let sent = attributes["SentTimestamp"].as_str().unwrap().to_owned();
        assert_eq!(sent_at.get_or_insert(sent.clone()).as_str(), sent.as_str());
    }
}

#[tokio::test]
async fn given_checked_message_groups_when_query_and_json_send_then_selected_group_ids_round_trip()
{
    let route = QueueRoute::start().await;
    let url = route.create_queue("group-wire", json!({})).await;
    let group = "tenant:A_1/!&+=";
    let sent = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessage"),
                ("QueueUrl", &url),
                ("MessageBody", "query-group"),
                ("MessageGroupId", group),
            ],
        )
        .await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.body);
    let received = route
        .post_form(
            "/queue",
            &[
                ("Action", "ReceiveMessage"),
                ("QueueUrl", &url),
                ("AttributeName.1", "MessageGroupId"),
            ],
        )
        .await;
    assert_eq!(received.status, StatusCode::OK, "{}", received.body);
    assert_eq!(
        received
            .xml("ReceiveMessageResponse/ReceiveMessageResult/Message/Attribute/Value")
            .as_deref(),
        Some(group)
    );
    route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": "json-group", "MessageGroupId": group}),
        )
        .await;
    let received = route
        .post_json(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MessageSystemAttributeNames": ["MessageGroupId"]}),
        )
        .await;
    assert_eq!(
        received.json()["Messages"][0]["Attributes"]["MessageGroupId"],
        group
    );
}

#[tokio::test]
async fn given_mixed_batch_group_ids_when_sent_then_invalid_entry_fails_alone() {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("group-batch-validation", json!({}))
        .await;
    let sent = route
        .post_json_ok(
            "SendMessageBatch",
            &json!({"QueueUrl": url, "Entries": [
                {"Id": "good", "MessageBody": "accepted-group", "MessageGroupId": "tenant-1"},
                {"Id": "bad", "MessageBody": "rejected-group", "MessageGroupId": "bad group"}
            ]}),
        )
        .await;
    assert_eq!(sent["Successful"][0]["Id"], "good");
    assert_eq!(sent["Failed"][0]["Id"], "bad");
    let received = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "MessageSystemAttributeNames": ["All"]})).await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(received["Messages"][0]["Body"], "accepted-group");
    assert_eq!(
        received["Messages"][0]["Attributes"]["MessageGroupId"],
        "tenant-1"
    );
    for group in ["", "café", "has space"] {
        let rejected = route
            .post_json(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": "invalid-single", "MessageGroupId": group}),
            )
            .await;
        assert_eq!(
            rejected.status,
            StatusCode::BAD_REQUEST,
            "{}",
            rejected.body
        );
    }
}

#[tokio::test]
async fn given_destination_redrive_denial_when_http_clients_attach_or_receive_then_policy_is_enforced()
 {
    let route = QueueRoute::start().await;
    let target = route
        .create_queue(
            "permission-target",
            json!({"RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}),
        )
        .await;
    let attrs = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
        )
        .await;
    let policy =
        json!({"deadLetterTargetArn": attrs["Attributes"]["QueueArn"], "maxReceiveCount": 1})
            .to_string();
    let rejected = route
        .post_json(
            "CreateQueue",
            &json!({"QueueName": "denied-json-source", "Attributes": {"RedrivePolicy": policy}}),
        )
        .await;
    assert_eq!(
        rejected.status,
        StatusCode::BAD_REQUEST,
        "{}",
        rejected.body
    );
    assert_eq!(
        rejected.header("x-amzn-query-error"),
        Some("InvalidParameterValue;Sender")
    );
    let rejected = route
        .post_form(
            "/queue",
            &[
                ("Action", "CreateQueue"),
                ("QueueName", "denied-query-source"),
                ("Attribute.1.Name", "RedrivePolicy"),
                ("Attribute.1.Value", &policy),
            ],
        )
        .await;
    assert_eq!(
        rejected.status,
        StatusCode::BAD_REQUEST,
        "{}",
        rejected.body
    );
    assert_eq!(
        rejected.xml("ErrorResponse/Error/Code").as_deref(),
        Some("InvalidParameterValue")
    );
    let empty = route
        .post_json_ok("ListDeadLetterSourceQueues", &json!({"QueueUrl": target}))
        .await;
    assert_eq!(empty, json!({}));
    let allow = "{\"redrivePermission\":\"allowAll\"}";
    route
        .post_json_ok(
            "SetQueueAttributes",
            &json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": allow}}),
        )
        .await;
    let source = route
        .create_queue("wired-http-source", json!({"RedrivePolicy": policy}))
        .await;
    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": source, "MessageBody": "original"}),
        )
        .await;
    route.post_json_ok("SetQueueAttributes", &json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}}))
        .await;
    for _ in 0..3 {
        let received = route
            .post_json_ok(
                "ReceiveMessage",
                &json!({"QueueUrl": source, "VisibilityTimeout": 0}),
            )
            .await;
        assert_eq!(received["Messages"][0]["MessageId"], sent["MessageId"]);
    }
    let linked = route
        .post_json_ok("ListDeadLetterSourceQueues", &json!({"QueueUrl": target}))
        .await;
    assert_eq!(linked["queueUrls"], json!([source]));
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": target}))
            .await,
        json!({})
    );
    route
        .post_json_ok(
            "SetQueueAttributes",
            &json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": allow}}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": source}))
            .await,
        json!({})
    );
    let moved = route
        .post_json_ok("ReceiveMessage", &json!({"QueueUrl": target}))
        .await;
    assert_eq!(moved["Messages"][0]["MessageId"], sent["MessageId"]);
}

/// AWS behavioural:
/// check_receive_message_attribute_name_wildcard_selects_by_name_prefix.py,
/// check_receive_message_attribute_names_star_all_dot_star_select_the_same_set.
/// py, check_wildcard_attribute_filter_subset_digest_contrasts_full_digest.py
#[tokio::test]
async fn given_message_attributes_when_selected_by_wildcard_then_prefix_values_and_subset_digest_are_returned()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("wildcard-digest", json!({})).await;
    let attributes = json!({
        "color.primary": {"DataType": "String", "StringValue": "crimson"},
        "color": {"DataType": "String", "StringValue": "red"},
        "colorful": {"DataType": "String", "StringValue": "yes"},
        "secret": {"DataType": "String", "StringValue": "do-not-project"}
    });
    let sent = route
        .post_json_ok("SendMessage", &json!({
        "QueueUrl": url, "MessageBody": "wildcard-digest-subject", "MessageAttributes": attributes
    }))
        .await;
    for selector in ["color.*", "*", "All", ".*", "color", "Color.*", "nothing.*"] {
        let received = route
            .post_json_ok(
                "ReceiveMessage",
                &json!({
                    "QueueUrl": url, "VisibilityTimeout": 0, "MessageAttributeNames": [selector]
                }),
            )
            .await;
        let message = &received["Messages"][0];
        assert_eq!(message["MessageId"], sent["MessageId"]);
        let expected = match selector {
            "color.*" => json!({
                "color.primary": attributes["color.primary"],
                "color": attributes["color"], "colorful": attributes["colorful"]
            }),
            "color" => json!({"color": attributes["color"]}),
            "Color.*" | "nothing.*" => Value::Null,
            _ => attributes.clone(),
        };
        assert_eq!(
            message["MessageAttributes"], expected,
            "selector {selector}"
        );
        let digest = match selector {
            "color.*" => json!("68adfa8dbf1a3764785d84e67b9582a3"),
            "color" => json!("20ca9041878c8c65d5a4bf6eaf446c21"),
            "Color.*" | "nothing.*" => Value::Null,
            _ => json!("b4ae3cc5634b90b475425a6233f5e5aa"),
        };
        assert_eq!(
            message["MD5OfMessageAttributes"], digest,
            "selector {selector}"
        );
        if selector == "All" {
            assert_eq!(
                message["MD5OfMessageAttributes"],
                sent["MD5OfMessageAttributes"]
            );
        }
    }
}

/// AWS behavioural:
/// check_change_visibility_path_only_word_account_url_refused.py,
/// check_purge_queue_path_only_word_account_url_refused.py
#[tokio::test]
async fn given_word_account_path_when_purged_or_released_then_invalid_address_preserves_the_message()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("address-state", json!({})).await;
    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({
                "QueueUrl": url, "MessageBody": "retained"
            }),
        )
        .await;
    let first = route
        .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
        .await;
    let handle = &first["Messages"][0]["ReceiptHandle"];
    for action in ["PurgeQueue", "ChangeMessageVisibility"] {
        let refused = route.post_json(action, &json!({
            "QueueUrl": "/queue-owner/address-state", "ReceiptHandle": handle, "VisibilityTimeout": 0
        })).await;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST, "{}", refused.body);
        assert_eq!(
            refused.json()["__type"],
            "com.amazonaws.sqs#InvalidAddress",
            "{}",
            refused.body
        );
        assert_eq!(
            refused.json()["message"],
            "The address http://localhost/queue/ is not valid for this endpoint."
        );
        let query = route
            .post_form(
                "/queue",
                &[
                    ("Action", action),
                    ("QueueUrl", "/queue-owner/address-state"),
                    ("ReceiptHandle", handle.as_str().unwrap()),
                    ("VisibilityTimeout", "0"),
                ],
            )
            .await;
        assert_eq!(query.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            query.xml("ErrorResponse/Error/Code").as_deref(),
            Some("InvalidAddress")
        );
        let foreign = route.post_json(action, &json!({
            "QueueUrl": "/999999999999/address-state", "ReceiptHandle": handle, "VisibilityTimeout": 0
        })).await;
        foreign.assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");
        let hidden = route
            .post_json("ReceiveMessage", &json!({"QueueUrl": url}))
            .await;
        assert_eq!(hidden.json(), json!({}), "{}", hidden.body);
    }
    route
        .post_json_ok(
            "ChangeMessageVisibility",
            &json!({
                "QueueUrl": url, "ReceiptHandle": handle, "VisibilityTimeout": 0
            }),
        )
        .await;
    let received = route
        .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
        .await;
    assert_eq!(received["Messages"][0]["MessageId"], sent["MessageId"]);
    assert_eq!(received["Messages"][0]["Body"], "retained");
}

/// AWS behavioural:
/// check_trace_header_not_counted_toward_ten_message_attributes_rejected.py
#[tokio::test]
async fn given_ten_attributes_and_trace_when_eleven_are_refused_then_only_the_complete_accepted_message_arrives()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("trace-cap", json!({})).await;
    let trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    let mut attributes = serde_json::Map::new();
    for index in 0..10 {
        attributes.insert(
            format!("k{index}"),
            json!({"DataType": "String", "StringValue": format!("at-cap/{index}")}),
        );
    }
    route.post_json_ok("SendMessage", &json!({
        "QueueUrl": url, "MessageBody": "ten-plus-trace", "MessageAttributes": attributes,
        "MessageSystemAttributes": {"AWSTraceHeader": {"DataType": "String", "StringValue": trace}}
    })).await;
    let accepted_attributes = attributes.clone();
    attributes.insert(
        "k10".to_owned(),
        json!({"DataType": "String", "StringValue": "over"}),
    );
    let refused = route.post_json("SendMessage", &json!({
        "QueueUrl": url, "MessageBody": "eleven-plus-trace", "MessageAttributes": attributes,
        "MessageSystemAttributes": {"AWSTraceHeader": {"DataType": "String", "StringValue": trace}}
    })).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refused.json()["message"],
        "Number of message attributes [11] exceeds the allowed maximum [10]."
    );
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({
                "QueueUrl": url, "MaxNumberOfMessages": 10,
                "MessageAttributeNames": ["All"], "MessageSystemAttributeNames": ["AWSTraceHeader"]
            }),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["Body"], "ten-plus-trace");
    assert_eq!(messages[0]["MessageAttributes"], json!(accepted_attributes));
    assert_eq!(messages[0]["Attributes"]["AWSTraceHeader"], trace);
    route
        .post_json_ok(
            "DeleteMessage",
            &json!({"QueueUrl": url, "ReceiptHandle": messages[0]["ReceiptHandle"]}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
            .await,
        json!({})
    );
}

/// AWS behavioural:
/// check_receipt_handle_padded_past_1024_characters_still_acts_on_its_message.
/// py,
/// check_change_message_visibility_receipt_handle_with_prepended_characters_rejected.py
#[tokio::test]
async fn given_padded_receipts_when_visibility_changes_and_deletes_then_only_the_named_messages_change()
 {
    let route = QueueRoute::start().await;
    // The receipt codec tests cover all base64 padding lengths and suffix
    // alphabets. This route case checks complete visibility and delete
    // operations.
    let url = route.create_queue("padded-receipts", json!({})).await;
    for body in ["reshown", "removed"] {
        route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": body}),
            )
            .await;
    }
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "VisibilityTimeout": 300}),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 2);
    let reshown = messages
        .iter()
        .find(|message| message["Body"] == "reshown")
        .unwrap();
    let removed = messages
        .iter()
        .find(|message| message["Body"] == "removed")
        .unwrap();
    let handle = reshown["ReceiptHandle"].as_str().unwrap();
    let prefixed = format!("{}{handle}", "x".repeat(1025 - handle.len()));
    let refused = route
        .post_json(
            "ChangeMessageVisibility",
            &json!({"QueueUrl": url, "ReceiptHandle": prefixed, "VisibilityTimeout": 0}),
        )
        .await;
    assert_eq!(refused.status, StatusCode::NOT_FOUND);
    assert_eq!(
        refused.json()["__type"],
        "com.amazonaws.sqs#ReceiptHandleIsInvalid"
    );
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
            .await,
        json!({})
    );
    let widened = format!("{handle}{}", "x".repeat(1025 - handle.len()));
    route
        .post_json_ok(
            "ChangeMessageVisibility",
            &json!({"QueueUrl": url, "ReceiptHandle": widened, "VisibilityTimeout": 0}),
        )
        .await;
    let back = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10}),
        )
        .await;
    let back = back["Messages"].as_array().unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(back[0]["MessageId"], reshown["MessageId"]);
    let handle = removed["ReceiptHandle"].as_str().unwrap();
    let widened = format!("{handle}{}", "x".repeat(2048 - handle.len()));
    route
        .post_json_ok(
            "DeleteMessage",
            &json!({"QueueUrl": url, "ReceiptHandle": widened}),
        )
        .await;
    let handle = back[0]["ReceiptHandle"].as_str().unwrap();
    let widened = format!("{handle}{}", "x".repeat(2048 - handle.len()));
    let deleted = route
        .post_json_ok("DeleteMessageBatch", &json!({"QueueUrl": url, "Entries": [
        {"Id": "canonical", "ReceiptHandle": handle}, {"Id": "padded", "ReceiptHandle": widened}
    ]}))
        .await;
    assert_eq!(deleted["Failed"], json!([]));
    assert_eq!(
        deleted["Successful"],
        json!([{"Id": "canonical"}, {"Id": "padded"}])
    );
    let counts = route.post_json_ok("GetQueueAttributes", &json!({"QueueUrl": url, "AttributeNames": ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]})).await;
    assert_eq!(counts["Attributes"]["ApproximateNumberOfMessages"], "0");
    assert_eq!(
        counts["Attributes"]["ApproximateNumberOfMessagesNotVisible"],
        "0"
    );
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
            .await,
        json!({})
    );
}

/// AWS behavioural:
/// check_create_queue_unknown_or_miscased_attribute_key_rejected.py,
/// check_create_queue_with_a_read_only_attribute_rejected.py,
/// check_get_queue_attributes_unknown_name_among_valid_names_rejected.py,
/// check_get_queue_attributes_returns_each_attribute_create_queue_set.py
#[tokio::test]
async fn given_unknown_and_read_only_queue_attributes_when_created_or_selected_then_refusals_leave_valid_values_unchanged()
 {
    let route = QueueRoute::start().await;
    for (name, attribute) in [
        ("unknown-attribute", "MessageColour"),
        ("miscased-attribute", "visibilitytimeout"),
        ("readonly-attribute", "QueueArn"),
    ] {
        let refused = route
            .post_json(
                "CreateQueue",
                &json!({"QueueName": name, "Attributes": {attribute: "42"}}),
            )
            .await;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            refused.json()["message"],
            format!("Unknown Attribute {attribute}.")
        );
        assert_eq!(
            route
                .post_json("GetQueueUrl", &json!({"QueueName": name}))
                .await
                .json()["__type"],
            "com.amazonaws.sqs#QueueDoesNotExist"
        );
    }
    let attributes = json!({"VisibilityTimeout": "41", "DelaySeconds": "3", "MaximumMessageSize": "4096", "MessageRetentionPeriod": "3600", "ReceiveMessageWaitTimeSeconds": "2"});
    let url = route
        .create_queue("selected-attributes", attributes.clone())
        .await;
    let names = attributes
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let read = route
        .post_json(
            "GetQueueAttributes",
            &json!({"QueueUrl": url, "AttributeNames": names}),
        )
        .await;
    assert_eq!(read.json()["Attributes"], attributes);
    for (name, value) in attributes.as_object().unwrap() {
        let read = route
            .post_json(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": [name]}),
            )
            .await;
        assert_eq!(read.json()["Attributes"], json!({name: value}));
    }
    let refused = route.post_json("GetQueueAttributes", &json!({"QueueUrl": url, "AttributeNames": ["VisibilityTimeout", "MessageColour", "DelaySeconds"]})).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refused.json()["message"],
        "Unknown Attribute MessageColour."
    );
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        attributes
    );
}

/// AWS behavioural:
/// check_send_message_batch_every_entry_invalid_answers_with_all_failed_rejected.
/// py,
/// check_send_message_batch_refused_entries_keep_their_ids_and_positions_rejected.py,
/// check_send_message_batch_reserved_attribute_name_prefix_fails_alone.py,
/// check_send_message_batch_lowercase_trace_header_key_rejected.py,
/// check_send_message_system_attribute_name_in_wrong_case_rejected.py
#[tokio::test]
async fn given_invalid_send_entries_when_mixed_or_all_refused_then_ids_errors_and_delivery_remain_per_entry()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("batch-refusals", json!({})).await;
    let trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    let invalid = vec![
        json!({"Id": "empty", "MessageBody": ""}),
        json!({"Id": "control", "MessageBody": "bad\u{1}"}),
        json!({"Id": "delay", "MessageBody": "too-late", "DelaySeconds": 901}),
        json!({"Id": "reserved", "MessageBody": "reserved-body", "MessageAttributes": {"AWS.private": {"DataType": "String", "StringValue": "red"}}}),
        json!({"Id": "wrong-case", "MessageBody": "wrong-header", "MessageSystemAttributes": {"awstraceheader": {"DataType": "String", "StringValue": trace}}}),
    ];
    let all_bad = route
        .post_json_ok(
            "SendMessageBatch",
            &json!({"QueueUrl": url, "Entries": invalid}),
        )
        .await;
    assert!(
        all_bad
            .get("Successful")
            .is_none_or(|values| values == &json!([]))
    );
    assert_eq!(
        all_bad["Failed"],
        json!([
            {"Id": "empty", "Code": "EmptyValue", "SenderFault": true, "Message": "No Value Found for SendMessageBatchRequestEntry.1.MessageBody."},
            {"Id": "control", "Code": "InvalidMessageContents", "SenderFault": true, "Message": "Invalid binary character '#x1' was found in the message body, the set of allowed characters is #x9 | #xA | #xD | [#x20-#xD7FF] | [#xE000-#xFFFD] | [#x10000-#x10FFFF]."},
            {"Id": "delay", "Code": "InvalidParameterValue", "SenderFault": true, "Message": "Value 901 for parameter DelaySeconds is invalid. Reason: DelaySeconds must be >= 0 and <= 900."},
            {"Id": "reserved", "Code": "InvalidParameterValue", "SenderFault": true, "Message": "You can't use message attribute names beginning with 'AWS.' or 'Amazon'. These strings are reserved for internal use."},
            {"Id": "wrong-case", "Code": "InvalidParameterValue", "SenderFault": true, "Message": "Message system attribute name 'awstraceheader' is invalid."}
        ])
    );
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
            .await,
        json!({})
    );
    let valid = json!({"Id": "exact", "MessageBody": "accepted", "MessageAttributes": {"color.primary": {"DataType": "String", "StringValue": "red"}}, "MessageSystemAttributes": {"AWSTraceHeader": {"DataType": "String", "StringValue": trace}}});
    let mut mixed = invalid.clone();
    mixed.insert(2, valid);
    let result = route
        .post_json_ok(
            "SendMessageBatch",
            &json!({"QueueUrl": url, "Entries": mixed}),
        )
        .await;
    assert_eq!(result["Failed"], all_bad["Failed"]);
    assert_eq!(result["Successful"].as_array().unwrap().len(), 1);
    assert_eq!(result["Successful"][0]["Id"], "exact");
    let received = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "MessageAttributeNames": ["All"], "MessageSystemAttributeNames": ["AWSTraceHeader"]})).await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["Body"], "accepted");
    assert_eq!(
        messages[0]["MessageId"],
        result["Successful"][0]["MessageId"]
    );
    assert_eq!(
        messages[0]["MD5OfBody"],
        result["Successful"][0]["MD5OfMessageBody"]
    );
    assert_eq!(
        messages[0]["MessageAttributes"],
        json!({"color.primary": {"DataType": "String", "StringValue": "red"}})
    );
    assert_eq!(messages[0]["Attributes"]["AWSTraceHeader"], trace);
    let wrong_case = route.post_json("SendMessage", &json!({"QueueUrl": url, "MessageBody": "single-wrong", "MessageSystemAttributes": {"awstraceheader": {"DataType": "String", "StringValue": trace}}})).await;
    assert_eq!(wrong_case.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        wrong_case.json()["message"],
        "Message system attribute name 'awstraceheader' is invalid."
    );
}

/// AWS behavioural:
/// check_change_message_visibility_batch_refusing_every_entry_still_answers.py,
/// check_change_message_visibility_batch_refused_entries_keep_their_own_ids_rejected.py,
/// check_delete_message_batch_every_entry_foreign_answers_with_all_failed_rejected.py,
/// check_delete_message_batch_refused_entries_keep_their_own_ids_and_messages_rejected.py
#[tokio::test]
async fn given_invalid_receipt_batches_when_mixed_or_all_refused_then_each_id_keeps_its_error_and_only_valid_leases_change()
 {
    let route = QueueRoute::start().await;
    let own = route.create_queue("batch-own", json!({})).await;
    let other = route.create_queue("batch-other-longer", json!({})).await;
    for url in [&own, &other] {
        for body in ["alpha", "beta"] {
            route
                .post_json_ok(
                    "SendMessage",
                    &json!({"QueueUrl": url, "MessageBody": body}),
                )
                .await;
        }
    }
    let held = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": own, "MaxNumberOfMessages": 10, "VisibilityTimeout": 300}),
        )
        .await;
    let foreign = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": other, "MaxNumberOfMessages": 10, "VisibilityTimeout": 300}),
        )
        .await;
    let handles = held["Messages"].as_array().unwrap();
    let foreign = foreign["Messages"].as_array().unwrap();
    assert_eq!(handles.len(), 2);
    assert_eq!(foreign.len(), 2);
    let bad = route
        .post_json_ok("ChangeMessageVisibilityBatch", &json!({"QueueUrl": own, "Entries": [
        {"Id": "below", "ReceiptHandle": handles[0]["ReceiptHandle"], "VisibilityTimeout": -1},
        {"Id": "above", "ReceiptHandle": handles[1]["ReceiptHandle"], "VisibilityTimeout": 43201},
        {"Id": "forged", "ReceiptHandle": "not-a-receipt-handle", "VisibilityTimeout": 0}
    ]}))
        .await;
    assert!(
        bad.get("Successful")
            .is_none_or(|values| values == &json!([]))
    );
    assert_eq!(
        bad["Failed"],
        json!([
            {"Id": "below", "Code": "InvalidParameterValue", "SenderFault": true, "Message": "Value -1 for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must be an integer between 0 and 43200."},
            {"Id": "above", "Code": "InvalidParameterValue", "SenderFault": true, "Message": "Value 43201 for parameter VisibilityTimeout is invalid. Reason: VisibilityTimeout must be an integer between 0 and 43200."},
            {"Id": "forged", "Code": "ReceiptHandleIsInvalid", "SenderFault": true, "Message": "The input receipt handle is invalid."}
        ])
    );
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": own}))
            .await,
        json!({})
    );
    for action in ["ChangeMessageVisibilityBatch", "DeleteMessageBatch"] {
        let entries = [
            json!({"Id": "foreign-beta", "ReceiptHandle": foreign[1]["ReceiptHandle"], "VisibilityTimeout": 0}),
            json!({"Id": "junk", "ReceiptHandle": "this-string-was-never-issued-as-a-handle", "VisibilityTimeout": 0}),
            json!({"Id": "foreign-alpha", "ReceiptHandle": foreign[0]["ReceiptHandle"], "VisibilityTimeout": 0}),
        ];
        let refused = route
            .post_json_ok(action, &json!({"QueueUrl": own, "Entries": entries}))
            .await;
        assert!(
            refused
                .get("Successful")
                .is_none_or(|values| values == &json!([]))
        );
        let rows = refused["Failed"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for (entry, failure) in entries.iter().zip(rows) {
            assert_eq!(failure["Id"], entry["Id"]);
            assert_eq!(failure["Code"], "ReceiptHandleIsInvalid");
            assert_eq!(failure["SenderFault"], true);
            let message = if entry["Id"] == "junk" {
                "The input receipt handle is invalid.".to_owned()
            } else {
                format!(
                    "The receipt handle \"{}\" is not valid for this queue.",
                    entry["ReceiptHandle"].as_str().unwrap()
                )
            };
            assert_eq!(failure["Message"], message);
        }
        let mut mixed = entries.to_vec();
        mixed.insert(1, json!({"Id": "local", "ReceiptHandle": handles[0]["ReceiptHandle"], "VisibilityTimeout": 0}));
        let response = route
            .post_json_ok(action, &json!({"QueueUrl": own, "Entries": mixed}))
            .await;
        assert_eq!(response["Failed"], refused["Failed"]);
        assert_eq!(response["Successful"], json!([{"Id": "local"}]));
    }
    let released = route.post_json_ok("ChangeMessageVisibilityBatch", &json!({"QueueUrl": other, "Entries": [
        {"Id": "alpha", "ReceiptHandle": foreign[0]["ReceiptHandle"], "VisibilityTimeout": 0},
        {"Id": "beta", "ReceiptHandle": foreign[1]["ReceiptHandle"], "VisibilityTimeout": 0}
    ]})).await;
    assert_eq!(released["Failed"], json!([]));
    let back = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": other, "MaxNumberOfMessages": 10, "MessageSystemAttributeNames": ["ApproximateReceiveCount"]})).await;
    assert_eq!(back["Messages"].as_array().unwrap().len(), 2);
    for message in back["Messages"].as_array().unwrap() {
        assert_eq!(message["Attributes"]["ApproximateReceiveCount"], "2");
    }
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": own}))
            .await,
        json!({})
    );
}

/// AWS behavioural:
/// check_receive_message_ignores_a_system_attribute_name_outside_the_enum.py,
/// check_receive_message_attribute_selectivity.py
#[tokio::test]
async fn given_separate_attribute_selectors_when_unknown_names_mix_with_known_then_only_requested_values_and_digests_return()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("selector-union", json!({})).await;
    let trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    route.post_json_ok("SendMessage", &json!({"QueueUrl": url, "MessageBody": "selected", "MessageAttributes": {"Color": {"DataType": "String", "StringValue": "blue"}}, "MessageSystemAttributes": {"AWSTraceHeader": {"DataType": "String", "StringValue": trace}}}))
        .await;
    for (index, selectors) in [
        json!(["ApproximateReceiveCount", "NoSuchSystemAttribute"]),
        json!(["NoSuchSystemAttribute"]),
        json!(["ApproximateReceiveCount"]),
    ]
    .into_iter()
    .enumerate()
    {
        let received = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": url, "VisibilityTimeout": 0, "MessageSystemAttributeNames": selectors})).await;
        let message = &received["Messages"][0];
        let expected = if index == 1 {
            Value::Null
        } else {
            json!({"ApproximateReceiveCount": (index + 1).to_string()})
        };
        assert_eq!(message["Attributes"], expected);
        assert!(message.get("MessageAttributes").is_none());
        assert!(message.get("MD5OfMessageAttributes").is_none());
    }
    let selected = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": url, "AttributeNames": ["ApproximateReceiveCount"], "MessageSystemAttributeNames": ["AWSTraceHeader"], "MessageAttributeNames": ["Color"]})).await;
    assert_eq!(
        selected["Messages"][0]["Attributes"],
        json!({"ApproximateReceiveCount": "4", "AWSTraceHeader": trace})
    );
    assert_eq!(
        selected["Messages"][0]["MessageAttributes"],
        json!({"Color": {"DataType": "String", "StringValue": "blue"}})
    );
    assert!(
        selected["Messages"][0]["MD5OfMessageAttributes"]
            .as_str()
            .is_some_and(|digest| digest.len() == 32)
    );
}

/// AWS behavioural: check_queue_url_from_another_region_not_served_rejected.py
#[tokio::test]
async fn given_aws_regional_and_custom_queue_urls_when_sent_or_purged_then_foreign_regions_cannot_alias_local_messages()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("regional-address", json!({})).await;
    for (address, body) in [
        (
            "https://sqs.us-east-1.amazonaws.com/000000000000/regional-address",
            "local-aws",
        ),
        (
            "https://old.aux.example/queue/000000000000/regional-address",
            "old-aux",
        ),
    ] {
        route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": address, "MessageBody": body}),
            )
            .await;
    }
    for action in ["SendMessage", "PurgeQueue"] {
        let refused = route.post_json(action, &json!({"QueueUrl": "https://sqs.us-west-2.amazonaws.com/000000000000/regional-address", "MessageBody": "foreign"})).await;
        refused.assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");
        assert_eq!(
            refused.json()["message"],
            "The specified queue does not exist."
        );
    }
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10}),
        )
        .await;
    let mut bodies = received["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["Body"].as_str().unwrap())
        .collect::<Vec<_>>();
    bodies.sort();
    assert_eq!(bodies, ["local-aws", "old-aux"]);
}

/// AWS behavioural:
/// check_raw_json_post_missing_target_or_mismatched_content_type_rejected.py
#[tokio::test]
async fn given_missing_target_or_wrong_content_type_when_posted_then_protocol_refusals_create_no_queue()
 {
    let route = QueueRoute::start().await;
    let body = json!({"QueueName": "unselected-protocol"}).to_string();
    let no_target = route
        .post("/queue", "application/x-amz-json-1.0", None, body.clone())
        .await;
    assert_eq!(no_target.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        no_target.json(),
        json!({"__type": "com.amazon.coral.service#UnknownOperationException"})
    );
    let wrong_type = route
        .post(
            "/queue",
            "application/json",
            Some("AmazonSQS.CreateQueue"),
            body,
        )
        .await;
    assert_eq!(wrong_type.status, StatusCode::NOT_FOUND);
    assert_eq!(wrong_type.body, "<UnknownOperationException/>\n");
    let missing = route
        .post_json("GetQueueUrl", &json!({"QueueName": "unselected-protocol"}))
        .await;
    assert_eq!(
        missing.json()["__type"],
        "com.amazonaws.sqs#QueueDoesNotExist"
    );
    let created = route.create_queue("selected-protocol", json!({})).await;
    assert_eq!(
        route
            .post_json("GetQueueUrl", &json!({"QueueName": "selected-protocol"}))
            .await
            .json()["QueueUrl"],
        created
    );
}

/// AWS behavioural: check_queue_name_eighty_character_boundary_rejected.py,
/// check_queue_name_resolution_is_case_sensitive_and_exact.py,
/// check_get_queue_url_with_the_owner_account_id_resolves_the_queue_and_a_missing_name_rejected.py,
/// check_untag_queue_after_retagging_a_present_key_removes_the_key.py,
/// check_untag_queue_of_fresh_keys_restores_the_tags_listed_before.py
#[tokio::test]
async fn given_case_sensitive_boundary_names_and_merged_tags_when_looked_up_or_removed_then_identity_and_remaining_tags_are_exact()
 {
    let route = QueueRoute::start().await;
    let name = format!("Name{}", "x".repeat(76));
    let url = route.create_queue(&name, json!({})).await;
    let resolved = route
        .post_json_ok(
            "GetQueueUrl",
            &json!({"QueueName": name, "QueueOwnerAWSAccountId": "000000000000"}),
        )
        .await;
    assert_eq!(resolved["QueueUrl"], url);
    let wrong_case = format!("name{}", "x".repeat(76));
    for missing in [wrong_case.clone(), "no-such-name".to_owned()] {
        let refused = route
            .post_json(
                "GetQueueUrl",
                &json!({"QueueName": missing, "QueueOwnerAWSAccountId": "000000000000"}),
            )
            .await;
        refused.assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");
    }
    let listed = route
        .post_json_ok("ListQueues", &json!({"QueueNamePrefix": "name"}))
        .await;
    assert!(
        listed
            .get("QueueUrls")
            .is_none_or(|urls| urls == &json!([]))
    );
    let refused = route
        .post_json("CreateQueue", &json!({"QueueName": format!("{name}x")}))
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refused.json()["message"],
        "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length"
    );
    for tags in [
        json!({"stable": "original", "replace": "before"}),
        json!({"replace": "after", "fresh": "new"}),
    ] {
        route
            .post_json_ok("TagQueue", &json!({"QueueUrl": url, "Tags": tags}))
            .await;
    }
    assert_eq!(
        route
            .post_json_ok("ListQueueTags", &json!({"QueueUrl": url}))
            .await["Tags"],
        json!({"stable": "original", "replace": "after", "fresh": "new"})
    );
    route
        .post_json_ok(
            "UntagQueue",
            &json!({"QueueUrl": url, "TagKeys": ["replace", "unknown"]}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok("ListQueueTags", &json!({"QueueUrl": url}))
            .await["Tags"],
        json!({"stable": "original", "fresh": "new"})
    );
    route
        .post_json_ok(
            "UntagQueue",
            &json!({"QueueUrl": url, "TagKeys": ["fresh"]}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok("ListQueueTags", &json!({"QueueUrl": url}))
            .await["Tags"],
        json!({"stable": "original"})
    );
}

/// AWS behavioural:
/// check_dead_lettered_message_keeps_its_identity_and_names_its_source_queue.
/// py, check_fifo_message_attribute_digest_sensitivity_across_types.py
/// (standard typed data),
/// check_fifo_queue_moves_an_exact_multibyte_message_and_the_deleted_fifo_queue_is_gone.py (standard data).
#[tokio::test]
async fn given_typed_message_and_trace_when_automatically_dead_lettered_then_identity_values_digests_and_original_send_time_are_preserved()
 {
    let route = QueueRoute::start().await;
    let target = route.create_queue("typed-dlq", json!({})).await;
    let target_arn = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
        )
        .await["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let policy = json!({"deadLetterTargetArn": target_arn, "maxReceiveCount": 1}).to_string();
    let source = route
        .create_queue("typed-source", json!({"RedrivePolicy": policy}))
        .await;
    let source_arn = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": source, "AttributeNames": ["QueueArn"]}),
        )
        .await["Attributes"]["QueueArn"]
        .as_str()
        .unwrap()
        .to_owned();
    let attributes = json!({"tenant": {"DataType": "String", "StringValue": "acme"}, "attempt": {"DataType": "Number", "StringValue": "7"}, "blob": {"DataType": "Binary", "BinaryValue": "AAH+"}});
    let trace = "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1";
    let body = "poison-日🧪\r\n";
    let sent = route
        .post_json_ok("SendMessage", &json!({"QueueUrl": source, "MessageBody": body, "MessageAttributes": attributes, "MessageSystemAttributes": {"AWSTraceHeader": {"DataType": "String", "StringValue": trace}}}))
        .await;
    let first = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": source, "VisibilityTimeout": 0, "MessageSystemAttributeNames": ["All"]})).await;
    assert_eq!(first["Messages"][0]["MessageId"], sent["MessageId"]);
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": source}))
            .await,
        json!({})
    );
    let received = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": target, "MaxNumberOfMessages": 10, "MessageAttributeNames": ["All"], "MessageSystemAttributeNames": ["All"]})).await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    let message = &messages[0];
    assert_eq!(message["MessageId"], sent["MessageId"]);
    assert_eq!(message["Body"], body);
    assert_eq!(message["MD5OfBody"], sent["MD5OfMessageBody"]);
    assert_eq!(message["MessageAttributes"], attributes);
    assert_eq!(
        message["MD5OfMessageAttributes"],
        sent["MD5OfMessageAttributes"]
    );
    assert_eq!(message["Attributes"]["AWSTraceHeader"], trace);
    assert_eq!(
        message["Attributes"]["DeadLetterQueueSourceArn"],
        source_arn
    );
    assert_eq!(
        message["Attributes"]["SentTimestamp"],
        first["Messages"][0]["Attributes"]["SentTimestamp"]
    );
    route
        .post_json_ok(
            "DeleteMessage",
            &json!({"QueueUrl": target, "ReceiptHandle": message["ReceiptHandle"]}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": target}))
            .await,
        json!({})
    );
}

/// AWS behavioural: check_standard_queue_message_deduplication_id_rejected.py,
/// check_standard_queue_message_group_id_is_surfaced_and_never_locks_the_group.
/// py
#[tokio::test]
async fn given_standard_grouped_messages_when_received_together_then_group_never_locks_and_deduplication_ids_are_refused()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("standard-groups", json!({})).await;
    for body in ["a1", "a2"] {
        route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": body, "MessageGroupId": "tenant-a"}),
            )
            .await;
    }
    let batch = route.post_json_ok("SendMessageBatch", &json!({"QueueUrl": url, "Entries": [
        {"Id": "b1", "MessageBody": "b1", "MessageGroupId": "tenant-b"}, {"Id": "n1", "MessageBody": "n1"}
    ]})).await;
    assert_eq!(batch["Successful"].as_array().unwrap().len(), 2);
    for group in [json!("tenant-a"), Value::Null] {
        let refused = route.post_json("SendMessage", &json!({"QueueUrl": url, "MessageBody": "refused", "MessageGroupId": group, "MessageDeduplicationId": "unsupported-id"})).await;
        assert_eq!(refused.status, StatusCode::BAD_REQUEST);
        assert_eq!(
            refused.json()["message"],
            "Value unsupported-id for parameter MessageDeduplicationId is invalid. Reason: The \
             request include parameter that is not valid for this queue type."
        );
    }
    let received = route.post_json_ok("ReceiveMessage", &json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "MessageSystemAttributeNames": ["MessageGroupId", "SequenceNumber"]})).await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 4);
    for message in messages {
        let group = match message["Body"].as_str().unwrap() {
            "a1" | "a2" => json!("tenant-a"),
            "b1" => json!("tenant-b"),
            "n1" => Value::Null,
            body => panic!("unexpected message {body}"),
        };
        assert_eq!(message["Attributes"]["MessageGroupId"], group);
        assert!(message["Attributes"].get("SequenceNumber").is_none());
    }
    assert_eq!(
        route
            .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
            .await,
        json!({})
    );
}

/// AWS behavioural: check_kms_data_key_reuse_period_bounds_rejected.py
/// (metadata only).
#[tokio::test]
async fn given_key_metadata_when_reuse_period_is_omitted_or_out_of_range_then_default_readback_idempotency_and_rejected_state_are_consistent()
 {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("key-metadata", json!({"KmsMasterKeyId": "metadata-key"}))
        .await;
    let read = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": url, "AttributeNames": ["KmsDataKeyReusePeriodSeconds"]}),
        )
        .await;
    assert_eq!(read["Attributes"]["KmsDataKeyReusePeriodSeconds"], "300");
    assert_eq!(
        route
            .create_queue(
                "key-metadata",
                json!({"KmsMasterKeyId": "metadata-key", "KmsDataKeyReusePeriodSeconds": "300"})
            )
            .await,
        url
    );
    let plain = route.create_queue("plain-metadata", json!({})).await;
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": plain, "AttributeNames": ["KmsDataKeyReusePeriodSeconds"]})
            )
            .await,
        json!({})
    );
    let refused = route.post_json("CreateQueue", &json!({"QueueName": "invalid-key-metadata", "Attributes": {"KmsMasterKeyId": "metadata-key", "KmsDataKeyReusePeriodSeconds": "59"}})).await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        route
            .post_json("GetQueueUrl", &json!({"QueueName": "invalid-key-metadata"}))
            .await
            .json()["__type"],
        "com.amazonaws.sqs#QueueDoesNotExist"
    );
    let mut previous = "300";
    for value in ["59", "60", "86401", "86400", "abc"] {
        let changed = route
            .post_json(
                "SetQueueAttributes",
                &json!({"QueueUrl": url, "Attributes": {"KmsDataKeyReusePeriodSeconds": value}}),
            )
            .await;
        if matches!(value, "60" | "86400") {
            assert_eq!(changed.status, StatusCode::OK, "{}", changed.body);
            previous = value;
            route
                .post_json_ok(
                    "SendMessage",
                    &json!({"QueueUrl": url, "MessageBody": value}),
                )
                .await;
            let received = route
                .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
                .await;
            assert_eq!(received["Messages"][0]["Body"], value);
            route.post_json_ok("DeleteMessage", &json!({"QueueUrl": url, "ReceiptHandle": received["Messages"][0]["ReceiptHandle"]}))
        .await;
        } else {
            assert_eq!(changed.status, StatusCode::BAD_REQUEST);
            assert_eq!(
                changed.json()["message"],
                "Invalid value for the parameter KmsDataKeyReusePeriodSeconds."
            );
        }
        assert_eq!(
            route
                .post_json_ok(
                    "GetQueueAttributes",
                    &json!({"QueueUrl": url, "AttributeNames": ["KmsDataKeyReusePeriodSeconds"]})
                )
                .await["Attributes"]["KmsDataKeyReusePeriodSeconds"],
            previous
        );
    }
}

/// AWS behavioural: check_long_poll_wakes_when_delay_or_visibility_expires.py
#[tokio::test]
async fn given_due_delay_and_lease_when_long_polled_then_each_expiry_returns_the_same_message_with_a_new_receipt()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("expiry-wake", json!({})).await;
    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": "due", "DelaySeconds": 1}),
        )
        .await;
    let first = tokio::time::timeout(std::time::Duration::from_secs(10), route.post_json("ReceiveMessage", &json!({"QueueUrl": url, "WaitTimeSeconds": 5, "VisibilityTimeout": 1, "MessageSystemAttributeNames": ["ApproximateReceiveCount"]}))).await.unwrap().json();
    assert_eq!(first["Messages"][0]["MessageId"], sent["MessageId"]);
    assert_eq!(
        first["Messages"][0]["Attributes"]["ApproximateReceiveCount"],
        "1"
    );
    let second = tokio::time::timeout(std::time::Duration::from_secs(10), route.post_json("ReceiveMessage", &json!({"QueueUrl": url, "WaitTimeSeconds": 5, "MessageSystemAttributeNames": ["ApproximateReceiveCount"]}))).await.unwrap().json();
    assert_eq!(second["Messages"][0]["MessageId"], sent["MessageId"]);
    assert_eq!(
        second["Messages"][0]["Attributes"]["ApproximateReceiveCount"],
        "2"
    );
    assert_ne!(
        second["Messages"][0]["ReceiptHandle"],
        first["Messages"][0]["ReceiptHandle"]
    );
}

/// AWS behavioural:
/// check_visibility_extension_capped_at_twelve_hours_from_receive_rejected.py
#[tokio::test]
async fn given_elapsed_receive_budget_when_single_and_batch_extend_then_over_budget_fails_alone_and_zero_releases()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("elapsed-budget", json!({})).await;
    for body in ["held", "release"] {
        route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": body}),
            )
            .await;
    }
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10, "VisibilityTimeout": 300}),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    let held = messages
        .iter()
        .find(|message| message["Body"] == "held")
        .unwrap();
    let released = messages
        .iter()
        .find(|message| message["Body"] == "release")
        .unwrap();
    // The budget is measured in milliseconds; let part of it elapse before
    // requesting a fresh43200 seconds, which must not restart that budget.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let message = "Value for parameter VisibilityTimeout is invalid. Reason: Total \
                   VisibilityTimeout for the message is beyond the limit [43200 seconds].";
    let single = route.post_json("ChangeMessageVisibility", &json!({"QueueUrl": url, "ReceiptHandle": held["ReceiptHandle"], "VisibilityTimeout": 43200})).await;
    assert_eq!(single.status, StatusCode::BAD_REQUEST);
    assert_eq!(single.json()["message"], message);
    let batch = route.post_json_ok("ChangeMessageVisibilityBatch", &json!({"QueueUrl": url, "Entries": [
        {"Id": "over", "ReceiptHandle": held["ReceiptHandle"], "VisibilityTimeout": 43200},
        {"Id": "release", "ReceiptHandle": released["ReceiptHandle"], "VisibilityTimeout": 0}
    ]})).await;
    assert_eq!(batch["Successful"], json!([{"Id": "release"}]));
    assert_eq!(
        batch["Failed"],
        json!([{"Id": "over", "Code": "InvalidParameterValue", "SenderFault": true, "Message": message}])
    );
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10}),
        )
        .await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(received["Messages"][0]["Body"], "release");
}

/// AWS behavioural: check_sse_sqs_is_the_default_and_exclusive_with_sse_kms.py
/// (metadata only).
#[tokio::test]
async fn given_exclusive_sse_metadata_when_modes_switch_then_refused_combinations_preserve_state_and_each_mode_keeps_plain_data()
 {
    let route = QueueRoute::start().await;
    let url = route.create_queue("sse-modes", json!({})).await;
    let names = json!([
        "SqsManagedSseEnabled",
        "KmsMasterKeyId",
        "KmsDataKeyReusePeriodSeconds"
    ]);
    let initial = json!({"SqsManagedSseEnabled": "true"});
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        initial
    );
    let both = json!({"SqsManagedSseEnabled": "true", "KmsMasterKeyId": "metadata-key"});
    let refused = route
        .post_json(
            "CreateQueue",
            &json!({"QueueName": "both-sse-modes", "Attributes": both}),
        )
        .await;
    refused.assert_json_error("com.amazonaws.sqs#InvalidAttributeName");
    assert_eq!(
        refused.json()["message"],
        "You can use one type of server-side encryption (SSE) at one time. You can either enable \
         KMS SSE or SQS SSE."
    );
    assert_eq!(
        route
            .post_json("GetQueueUrl", &json!({"QueueName": "both-sse-modes"}))
            .await
            .json()["__type"],
        "com.amazonaws.sqs#QueueDoesNotExist"
    );
    let refused = route
        .post_json(
            "SetQueueAttributes",
            &json!({"QueueUrl": url, "Attributes": both}),
        )
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refused.json()["message"],
        "You can use one type of server-side encryption (SSE) at one time. You can either enable \
         KMS SSE or SQS SSE."
    );
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        initial
    );
    for (attributes, expected) in [
        (
            json!({"KmsMasterKeyId": "metadata-key"}),
            json!({"SqsManagedSseEnabled": "false", "KmsMasterKeyId": "metadata-key", "KmsDataKeyReusePeriodSeconds": "300"}),
        ),
        (json!({"SqsManagedSseEnabled": "true"}), initial),
    ] {
        let before = route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": "before-switch-é中🧪"}),
            )
            .await;
        route
            .post_json_ok(
                "SetQueueAttributes",
                &json!({"QueueUrl": url, "Attributes": attributes}),
            )
            .await;
        assert_eq!(
            route
                .post_json_ok(
                    "GetQueueAttributes",
                    &json!({"QueueUrl": url, "AttributeNames": names})
                )
                .await["Attributes"],
            expected
        );
        let body = "metadata-mode-é中🧪";
        route
            .post_json_ok(
                "SendMessage",
                &json!({"QueueUrl": url, "MessageBody": body}),
            )
            .await;
        let received = route
            .post_json_ok(
                "ReceiveMessage",
                &json!({"QueueUrl": url, "MaxNumberOfMessages": 10}),
            )
            .await;
        let messages = received["Messages"].as_array().unwrap();
        assert_eq!(messages.len(), 2);
        let mut bodies = messages
            .iter()
            .map(|message| message["Body"].as_str().unwrap())
            .collect::<Vec<_>>();
        bodies.sort();
        assert_eq!(bodies, ["before-switch-é中🧪", body]);
        let previous = messages
            .iter()
            .find(|message| message["MessageId"] == before["MessageId"])
            .unwrap();
        assert_eq!(previous["MD5OfBody"], before["MD5OfMessageBody"]);
        for message in messages {
            route
                .post_json_ok(
                    "DeleteMessage",
                    &json!({"QueueUrl": url, "ReceiptHandle": message["ReceiptHandle"]}),
                )
                .await;
        }
    }
}

/// AWS behavioural:
/// check_clearing_kms_master_key_id_does_not_restore_sse_sqs.py (metadata
/// only).
#[tokio::test]
async fn given_cleared_key_metadata_when_messages_round_trip_then_sqs_mode_stays_disabled_until_explicitly_enabled()
 {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("clear-key", json!({"KmsMasterKeyId": "metadata-key"}))
        .await;
    let names = json!([
        "SqsManagedSseEnabled",
        "KmsMasterKeyId",
        "KmsDataKeyReusePeriodSeconds"
    ]);
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        json!({"SqsManagedSseEnabled": "false", "KmsMasterKeyId": "metadata-key", "KmsDataKeyReusePeriodSeconds": "300"})
    );
    route
        .post_json_ok(
            "SetQueueAttributes",
            &json!({"QueueUrl": url, "Attributes": {"KmsMasterKeyId": ""}}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        json!({"SqsManagedSseEnabled": "false"})
    );
    route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": "after-clear"}),
        )
        .await;
    let received = route
        .post_json_ok("ReceiveMessage", &json!({"QueueUrl": url}))
        .await;
    assert_eq!(received["Messages"][0]["Body"], "after-clear");
    route
        .post_json_ok(
            "SetQueueAttributes",
            &json!({"QueueUrl": url, "Attributes": {"SqsManagedSseEnabled": "true"}}),
        )
        .await;
    assert_eq!(
        route
            .post_json_ok(
                "GetQueueAttributes",
                &json!({"QueueUrl": url, "AttributeNames": names})
            )
            .await["Attributes"],
        json!({"SqsManagedSseEnabled": "true"})
    );
}

/// Data type suffixes obey the same character rule as SQS message bodies.
#[tokio::test]
async fn given_invalid_attribute_types_when_sent_then_the_queue_stays_empty() {
    let route = QueueRoute::start().await;
    let url = route
        .create_queue("invalid-attribute-types", json!({}))
        .await;
    for data_type in ["String.\u{1}", "Number.\u{fffe}", "Binary.\u{b}"] {
        let attribute = if data_type.starts_with("Binary") {
            json!({"DataType": data_type, "BinaryValue": "eA=="})
        } else {
            json!({"DataType": data_type, "StringValue": "1"})
        };
        let response = route
            .post_json(
                "SendMessage",
                &json!({
                    "QueueUrl": url, "MessageBody": "rejected",
                    "MessageAttributes": {"value": attribute}
                }),
            )
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{data_type:?}");
    }
    let response = route
        .post_json(
            "ReceiveMessage",
            &json!({
                "QueueUrl": url, "WaitTimeSeconds": 0
            }),
        )
        .await;
    assert_eq!(response.status, StatusCode::OK);
    assert!(response.json().get("Messages").is_none());
}
