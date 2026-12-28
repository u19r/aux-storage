//! Check SQS payload limits after HTTP decoding and before enqueueing.

use axum::http::StatusCode;
use serde_json::json;

use super::test_support::QueueRoute;

const TOO_LONG: &str =
    "Batch requests cannot be longer than 1048576 bytes. You have sent 1048577 bytes.";

/// check_default_max_message_size_is_one_mib_boundary.py
/// check_max_size_message_body_round_trip.py
#[tokio::test]
async fn given_single_message_at_size_limit_when_sent_then_only_exact_limit_round_trips() {
    let route = QueueRoute::start().await;
    let url = route.create_queue("single-limit", json!({})).await;
    let attributes = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": url, "AttributeNames": ["MaximumMessageSize"]}),
        )
        .await;
    assert_eq!(attributes["Attributes"]["MaximumMessageSize"], "1048576");
    let body = "x".repeat(1_048_576);
    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": body}),
        )
        .await;
    let refused = route
        .post_json(
            "SendMessage",
            &json!({"QueueUrl": url, "MessageBody": format!("{body}x")}),
        )
        .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        refused.json()["message"],
        "One or more parameters are invalid. Reason: Message must be shorter than 1048576 bytes."
    );
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": url, "MaxNumberOfMessages": 10}),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0]["Body"] == body);
    assert_eq!(messages[0]["MD5OfBody"], "b561f87202d04959e37588ee05cf5b10");
    assert_eq!(messages[0]["MD5OfBody"], sent["MD5OfMessageBody"]);
    let deleted = route
        .post_json(
            "DeleteMessage",
            &json!({"QueueUrl": url, "ReceiptHandle": messages[0]["ReceiptHandle"]}),
        )
        .await;
    assert_eq!(deleted.status, StatusCode::OK);
}

/// check_send_message_batch_total_at_one_mebibyte_accepted_one_byte_over_rejected.py
#[tokio::test]
async fn given_batch_of_1048577_bytes_when_sent_by_either_protocol_then_batch_request_too_long() {
    let route = QueueRoute::start().await;
    let first = "a".repeat(524_288);
    for query in [false, true] {
        let queue_url = route
            .create_queue(if query { "query-limit" } else { "json-limit" }, json!({}))
            .await;
        for second_size in [524_288, 524_289] {
            let second = "b".repeat(second_size);
            let response = if query {
                route
                    .post_form(
                        "/queue",
                        &[
                            ("Action", "SendMessageBatch"),
                            ("QueueUrl", &queue_url),
                            ("SendMessageBatchRequestEntry.1.Id", "a"),
                            ("SendMessageBatchRequestEntry.1.MessageBody", &first),
                            ("SendMessageBatchRequestEntry.2.Id", "b"),
                            ("SendMessageBatchRequestEntry.2.MessageBody", &second),
                        ],
                    )
                    .await
            } else {
                route.post_json("SendMessageBatch", &json!({
                    "QueueUrl": queue_url,
                    "Entries": [{"Id": "a", "MessageBody": first}, {"Id": "b", "MessageBody": second}]
                })).await
            };
            if second_size == 524_288 {
                assert_eq!(response.status, StatusCode::OK, "{}", response.body);
                let successful = if query {
                    response
                        .xml_all(
                            "SendMessageBatchResponse/SendMessageBatchResult/\
                             SendMessageBatchResultEntry/Id",
                        )
                        .len()
                } else {
                    response.json()["Successful"].as_array().unwrap().len()
                };
                assert_eq!(successful, 2);
            } else {
                assert_eq!(response.status, StatusCode::BAD_REQUEST);
                if query {
                    assert_eq!(
                        response.xml("ErrorResponse/Error/Code").as_deref(),
                        Some("AWS.SimpleQueueService.BatchRequestTooLong")
                    );
                    assert!(response.body.contains(TOO_LONG), "{}", response.body);
                } else {
                    assert_eq!(
                        response.json()["__type"],
                        "com.amazonaws.sqs#BatchRequestTooLong"
                    );
                    assert_eq!(response.json()["message"], TOO_LONG);
                }
            }
        }
        let received = route
            .post_json_ok(
                "ReceiveMessage",
                &json!({"QueueUrl": queue_url, "MaxNumberOfMessages": 10}),
            )
            .await;
        let mut bodies: Vec<_> = received["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["Body"].as_str().unwrap())
            .collect();
        bodies.sort_unstable();
        assert!(bodies == [first.as_str(), "b".repeat(524_288).as_str()]);
    }
}
