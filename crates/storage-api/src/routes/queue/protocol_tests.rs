//! SQS wire protocol scenarios (W14-P) through the assembled `/queue` route.

use axum::http::StatusCode;
use serde::Deserialize;
use serde_json::{Value, json};

use super::test_support::QueueRoute;

/// RFC 9110 section 8.3.1: media types are case-insensitive and parameters
/// do not change the type. A longer subtype is a different media type.
#[tokio::test]
async fn given_content_type_variants_when_posted_then_only_complete_supported_media_types_dispatch()
{
    let route = QueueRoute::start().await;
    for content_type in [
        "application/x-amz-json-1.0-extra",
        "application/x-www-form-urlencoded-extra",
    ] {
        let body = if content_type.contains("json") {
            json!({"QueueName": "wrong-media-type"}).to_string()
        } else {
            "Action=CreateQueue&QueueName=wrong-media-type".to_owned()
        };
        let response = route
            .post("/queue", content_type, Some("AmazonSQS.CreateQueue"), body)
            .await;
        assert_eq!(
            response.status,
            StatusCode::NOT_FOUND,
            "{content_type}: {}",
            response.body
        );
        assert_eq!(response.body, "<UnknownOperationException/>\n");
    }
    route
        .post_json("GetQueueUrl", &json!({"QueueName": "wrong-media-type"}))
        .await
        .assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");

    for content_type in [
        "Application/X-Amz-Json-1.0",
        "application/x-amz-json-1.0 ; charset=utf-8",
    ] {
        let response = route
            .post(
                "/queue",
                content_type,
                Some("AmazonSQS.CreateQueue"),
                json!({"QueueName": "json-media-type"}).to_string(),
            )
            .await;
        assert_eq!(
            response.status,
            StatusCode::OK,
            "{content_type}: {}",
            response.body
        );
        assert!(response.json()["QueueUrl"].as_str().is_some());
    }
    for content_type in [
        "Application/X-Www-Form-Urlencoded",
        "application/x-www-form-urlencoded ; charset=utf-8",
    ] {
        // Query's Action selects the operation even when an unrelated JSON
        // target is present. Its error must stay XML with the Query wording.
        let response = route
            .post(
                "/queue",
                content_type,
                Some("AmazonSQS.CreateQueue"),
                "Action=GetQueueUrl&QueueName=missing-media-type".to_owned(),
            )
            .await;
        response.assert_query_error(
            "AWS.SimpleQueueService.NonExistentQueue",
            "The specified queue does not exist for this wsdl version.",
        );
    }
}

#[derive(Deserialize)]
struct ProtocolRejections {
    json: Vec<JsonRejection>,
    query: Vec<QueryRejection>,
}

#[derive(Deserialize)]
struct JsonRejection {
    name: String,
    action: String,
    request: Value,
    code: String,
    response: Value,
}

#[derive(Deserialize)]
struct QueryRejection {
    name: String,
    fields: Vec<(String, String)>,
    code: String,
    message: String,
}

/// Required and null members, malformed Query members, and AWS behavioural
/// check_receive_message_attribute_names_wrong_json_type_rejected.py and
/// check_custom_type_message_attribute_value_errors_use_different_type_names.
/// py, check_query_protocol_refusals_are_xml_error_responses_rejected.py.
#[tokio::test]
async fn given_invalid_protocol_members_when_posted_then_exact_errors_leave_the_message_unclaimed()
{
    let route = QueueRoute::start().await;
    let url = route.create_queue("protocol-rejections", json!({})).await;
    let cases: ProtocolRejections = serde_json::from_str(
        &include_str!("../../../fixtures/sqs-protocol-rejections.json").replace("$queue", &url),
    )
    .unwrap();
    let attributes = json!({
        "Color": {"DataType": "String", "StringValue": "blue"},
        "N": {"DataType": "String.custom", "StringValue": "ok-value"}
    });
    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({
                "QueueUrl": url, "MessageBody": "accepted", "MessageAttributes": attributes
            }),
        )
        .await;

    for case in cases.json {
        let response = route.post_json(&case.action, &case.request).await;
        assert_eq!(
            response.status,
            StatusCode::BAD_REQUEST,
            "{}: {}",
            case.name,
            response.body
        );
        assert_eq!(response.json(), case.response, "{}", case.name);
        assert_eq!(
            response.header("x-amzn-query-error"),
            Some(format!("{};Sender", case.code).as_str()),
            "{}",
            case.name
        );
    }
    for case in cases.query {
        let fields = case
            .fields
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .collect::<Vec<_>>();
        let response = route.post_form("/queue", &fields).await;
        assert_eq!(
            response.status,
            StatusCode::BAD_REQUEST,
            "{}: {}",
            case.name,
            response.body
        );
        response.assert_query_error(&case.code, &case.message);
    }

    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({
                "QueueUrl": url, "MaxNumberOfMessages": 10, "MessageAttributeNames": ["All"]
            }),
        )
        .await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["MessageId"], sent["MessageId"]);
    assert_eq!(messages[0]["Body"], "accepted");
    assert_eq!(messages[0]["MessageAttributes"], attributes);
    let read = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({
                "QueueUrl": url, "AttributeNames": [
                    "DelaySeconds", "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesDelayed", "ApproximateNumberOfMessagesNotVisible"
                ]
            }),
        )
        .await;
    assert_eq!(
        read["Attributes"],
        json!({
            "DelaySeconds": "0", "ApproximateNumberOfMessages": "0",
            "ApproximateNumberOfMessagesDelayed": "0", "ApproximateNumberOfMessagesNotVisible": "1"
        })
    );
    let listed = route.post_json_ok("ListQueues", &json!({})).await;
    assert_eq!(listed["QueueUrls"], json!([url]));
}

#[tokio::test]
async fn given_malformed_json_when_posted_then_it_is_rejected_without_creating_a_queue() {
    let route = QueueRoute::start().await;

    for body in [
        "{",
        r#"{"QueueName":"bad-tail"}garbage"#,
        r#"{"QueueName":"bad-tail","Attributes":null}{}"#,
    ] {
        route
            .post(
                "/queue",
                "application/x-amz-json-1.0",
                Some("AmazonSQS.CreateQueue"),
                body.to_owned(),
            )
            .await
            .assert_json_error("com.amazon.coral.service#InvalidParameterValueException");
    }
    route
        .post_json("GetQueueUrl", &json!({"QueueName":"bad-tail"}))
        .await
        .assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");
}

#[tokio::test]
async fn given_unknown_action_when_posted_in_either_protocol_then_invalid_action() {
    let route = QueueRoute::start().await;

    for (fields, message) in [
        (
            vec![("Action", "Bogus")],
            "The action Bogus is not valid for this endpoint.",
        ),
        (
            vec![("Version", "2012-11-05")],
            "The request must contain an action.",
        ),
        (
            vec![("Action", "PublishMessage")],
            "The action PublishMessage is not valid for this endpoint.",
        ),
    ] {
        route
            .post_form("/queue", &fields)
            .await
            .assert_query_error("InvalidAction", message);
    }
    let json = route.post_json("Bogus", &json!({})).await;
    json.assert_json_error("com.amazonaws.sqs#InvalidAction");
    assert_eq!(
        json.header("x-amzn-query-error"),
        Some("InvalidAction;Sender")
    );
}

#[tokio::test]
async fn given_queue_with_other_attributes_when_created_again_then_name_clash_codes_match() {
    let route = QueueRoute::start().await;
    route
        .create_queue("orders", json!({"VisibilityTimeout": "30"}))
        .await;

    let query = route
        .post_form(
            "/queue",
            &[
                ("Action", "CreateQueue"),
                ("QueueName", "orders"),
                ("Attribute.1.Name", "VisibilityTimeout"),
                ("Attribute.1.Value", "60"),
            ],
        )
        .await;
    assert_eq!(query.status, StatusCode::BAD_REQUEST, "{}", query.body);
    assert_eq!(
        query.xml("ErrorResponse/Error/Code").as_deref(),
        Some("QueueAlreadyExists")
    );
    assert_eq!(
        query.header("x-amzn-query-error"),
        Some("QueueAlreadyExists;Sender")
    );
    let json = route
        .post_json(
            "CreateQueue",
            &json!({"QueueName": "orders", "Attributes": {"VisibilityTimeout": "60"}}),
        )
        .await;
    assert_eq!(json.json()["__type"], "com.amazonaws.sqs#QueueNameExists");
}

/// D3 and probe 12: an unknown top-level JSON member is ignored.
#[tokio::test]
async fn given_unknown_json_member_when_queue_is_created_then_it_is_ignored() {
    let route = QueueRoute::start().await;

    route
        .post_json_ok(
            "CreateQueue",
            &json!({"QueueName": "x", "Tags": {"env": "dev"}, "WaitTimeSecond": 5}),
        )
        .await;
}

/// W14-Q1: entry message attributes survive the Query protocol (C12).
#[tokio::test]
async fn given_query_batch_entry_attributes_when_sent_then_receive_returns_them() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("orders", json!({})).await;

    let sent = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessageBatch"),
                ("QueueUrl", &queue_url),
                ("SendMessageBatchRequestEntry.1.Id", "a"),
                ("SendMessageBatchRequestEntry.1.MessageBody", "body"),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Name",
                    "trace",
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.DataType",
                    "String",
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.StringValue",
                    "abc",
                ),
            ],
        )
        .await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.body);

    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({"QueueUrl": queue_url, "MessageAttributeNames": ["All"]}),
        )
        .await;
    assert_eq!(
        received["Messages"][0]["MessageAttributes"]["trace"]["StringValue"],
        "abc"
    );
}

#[tokio::test]
async fn given_indexed_query_members_when_decoded_then_lists_maps_and_entries_follow_the_index() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("ordered", json!({})).await;

    let sent = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessageBatch"),
                ("QueueUrl", &queue_url),
                ("SendMessageBatchRequestEntry.2.Id", "second"),
                ("SendMessageBatchRequestEntry.2.MessageBody", "two"),
                ("SendMessageBatchRequestEntry.1.Id", "first"),
                ("SendMessageBatchRequestEntry.1.MessageBody", "one"),
                ("SendMessageBatchRequestEntry.1.DelaySeconds", "0"),
                ("UnknownParameter", "ignored"),
            ],
        )
        .await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.body);

    let set = route
        .post_form(
            "/queue",
            &[
                ("Action", "SetQueueAttributes"),
                ("QueueUrl", &queue_url),
                ("Attribute.2.Name", "DelaySeconds"),
                ("Attribute.2.Value", "5"),
                ("Attribute.1.Name", "VisibilityTimeout"),
                ("Attribute.1.Value", "40"),
            ],
        )
        .await;
    assert_eq!(set.status, StatusCode::OK, "{}", set.body);
    let attributes = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({"QueueUrl": queue_url, "AttributeNames": ["DelaySeconds", "VisibilityTimeout"]}),
        )
        .await;
    assert_eq!(attributes["Attributes"]["DelaySeconds"], "5");
    assert_eq!(attributes["Attributes"]["VisibilityTimeout"], "40");
}

/// W14-P1 and probe 1: a Query response is structured XML.
#[tokio::test]
async fn given_queue_when_query_gets_its_url_then_response_is_structured_xml() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("orders", json!({})).await;

    let response = route
        .post_form(
            "/queue",
            &[
                ("Action", "GetQueueUrl"),
                ("Version", "2012-11-05"),
                ("QueueName", "orders"),
            ],
        )
        .await;

    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    assert_eq!(
        response.header("content-type"),
        Some("text/xml; charset=utf-8")
    );
    assert!(response.header("x-amzn-requestid").is_some());
    assert_eq!(
        response
            .xml("GetQueueUrlResponse/GetQueueUrlResult/QueueUrl")
            .as_deref(),
        Some(queue_url.as_str())
    );
    assert!(
        response
            .xml("GetQueueUrlResponse/ResponseMetadata/RequestId")
            .is_some()
    );
    let deleted = route
        .post_form(
            "/queue",
            &[("Action", "DeleteQueue"), ("QueueUrl", &queue_url)],
        )
        .await;
    assert_eq!(deleted.status, StatusCode::OK, "{}", deleted.body);
    assert!(!deleted.has_xml_element("DeleteQueueResult"));
}

/// W14-P2: Query results use AWS element names, never `member`. The shapes
/// are documentation-derived, not SDK-verified.
#[tokio::test]
async fn given_messages_when_query_batches_and_receives_then_elements_use_aws_names() {
    let route = QueueRoute::start().await;
    let created = route
        .post_json_ok(
            "CreateQueue",
            &json!({"QueueName": "orders", "Attributes": {"MaximumMessageSize": "1024"}}),
        )
        .await;
    let queue_url = created["QueueUrl"].as_str().unwrap().to_owned();
    let too_long = "x".repeat(2_000);

    let batch = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessageBatch"),
                ("QueueUrl", &queue_url),
                ("SendMessageBatchRequestEntry.1.Id", "a"),
                ("SendMessageBatchRequestEntry.1.MessageBody", "hello"),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Name",
                    "trace",
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.DataType",
                    "String",
                ),
                (
                    "SendMessageBatchRequestEntry.1.MessageAttribute.1.Value.StringValue",
                    "abc",
                ),
                ("SendMessageBatchRequestEntry.2.Id", "b"),
                ("SendMessageBatchRequestEntry.2.MessageBody", &too_long),
            ],
        )
        .await;
    assert_eq!(batch.status, StatusCode::OK, "{}", batch.body);
    let result = "SendMessageBatchResponse/SendMessageBatchResult";
    assert_eq!(
        batch.xml_all(&format!("{result}/SendMessageBatchResultEntry/Id")),
        ["a"]
    );
    assert!(
        batch
            .xml(&format!(
                "{result}/SendMessageBatchResultEntry/MD5OfMessageAttributes"
            ))
            .is_some()
    );
    assert_eq!(
        batch.xml_all(&format!("{result}/BatchResultErrorEntry/Id")),
        ["b"]
    );
    assert!(!batch.has_xml_element("member"));

    let received = route
        .post_form(
            "/queue",
            &[
                ("Action", "ReceiveMessage"),
                ("QueueUrl", &queue_url),
                ("MessageAttributeName.1", "All"),
                ("AttributeName.1", "All"),
            ],
        )
        .await;
    assert_eq!(received.status, StatusCode::OK, "{}", received.body);
    let message = "ReceiveMessageResponse/ReceiveMessageResult/Message";
    for (field, expected) in [
        ("Body", "hello"),
        ("MessageAttribute/Name", "trace"),
        ("MessageAttribute/Value/StringValue", "abc"),
    ] {
        assert_eq!(
            received.xml(&format!("{message}/{field}")).as_deref(),
            Some(expected),
            "{field}"
        );
    }
    assert!(
        received
            .xml_all(&format!("{message}/Attribute/Name"))
            .contains(&"SentTimestamp".to_owned())
    );
    assert!(!received.has_xml_element("member"));
}

/// W14-P3 and probe 6: the Query code keeps the AWS prefix and the Query text.
#[tokio::test]
async fn given_missing_queue_when_query_deletes_it_then_error_keeps_aws_prefix() {
    let route = QueueRoute::start().await;

    let response = route
        .post_form(
            "/queue",
            &[
                ("Action", "DeleteQueue"),
                ("QueueUrl", "http://localhost/queue/000000000000/ghost"),
            ],
        )
        .await;

    response.assert_query_error(
        "AWS.SimpleQueueService.NonExistentQueue",
        "The specified queue does not exist for this wsdl version.",
    );
}

/// W14-P4: queue URL forms (D7).
#[tokio::test]
async fn given_queue_when_sent_through_each_url_form_then_only_the_configured_account_works() {
    let route = QueueRoute::start_with_base("http://aux:3000/queue").await;
    route.create_queue("orders", json!({})).await;

    let by_path = route
        .post_form(
            "/queue/000000000000/orders",
            &[("Action", "SendMessage"), ("MessageBody", "one")],
        )
        .await;
    assert_eq!(by_path.status, StatusCode::OK, "{}", by_path.body);
    route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": "http://localhost:4566/000000000000/orders", "MessageBody": "two"}),
        )
        .await;
    let other_account = route
        .post_json(
            "SendMessage",
            &json!({"QueueUrl": "http://aux:3000/queue/111111111111/orders", "MessageBody": "three"}),
        )
        .await;
    other_account.assert_json_error("com.amazonaws.sqs#QueueDoesNotExist");
    let path_other_account = route
        .post_form(
            "/queue/111111111111/orders",
            &[("Action", "SendMessage"), ("MessageBody", "four")],
        )
        .await;
    assert_eq!(
        path_other_account
            .xml("ErrorResponse/Error/Code")
            .as_deref(),
        Some("AWS.SimpleQueueService.NonExistentQueue")
    );

    let attributes = route
        .post_json_ok(
            "GetQueueAttributes",
            &json!({
                "QueueUrl": "http://aux:3000/queue/000000000000/orders",
                "AttributeNames": ["ApproximateNumberOfMessages"]
            }),
        )
        .await;
    assert_eq!(attributes["Attributes"]["ApproximateNumberOfMessages"], "2");
}

/// W14-L3 Query shape and probe 7: `ListQueuesResult` holds `QueueUrl`
/// elements and a `NextToken`.
#[tokio::test]
async fn given_queues_when_query_lists_one_page_then_result_has_urls_and_token() {
    let route = QueueRoute::start().await;
    let first = route.create_queue("p-a", json!({})).await;
    route.create_queue("p-b", json!({})).await;

    let page = route
        .post_form(
            "/queue",
            &[
                ("Action", "ListQueues"),
                ("QueueNamePrefix", "p-"),
                ("MaxResults", "1"),
            ],
        )
        .await;

    assert_eq!(page.status, StatusCode::OK, "{}", page.body);
    let result = "ListQueuesResponse/ListQueuesResult";
    assert_eq!(page.xml_all(&format!("{result}/QueueUrl")), [first]);
    assert!(page.xml(&format!("{result}/NextToken")).is_some());
}

/// Tags and the trace header through the Query protocol; the shapes are
/// documentation-derived, not SDK-verified.
#[tokio::test]
async fn given_query_tags_and_trace_header_when_sent_then_results_use_aws_elements() {
    let route = QueueRoute::start().await;
    let created = route
        .post_form(
            "/queue",
            &[
                ("Action", "CreateQueue"),
                ("QueueName", "tagged"),
                ("Tag.1.Key", "env"),
                ("Tag.1.Value", "dev"),
            ],
        )
        .await;
    let queue_url = created
        .xml("CreateQueueResponse/CreateQueueResult/QueueUrl")
        .unwrap();
    let tags = route
        .post_form(
            "/queue",
            &[("Action", "ListQueueTags"), ("QueueUrl", &queue_url)],
        )
        .await;
    let result = "ListQueueTagsResponse/ListQueueTagsResult/Tag";
    assert_eq!(tags.xml(&format!("{result}/Key")).as_deref(), Some("env"));
    assert_eq!(tags.xml(&format!("{result}/Value")).as_deref(), Some("dev"));

    let sent = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessage"),
                ("QueueUrl", &queue_url),
                ("MessageBody", "x"),
                ("MessageSystemAttribute.1.Name", "AWSTraceHeader"),
                ("MessageSystemAttribute.1.Value.DataType", "String"),
                ("MessageSystemAttribute.1.Value.StringValue", "Root=1-abc"),
            ],
        )
        .await;
    assert!(
        sent.xml("SendMessageResponse/SendMessageResult/MD5OfMessageSystemAttributes")
            .is_some(),
        "{}",
        sent.body
    );
}

/// Review R1: a deep Query parameter name is rejected before any recursion.
#[tokio::test]
async fn given_query_name_with_100_kb_of_segments_when_posted_then_invalid_parameter_value() {
    let route = QueueRoute::start().await;
    let name = "a.".repeat(50_000);

    let response = route
        .post_form("/queue", &[("Action", "ListQueues"), (&name, "1")])
        .await;

    assert_eq!(response.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        response.xml("ErrorResponse/Error/Code").as_deref(),
        Some("InvalidParameterValue")
    );
}

/// Review R3, R4, L3, L7: XML text rules, `PublishMessage` on a queue URL,
/// Query indexes, and batch count codes.
#[tokio::test]
async fn given_review_cases_when_posted_then_aws_shapes_are_kept() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("review", json!({})).await;

    let sent = route
        .post_json(
            "SendMessage",
            &json!({"QueueUrl": queue_url, "MessageBody": "a\r\nb"}),
        )
        .await;
    assert_eq!(sent.status, StatusCode::OK, "{}", sent.body);
    let received = route
        .post_form(
            "/queue",
            &[("Action", "ReceiveMessage"), ("QueueUrl", &queue_url)],
        )
        .await;
    assert!(received.body.contains("a&#xD;\nb"), "{}", received.body);
    assert_eq!(
        received
            .xml("ReceiveMessageResponse/ReceiveMessageResult/Message/Body")
            .as_deref(),
        Some("a\r\nb")
    );

    let control = json!({"QueueUrl": queue_url, "MessageBody": "x", "MessageAttributes":
        {"k": {"DataType": "String", "StringValue": "\u{1}"}}});
    assert_eq!(
        route.post_json("SendMessage", &control).await.status,
        StatusCode::BAD_REQUEST
    );

    let published = route
        .post(
            "/queue/000000000000/review",
            "application/x-amz-json-1.0",
            Some("AmazonSQS.PublishMessage"),
            json!({"MessageId": "07070707-0707-0707-0707-070707070707", "Message": {"MessageBody": "p"}})
                .to_string(),
        )
        .await;
    assert_eq!(published.status, StatusCode::OK, "{}", published.body);

    for index in ["0", "01", "x"] {
        let name = format!("Attribute.{index}.Name");
        let value = format!("Attribute.{index}.Value");
        let response = route
            .post_form(
                "/queue",
                &[
                    ("Action", "SetQueueAttributes"),
                    ("QueueUrl", &queue_url),
                    (&name, "DelaySeconds"),
                    (&value, "0"),
                ],
            )
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{index}");
    }

    let empty = route
        .post_json(
            "SendMessageBatch",
            &json!({"QueueUrl": queue_url, "Entries": []}),
        )
        .await;
    assert_eq!(
        empty.header("x-amzn-query-error"),
        Some("AWS.SimpleQueueService.EmptyBatchRequest;Sender")
    );
}

/// Review R5 and R6: size bounds (not probed) and the probe 9 redrive texts.
#[tokio::test]
async fn given_large_values_or_bad_redrive_policies_when_set_then_aws_errors() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("limits", json!({})).await;
    let set =
        |name: &str, value: String| json!({"QueueUrl": queue_url, "Attributes": {name: value}});

    for body in [
        set("KmsMasterKeyId", "k".repeat(2_049)),
        set("Policy", format!(r#"{{"a":"{}"}}"#, "p".repeat(95_000))),
    ] {
        let response = route.post_json("SetQueueAttributes", &body).await;
        assert_eq!(
            response.status,
            StatusCode::BAD_REQUEST,
            "{}",
            response.body
        );
    }
    let arn = "arn:aws:sqs:us-east-1:000000000000:limits";
    for (policy, code, reason) in [
        ("{not json".to_owned(), "InvalidAttributeValue", None),
        (
            "{}".to_owned(),
            "InvalidParameterValue",
            Some("Redrive policy does not contain mandatory attribute: maxReceiveCount."),
        ),
        (
            format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":1,"foo":1}}"#),
            "InvalidParameterValue",
            Some(
                "Only following attributes are supported: [maxReceiveCount, deadLetterTargetArn].",
            ),
        ),
        (
            format!(r#"{{"deadLetterTargetArn":"{arn}","maxReceiveCount":"abc"}}"#),
            "InvalidParameterValue",
            Some(
                "Invalid value for maxReceiveCount: abc, valid values are from 1 to 1000 both \
                 inclusive.",
            ),
        ),
    ] {
        let response = route
            .post_json("SetQueueAttributes", &set("RedrivePolicy", policy.clone()))
            .await;
        assert_eq!(
            response.header("x-amzn-query-error"),
            Some(format!("{code};Sender").as_str()),
            "{policy}"
        );
        let message = response.json()["message"].as_str().unwrap().to_owned();
        match reason {
            Some(reason) => assert_eq!(
                message,
                format!("Value {policy} for parameter RedrivePolicy is invalid. Reason: {reason}")
            ),
            None => assert_eq!(
                message,
                "Invalid value for the parameter RedrivePolicy. Reason: Redrive policy is not a \
                 valid JSON map."
            ),
        }
    }
}

/// Review L10: a queue URL path with a trailing `/` is the queue's route.
#[tokio::test]
async fn given_queue_url_path_with_trailing_slash_when_posted_then_it_is_routed() {
    let route = QueueRoute::start().await;
    route.create_queue("slash", json!({})).await;
    let response = route
        .post_form(
            "/queue/000000000000/slash/",
            &[("Action", "SendMessage"), ("MessageBody", "x")],
        )
        .await;
    assert_eq!(response.status, StatusCode::OK, "{}", response.body);
    assert!(response.has_xml_element("MessageId"));
}

/// Review L10: a refused ingress slot and an oversized body are answered in
/// the SQS shape of the request's protocol.
#[tokio::test]
async fn given_refused_slot_or_large_body_when_posted_then_the_error_has_the_sqs_shape() {
    let refused = QueueRoute::start_without_ingress().await;
    let query = refused
        .post_form("/queue", &[("Action", "ListQueues")])
        .await;
    assert_eq!(query.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        query.xml("ErrorResponse/Error/Code").as_deref(),
        Some("ServiceUnavailable")
    );
    assert_eq!(query.header("retry-after"), Some("1"));
    let json = refused
        .post_json("ListQueues", &serde_json::json!({}))
        .await;
    assert_eq!(json.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json.header("retry-after"), Some("1"));
    assert_eq!(
        json.json()["__type"],
        "com.amazon.coral.service#ServiceUnavailableException"
    );

    let route = QueueRoute::start().await;
    for (content_type, target, body) in [
        (
            "application/x-www-form-urlencoded",
            None,
            format!("Action=ListQueues&Pad={}", "x".repeat(5 * 1024 * 1024)),
        ),
        (
            "application/x-amz-json-1.0",
            Some("AmazonSQS.ListQueues"),
            json!({"Pad": "x".repeat(5 * 1024 * 1024)}).to_string(),
        ),
    ] {
        let response = route.post("/queue", content_type, target, body).await;
        assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
        if target.is_some() {
            assert_eq!(
                response.json()["__type"],
                "com.amazon.coral.service#InvalidParameterValueException"
            );
        } else {
            assert_eq!(
                response.xml("ErrorResponse/Error/Code").as_deref(),
                Some("InvalidParameterValue")
            );
        }
    }
}

/// Review L2, L4, L5: batch errors name the entry; another action's entry
/// prefix is ignored; no internal code reaches the client.
#[tokio::test]
async fn given_query_entry_members_when_decoded_then_missing_ids_are_named_and_foreign_prefixes_are_ignored()
 {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("members", json!({})).await;
    let entry = route
        .post_form(
            "/queue",
            &[
                ("Action", "DeleteMessageBatch"),
                ("QueueUrl", &queue_url),
                ("DeleteMessageBatchRequestEntry.1.Id", "a"),
                ("DeleteMessageBatchRequestEntry.1.ReceiptHandle", "h"),
                ("DeleteMessageBatchRequestEntry.2.ReceiptHandle", "h"),
            ],
        )
        .await;
    assert_eq!(
        entry.xml("ErrorResponse/Error/Message").as_deref(),
        Some("The request must contain the parameter DeleteMessageBatchRequestEntry.2.Id.")
    );

    let foreign = route
        .post_form(
            "/queue",
            &[
                ("Action", "SendMessage"),
                ("QueueUrl", &queue_url),
                ("MessageBody", "x"),
                ("DeleteMessageBatchRequestEntry.1.Id", "a"),
            ],
        )
        .await;
    assert_eq!(foreign.status, StatusCode::OK, "{}", foreign.body);

    let content_type = route
        .post("/queue", "application/json", None, "{}".to_owned())
        .await;
    assert!(!content_type.body.contains("unsupported_content_type"));
}

/// SQS returns a hyphenated UUID. PublishMessage rejects the old 24-hex form.
#[tokio::test]
async fn given_send_message_when_answered_then_message_id_is_a_hyphenated_uuid() {
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("uuid-id", json!({})).await;

    let sent = route
        .post_json_ok(
            "SendMessage",
            &json!({"QueueUrl": queue_url, "MessageBody": "x"}),
        )
        .await;
    let message_id = sent["MessageId"].as_str().expect("MessageId string");
    assert_eq!(message_id.len(), 36, "{message_id}");
    let uuid = uuid::Uuid::try_parse(message_id).expect("MessageId should be a UUID");
    assert_eq!(uuid.hyphenated().to_string(), message_id);

    let published = route
        .post(
            "/queue/000000000000/uuid-id",
            "application/x-amz-json-1.0",
            Some("AmazonSQS.PublishMessage"),
            json!({"MessageId": "070707070707070707070707", "Message": {"MessageBody": "p"}})
                .to_string(),
        )
        .await;
    assert_eq!(
        published.status,
        StatusCode::BAD_REQUEST,
        "{}",
        published.body
    );
}

/// SendMessage permits tab, line feed and carriage return, but rejects other
/// XML control characters: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SendMessage.html
#[tokio::test]
async fn given_disallowed_body_characters_when_sent_by_either_protocol_then_no_message_is_written()
{
    let route = QueueRoute::start().await;
    let queue_url = route.create_queue("body-characters", json!({})).await;
    for body in ["before\0after", "before\u{1}after", "before\u{fffe}after"] {
        let json = route
            .post_json(
                "SendMessage",
                &json!({
                    "QueueUrl": queue_url, "MessageBody": body
                }),
            )
            .await;
        json.assert_json_error("com.amazonaws.sqs#InvalidMessageContents");
        let query = route
            .post_form(
                "/queue",
                &[
                    ("Action", "SendMessage"),
                    ("QueueUrl", &queue_url),
                    ("MessageBody", body),
                ],
            )
            .await;
        assert_eq!(query.status, StatusCode::BAD_REQUEST, "{}", query.body);
        assert_eq!(
            query.xml("ErrorResponse/Error/Code").as_deref(),
            Some("InvalidMessageContents")
        );
    }
    let received = route
        .post_json_ok(
            "ReceiveMessage",
            &json!({
                "QueueUrl": queue_url, "WaitTimeSeconds": 0
            }),
        )
        .await;
    assert_eq!(received, json!({}));
}
