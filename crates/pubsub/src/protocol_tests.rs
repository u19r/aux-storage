use http_error::HttpApiError;
use pubsub_provider::{
    PubsubError, PubsubMessageId, PubsubValidationKind, SubscriptionProtocol, TopicArn,
};
use serde::Deserialize;

use crate::protocol::{
    PubsubAction, PubsubSuccess, SubscriptionView, decode_query_request, render_query_api_error,
    render_query_success,
};

#[test]
fn decode_query_create_topic_attributes() {
    let action = decode_query_request(
        b"Action=CreateTopic&Version=2010-03-31&Name=orders&Attributes.entry.1.key=DisplayName&Attributes.entry.1.value=Orders",
    )
    .unwrap();

    match action {
        PubsubAction::CreateTopic(request) => {
            assert_eq!(request.name.as_str(), "orders");
            assert_eq!(
                request.attributes.get("DisplayName"),
                Some(&"Orders".to_string())
            );
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn decode_query_subscribe_with_extra_json() {
    let action = decode_query_request(
        b"Action=Subscribe&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Protocol=https&Endpoint=https%3A%2F%2Fexample.com%2Fhook&ExtraJson=%7B%22token_ref%22%3A%22secret%22%7D",
    )
    .unwrap();

    match action {
        PubsubAction::Subscribe { request, .. } => {
            assert_eq!(request.protocol, SubscriptionProtocol::Https);
            assert_eq!(request.extra_json["token_ref"], "secret");
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn decode_query_publish_message_attributes() {
    let action = decode_query_request(
        b"Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Message=hello&MessageAttributes.entry.1.Name=event&MessageAttributes.entry.1.Value.DataType=String&MessageAttributes.entry.1.Value.StringValue=created",
    )
    .unwrap();

    match action {
        PubsubAction::Publish(request) => {
            assert_eq!(request.message, "hello");
            assert_eq!(
                request.message_attributes.get("event"),
                Some(&pubsub_provider::MessageAttribute::String(
                    "created".to_string()
                ))
            );
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn decode_query_set_subscription_attributes_named_attribute() {
    let action = decode_query_request(
        b"Action=SetSubscriptionAttributes&SubscriptionArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders%3Asub&AttributeName=RawMessageDelivery&AttributeValue=true",
    )
    .unwrap();

    match action {
        PubsubAction::SetSubscriptionAttributes(request) => {
            assert_eq!(
                request.attributes.get("RawMessageDelivery"),
                Some(&"true".to_string())
            );
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn decode_query_confirm_subscription() {
    let action = decode_query_request(
        b"Action=ConfirmSubscription&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Token=token-1",
    )
    .unwrap();

    match action {
        PubsubAction::ConfirmSubscription(request) => {
            assert_eq!(
                request.topic_arn.as_str(),
                "arn:aws:sns:us-east-1:000000000000:orders"
            );
            assert_eq!(request.token, "token-1");
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn given_omitted_attribute_value_when_decoded_then_attribute_owner_receives_empty_value() {
    let action = decode_query_request(
        b"Action=SetTopicAttributes&TopicArn=arn:aws:sns:us-east-1:000000000000:orders&AttributeName=DisplayName",
    )
    .unwrap();
    let PubsubAction::SetTopicAttributes(request) = action else {
        panic!("expected topic attribute update");
    };
    assert_eq!(request.attributes["DisplayName"], "");

    let action = decode_query_request(
        b"Action=SetSubscriptionAttributes&SubscriptionArn=arn:aws:sns:us-east-1:000000000000:orders:sub&AttributeName=FilterPolicy",
    )
    .unwrap();
    let PubsubAction::SetSubscriptionAttributes(request) = action else {
        panic!("expected subscription attribute update");
    };
    assert_eq!(request.attributes["FilterPolicy"], "");
}

#[test]
fn given_operations_without_results_when_rendered_then_metadata_is_the_only_response_child() {
    for (operation, success) in [
        ("DeleteTopic", PubsubSuccess::DeleteTopic),
        ("SetTopicAttributes", PubsubSuccess::SetTopicAttributes),
        (
            "SetSubscriptionAttributes",
            PubsubSuccess::SetSubscriptionAttributes,
        ),
        ("Unsubscribe", PubsubSuccess::Unsubscribe),
        ("TagResource", PubsubSuccess::TagResource),
        ("UntagResource", PubsubSuccess::UntagResource),
    ] {
        assert_eq!(
            render_query_success(&success, "request-id"),
            format!(
                "<{operation}Response xmlns=\"https://sns.amazonaws.com/doc/2010-03-31/\"><ResponseMetadata><RequestId>request-id</RequestId></ResponseMetadata></{operation}Response>"
            )
        );
    }
}

#[test]
fn decode_query_errors_use_aws_query_error_kinds() {
    assert_decode_error(
        b"Version=2010-03-31",
        "InvalidParameter",
        "Invalid parameter: AttributeName",
    );
    assert_decode_error(
        b"Action=Unsupported&Version=2010-03-31",
        "InvalidParameter",
        "Invalid parameter: AttributeName",
    );
    assert_decode_error(
        b"Action=CreateTopic&Version=2010-03-31",
        "InvalidParameter",
        "Invalid parameter: AttributeName",
    );
    assert_decode_error(
        b"Action=Subscribe&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Protocol=ftp&Endpoint=https%3A%2F%2Fexample.com%2Fhook",
        "InvalidParameter",
        "Invalid parameter: Amazon SNS does not support this protocol string: ftp",
    );
    assert_decode_error(
        b"Action=Publish&TopicArn=invalid&Message=hello",
        "InvalidParameter",
        "Invalid parameter: TopicArn Reason: An ARN must have at least 6 elements, not 1",
    );
}

#[test]
fn render_query_create_topic_response_shape() {
    let topic_arn = TopicArn::new("arn:aws:sns:us-east-1:000000000000:orders").unwrap();
    let xml = render_query_success(
        &PubsubSuccess::CreateTopic { topic_arn },
        "00000000-0000-0000-0000-000000000000",
    );

    assert!(
        xml.starts_with(
            "<CreateTopicResponse xmlns=\"https://sns.amazonaws.com/doc/2010-03-31/\">"
        )
    );
    assert!(xml.contains(
        "<CreateTopicResult><TopicArn>arn:aws:sns:us-east-1:000000000000:orders</TopicArn></\
         CreateTopicResult>"
    ));
    assert!(xml.contains(
        "<ResponseMetadata><RequestId>00000000-0000-0000-0000-000000000000</RequestId></\
         ResponseMetadata>"
    ));
}

#[test]
fn render_query_list_subscriptions_member_shape() {
    let topic_arn = TopicArn::new("arn:aws:sns:us-east-1:000000000000:orders").unwrap();
    let subscription_arn =
        pubsub_provider::SubscriptionArn::new("arn:aws:sns:us-east-1:000000000000:orders:sub")
            .unwrap();
    let xml = render_query_success(
        &PubsubSuccess::ListSubscriptions {
            by_topic: true,
            subscriptions: vec![SubscriptionView {
                topic_arn,
                subscription_arn,
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.com/hook".to_string(),
                owner: "000000000000".to_string(),
                pending: false,
            }],
            next_token: Some("dG9rZW4".to_owned()),
        },
        "request-id",
    );

    assert!(xml.contains("<ListSubscriptionsByTopicResult><Subscriptions><member>"));
    assert!(xml.contains(
        "</Subscriptions><NextToken>dG9rZW4</NextToken></ListSubscriptionsByTopicResult>"
    ));
    assert!(xml.contains("<Protocol>https</Protocol>"));
    assert!(xml.contains("<Endpoint>https://example.com/hook</Endpoint>"));
}

#[test]
fn render_query_publish_response_shape() {
    let message_id = PubsubMessageId::new();
    let xml = render_query_success(&PubsubSuccess::Publish { message_id }, "request-id");

    assert!(xml.contains("<PublishResponse xmlns=\"https://sns.amazonaws.com/doc/2010-03-31/\">"));
    assert!(xml.contains("<PublishResult><MessageId>"));
}

#[test]
fn render_query_confirm_subscription_response_shape() {
    let subscription_arn =
        pubsub_provider::SubscriptionArn::new("arn:aws:sns:us-east-1:000000000000:orders:sub")
            .unwrap();
    let xml = render_query_success(
        &PubsubSuccess::ConfirmSubscription { subscription_arn },
        "request-id",
    );

    assert!(xml.contains("<ConfirmSubscriptionResponse"));
    assert!(xml.contains(
        "<ConfirmSubscriptionResult><SubscriptionArn>arn:aws:sns:us-east-1:000000000000:orders:\
         sub</SubscriptionArn></ConfirmSubscriptionResult>"
    ));
}

#[test]
fn render_query_get_subscription_attributes_response_shape() {
    let xml = render_query_success(
        &PubsubSuccess::GetSubscriptionAttributes {
            attributes: std::collections::HashMap::from([(
                "RawMessageDelivery".to_string(),
                "true".to_string(),
            )]),
        },
        "request-id",
    );

    assert!(xml.contains("<GetSubscriptionAttributesResponse"));
    assert!(xml.contains("<entry><key>RawMessageDelivery</key><value>true</value></entry>"));
}

#[test]
fn render_query_errors_match_normalized_aws_fixtures() {
    let fixtures = query_error_fixtures();
    assert_query_error(
        &fixtures,
        "invalid_topic_name",
        PubsubError::validation(PubsubValidationKind::InvalidTopicName),
    );
    assert_query_error(
        &fixtures,
        "invalid_topic_arn",
        PubsubError::validation(PubsubValidationKind::InvalidTopicArn),
    );
    assert_query_error(
        &fixtures,
        "missing_topic",
        PubsubError::topic_not_found("arn:aws:sns:us-east-1:000000000000:missing"),
    );
    assert_query_error(
        &fixtures,
        "unsupported_protocol",
        PubsubError::validation_with_detail(PubsubValidationKind::UnsupportedProtocol, "ftp"),
    );
    assert_query_error(
        &fixtures,
        "invalid_attribute_name",
        PubsubError::validation_with_detail(PubsubValidationKind::UnsupportedAttribute, "Invalid"),
    );
    assert_query_error(
        &fixtures,
        "empty_message",
        PubsubError::validation(PubsubValidationKind::EmptyMessage),
    );
    assert_query_error(
        &fixtures,
        "invalid_token",
        PubsubError::validation(PubsubValidationKind::InvalidToken),
    );
}

#[test]
fn render_query_error_includes_complete_aws_error_response_shape() {
    let error = PubsubError::validation(PubsubValidationKind::InvalidTopicName);
    let xml = render_query_api_error(&HttpApiError::from(&error), "request-id");

    assert!(xml.starts_with("<ErrorResponse xmlns=\"https://sns.amazonaws.com/doc/2010-03-31/\">"));
    assert!(xml.contains("<Error><Type>Sender</Type><Code>InvalidParameter</Code>"));
    assert!(xml.contains("<Message>Invalid parameter: Topic Name</Message>"));
    assert!(xml.contains("</Error><RequestId>request-id</RequestId></ErrorResponse>"));
}

#[test]
fn query_error_escapes_text_and_preserves_literal_carriage_returns() {
    let error = HttpApiError::aws_query_error("InvalidParameter", "<&>\"'\r", 400);

    assert_eq!(
        render_query_api_error(&error, "request&"),
        concat!(
            "<ErrorResponse xmlns=\"https://sns.amazonaws.com/doc/2010-03-31/\">",
            "<Error><Type>Sender</Type><Code>InvalidParameter</Code>",
            "<Message>&lt;&amp;&gt;&quot;&apos;\r</Message></Error>",
            "<RequestId>request&amp;</RequestId></ErrorResponse>",
        ),
    );
}

fn assert_decode_error(body: &[u8], expected_code: &str, expected_message: &str) {
    let error = decode_query_request(body).expect_err("request should fail validation");

    assert_eq!(error.aws_query_error_type(), expected_code);
    assert_eq!(error.aws_query_message(), expected_message);
    assert_eq!(error.aws_query_status_code(), 400);
}

fn assert_query_error(fixtures: &QueryErrorFixtures, name: &str, error: PubsubError) {
    let expected = fixtures.cases.get(name).unwrap_or_else(|| {
        panic!("missing query error fixture case {name}");
    });
    let xml = render_query_api_error(&HttpApiError::from(&error), "request-id");
    assert_eq!(extract_xml_value(&xml, "Code"), expected.code);
    assert_eq!(extract_xml_value(&xml, "Message"), expected.message);
}

fn query_error_fixtures() -> QueryErrorFixtures {
    serde_json::from_str(include_str!("../tests/fixtures/aws/query-errors.json"))
        .expect("query error fixture JSON should be valid")
}

fn extract_xml_value(xml: &str, tag: &str) -> String {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let (_, rest) = xml
        .split_once(&open)
        .unwrap_or_else(|| panic!("missing opening tag {open} in {xml}"));
    let (value, _) = rest
        .split_once(&close)
        .unwrap_or_else(|| panic!("missing closing tag {close} in {xml}"));
    value.to_string()
}

#[derive(Debug, Deserialize)]
struct QueryErrorFixtures {
    cases: std::collections::HashMap<String, QueryErrorCase>,
}

#[derive(Debug, Deserialize)]
struct QueryErrorCase {
    code: String,
    message: String,
}

#[test]
fn decode_query_publish_preserves_number_and_binary_attribute_types() {
    let action = decode_query_request(
        b"Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Message=hello&MessageAttributes.entry.1.Name=count&MessageAttributes.entry.1.Value.DataType=Number&MessageAttributes.entry.1.Value.StringValue=42&MessageAttributes.entry.2.Name=blob&MessageAttributes.entry.2.Value.DataType=Binary&MessageAttributes.entry.2.Value.BinaryValue=YQ%3D%3D",
    )
    .unwrap();

    match action {
        PubsubAction::Publish(request) => {
            assert_eq!(
                request.message_attributes.get("count"),
                Some(
                    &pubsub_provider::MessageAttribute::try_from_wire("Number", "42".to_string())
                        .unwrap()
                )
            );
            assert_eq!(
                request.message_attributes.get("blob"),
                Some(&pubsub_provider::MessageAttribute::Binary(vec![b'a']))
            );
            assert_eq!(
                request.message_attributes.get("blob"),
                Some(&pubsub_provider::MessageAttribute::Binary(vec![b'a']))
            );
        }
        other => panic!("unexpected action: {other:?}"),
    }
}

#[test]
fn decode_query_publish_rejects_invalid_number_and_binary_attributes() {
    for body in [
        b"Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Message=hello&MessageAttributes.entry.1.Name=count&MessageAttributes.entry.1.Value.DataType=Number&MessageAttributes.entry.1.Value.StringValue=not-a-number".as_slice(),
        b"Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Message=hello&MessageAttributes.entry.1.Name=blob&MessageAttributes.entry.1.Value.DataType=Binary&MessageAttributes.entry.1.Value.BinaryValue=%21%21%21%21".as_slice(),
    ] {
        assert!(decode_query_request(body).is_err());
    }
}

#[test]
fn given_json_message_structure_when_decoded_then_publication_is_protocol_specific() {
    assert!(matches!(decode_query_request(b"Action=Publish&TopicArn=arn:aws:sns:us-east-1:000000000000:orders&Message=%7B%22default%22%3A%22hello%22%7D&MessageStructure=json").unwrap(), PubsubAction::PublishJson(_)));
}

fn batch_body(entries: &[(&str, &str)], extra: &str) -> Vec<u8> {
    let mut body = String::from(
        "Action=PublishBatch&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders",
    );
    for (index, (id, message)) in entries.iter().enumerate() {
        let n = index + 1;
        body.push_str(&format!(
            "&PublishBatchRequestEntries.member.{n}.Id={id}&PublishBatchRequestEntries.member.{n}.\
             Message={message}"
        ));
    }
    body.push_str(extra);
    body.into_bytes()
}

fn batch_error(body: &[u8]) -> HttpApiError {
    HttpApiError::from(&decode_query_request(body).unwrap_err())
}

/// W3 test 26 (request part): the request errors of `PublishBatch` with
/// the codes and texts of probe A7.
#[test]
fn given_invalid_publish_batch_requests_when_decoded_then_aws_request_errors_return() {
    let error = batch_error(&batch_body(&[], ""));
    assert_eq!(error.error_type, "ValidationError");
    assert!(
        error
            .message
            .contains("Value null at 'publishBatchRequestEntries'")
    );

    let eleven: Vec<(String, &str)> = (0..11).map(|index| (format!("e{index}"), "m")).collect();
    let eleven: Vec<(&str, &str)> = eleven
        .iter()
        .map(|(id, message)| (id.as_str(), *message))
        .collect();
    let error = batch_error(&batch_body(&eleven, ""));
    assert_eq!(error.error_type, "TooManyEntriesInBatchRequest");
    assert_eq!(
        error.message,
        "The batch request contains more entries than permissible."
    );

    let error = batch_error(&batch_body(&[("same", "a"), ("same", "b")], ""));
    assert_eq!(error.error_type, "BatchEntryIdsNotDistinct");

    let long = "x".repeat(81);
    let error = batch_error(&batch_body(&[(&long, "a")], ""));
    assert_eq!(error.error_type, "InvalidBatchEntryId");
    assert!(error.message.ends_with(&format!("is too long: {long}")));
    let error = batch_error(&batch_body(&[("a.b", "a")], ""));
    assert_eq!(error.error_type, "InvalidBatchEntryId");
    assert!(error.message.contains("impermissible character: a.b"));

    let error = batch_error(&batch_body(
        &[("ok", "a")],
        "&PublishBatchRequestEntries.member.2.Id=missing",
    ));
    assert_eq!(error.error_type, "ValidationError");
    assert!(
        error
            .message
            .contains("'publishBatchRequestEntries.2.member.message'")
    );

    let error = batch_error(&batch_body(
        &[("ok", "a")],
        "&PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Name=k&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.DataType=Bogus&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.StringValue=v",
    ));
    assert_eq!(error.error_type, "ParameterValueInvalid");
    assert!(
        error
            .message
            .starts_with("The message attribute 'k' has an invalid")
    );

    let half = "a".repeat(524_288);
    assert!(decode_query_request(&batch_body(&[("a", &half), ("b", &half)], "")).is_ok());
    let over = "a".repeat(524_289);
    let error = batch_error(&batch_body(&[("a", &half), ("b", &over)], ""));
    assert_eq!(error.error_type, "BatchRequestTooLong");
    assert_eq!(
        error.message,
        "The length of all the messages put together is more than the limit."
    );
}

#[test]
fn given_message_group_id_on_standard_topic_when_decoded_then_entry_is_accepted() {
    let action = decode_query_request(&batch_body(
        &[("a", "one"), ("b", "two")],
        "&PublishBatchRequestEntries.member.2.MessageGroupId=g&PublishBatchRequestEntries.member.\
         2.Subject=s",
    ))
    .unwrap();
    let PubsubAction::PublishBatch { entries, .. } = action else {
        panic!("PublishBatch");
    };
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].id, "b");
    assert_eq!(entries[1].request.subject.as_deref(), Some("s"));
}

#[test]
fn given_batch_results_when_rendered_then_members_follow_the_aws_order() {
    let message_id = PubsubMessageId::new();
    let xml = render_query_success(
        &PubsubSuccess::PublishBatch {
            successful: vec![("ok".to_owned(), message_id.clone())],
            failed: vec![crate::protocol::PublishBatchFailure {
                id: "bad".to_owned(),
                code: "InvalidParameter",
                message: "Invalid parameter: Empty message".to_owned(),
                sender_fault: true,
            }],
        },
        "request-id",
    );
    assert!(xml.contains(&format!(
        "<PublishBatchResult><Successful><member><MessageId>{}</MessageId><Id>ok</Id></member></\
         Successful>",
        message_id.as_str()
    )));
    assert!(xml.contains(
        "<Failed><member><Code>InvalidParameter</Code><SenderFault>true</SenderFault><Id>bad</\
         Id><Message>Invalid parameter: Empty message</Message></member></Failed>"
    ));
    let empty = render_query_success(
        &PubsubSuccess::PublishBatch {
            successful: Vec::new(),
            failed: Vec::new(),
        },
        "request-id",
    );
    assert!(empty.contains("<Successful/><Failed/>"));
}

/// Review D10: a binary attribute counts its decoded bytes, not its base64
/// text; a malformed member field name is a `ValidationError`.
#[test]
fn given_binary_attribute_when_batch_is_counted_then_decoded_bytes_count() {
    // 3,000 bytes of 7 decode from 4,000 base64 characters ("BwcH" is 7 7 7).
    let binary = "BwcH".repeat(1_000);
    let encoded: String = url::form_urlencoded::byte_serialize(binary.as_bytes()).collect();
    let attribute = format!(
        "&PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Name=b&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.DataType=Binary&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.BinaryValue={encoded}"
    );
    // The transport ceiling is 1 MiB; protected topic acceptance applies its
    // configured limit.
    let body = "a".repeat(1_048_576 - 3_000 - 7);
    assert!(decode_query_request(&batch_body(&[("a", &body)], &attribute)).is_ok());
    let over = "a".repeat(1_048_576 - 3_000 - 6);
    let error = batch_error(&batch_body(&[("a", &over)], &attribute));
    assert_eq!(error.error_type, "BatchRequestTooLong");

    let error = batch_error(&batch_body(
        &[("a", "m")],
        "&PublishBatchRequestEntries.member.x=1",
    ));
    assert_eq!(error.error_type, "ValidationError");
}

#[test]
fn given_custom_attribute_types_when_decoded_then_declared_names_and_number_text_survive() {
    let action = decode_query_request(b"Action=Publish&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%3Aorders&Message=hello&MessageAttributes.entry.1.Name=price&MessageAttributes.entry.1.Value.DataType=Number.price&MessageAttributes.entry.1.Value.StringValue=5.00&MessageAttributes.entry.2.Name=code&MessageAttributes.entry.2.Value.DataType=String.myLabel&MessageAttributes.entry.2.Value.StringValue=x").unwrap();
    let PubsubAction::Publish(request) = action else {
        panic!("expected publication")
    };
    assert_eq!(
        request.message_attributes["price"].data_type(),
        "Number.price"
    );
    assert_eq!(request.message_attributes["price"].wire_value(), "5.00");
    assert_eq!(
        request.message_attributes["price"].canonical_number(),
        Some("5")
    );
    assert_eq!(
        request.message_attributes["code"].data_type(),
        "String.myLabel"
    );
}

#[test]
fn given_custom_attribute_types_when_batch_is_decoded_then_full_types_and_number_text_survive() {
    let action = decode_query_request(&batch_body(
        &[("a", "body")],
        "&PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Name=price&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.DataType=Number.\
         price&PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.StringValue=5.\
         00&PublishBatchRequestEntries.member.1.MessageAttributes.entry.2.Name=code&\
         PublishBatchRequestEntries.member.1.MessageAttributes.entry.2.Value.DataType=String.\
         myLabel&PublishBatchRequestEntries.member.1.MessageAttributes.entry.2.Value.StringValue=x",
    ))
    .unwrap();
    let PubsubAction::PublishBatch { entries, .. } = action else {
        panic!("expected publication batch")
    };
    let attributes = &entries[0].request.message_attributes;
    assert_eq!(attributes["price"].data_type(), "Number.price");
    assert_eq!(attributes["price"].wire_value(), "5.00");
    assert_eq!(attributes["code"].data_type(), "String.myLabel");
}
