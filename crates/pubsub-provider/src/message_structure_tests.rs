use crate::{MessageStructure, SubscriptionProtocol};

/// AWS behavioural:
/// check_message_structure_json_stringifies_scalar_branches_and_ignores_object_branches.
/// py
#[test]
fn given_structured_message_when_selecting_protocol_then_the_saved_override_or_default_is_used() {
    for (json, queue, http, https) in [
        (
            r#"{"default":"fallback","sqs":42,"http":true,"https":"a\nb"}"#,
            "42",
            "true",
            "a\nb",
        ),
        (
            r#"{"default":false,"sqs":"","http":null,"https":{}}"#,
            "",
            "false",
            "false",
        ),
        (
            r#"{"default":null,"unknown":[1],"sqs":[2]}"#,
            "null",
            "null",
            "null",
        ),
    ] {
        let bodies = MessageStructure::Json.decode(json).unwrap().unwrap();
        for (protocol, expected) in [
            (SubscriptionProtocol::Queue, queue),
            (SubscriptionProtocol::Http, http),
            (SubscriptionProtocol::Https, https),
        ] {
            assert_eq!(bodies.select(protocol), expected);
        }
    }
}

#[test]
fn given_invalid_structured_message_when_published_then_it_has_a_specific_validation_error() {
    for json in [
        "{",
        "[]",
        r#"{"default":"a","default":"b"}"#,
        r#"{"default":"x","u":1,"u":2}"#,
    ] {
        let Err(error) = MessageStructure::Json.decode(json) else {
            panic!("invalid JSON publication accepted")
        };
        assert_eq!(
            error.aws_query_message(),
            "Invalid parameter: Message Structure - JSON message body failed to parse"
        );
    }
    for json in ["{}", r#"{"default":[]}"#, r#"{"default":{}}"#] {
        let Err(error) = MessageStructure::Json.decode(json) else {
            panic!("missing default accepted")
        };
        assert_eq!(
            error.aws_query_message(),
            "Invalid parameter: Message Structure - No default entry in JSON message body"
        );
    }
    assert!(
        MessageStructure::parse(Some("string"))
            .unwrap()
            .decode("plain")
            .unwrap()
            .is_none()
    );
}
