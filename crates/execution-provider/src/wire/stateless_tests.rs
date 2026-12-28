use bytes::Bytes;

use super::{Frame, ProtocolVersion, stateless::*};

#[test]
fn captured_output_retains_shared_payload() {
    let bytes = Bytes::from_static(&[0x04, 0x01, 0, 0, 0, 0, 0, 5, 0x72, 3, 0x0a, 1, 0x78]);
    let frame = Frame::from_bytes(bytes.clone()).unwrap();
    let Message::Output(Ok(output)) = decode_message(&frame, ProtocolVersion::V7).unwrap() else {
        panic!("expected successful output");
    };
    assert_eq!(output, "x");
    assert_eq!(output.as_ptr(), bytes[12..].as_ptr());
    assert_eq!(frame.bytes(), &bytes);
}

#[test]
fn captured_run_proposal_and_completion_ack() {
    let frame = Frame::from_bytes(Bytes::from_static(&[
        0, 5, 0x80, 0, 0, 0, 0, 5, 8, 7, 0x72, 1, 0x78,
    ]))
    .unwrap();
    assert!(frame.requests_ack());
    let Message::ProposeRunCompletion {
        completion_id,
        result,
    } = decode_message(&frame, ProtocolVersion::V7).unwrap()
    else {
        panic!("expected run proposal");
    };
    assert_eq!(completion_id, 7);
    assert_eq!(result.ok().unwrap(), "x");
    let ack = Frame::run_completion_ack(completion_id).unwrap();
    assert_eq!(ack.bytes().as_ref(), &[0, 7, 0, 0, 0, 0, 0, 2, 8, 7]);
    let completion = Frame::run_completion(7, Ok(Bytes::from_static(b"x"))).unwrap();
    assert!(matches!(
        decode_message(&completion, ProtocolVersion::V7).unwrap(),
        Message::RunCompletion {
            completion_id: 7,
            result: Ok(_)
        }
    ));
}

#[test]
fn exact_frame_length_is_required() {
    assert!(Frame::from_bytes(Bytes::from_static(&[0, 3, 0, 0, 0, 0, 0, 1])).is_err());
    assert!(Frame::from_bytes(Bytes::from_static(&[0, 3, 0, 0, 0, 0, 0, 0, 0])).is_err());
}

#[test]
fn promise_commands_decode_to_typed_operations() {
    use super::{MessageKind, messages as p};
    let frame = Frame::encode_message(
        MessageKind::GetPromise,
        &p::GetPromiseCommandMessage {
            key: "ready".into(),
            result_completion_id: 9,
            ..Default::default()
        },
    )
    .unwrap();
    let Message::Promise(command) = decode_message(&frame, ProtocolVersion::V7).unwrap() else {
        panic!("expected promise");
    };
    assert_eq!(command.key, "ready");
    assert_eq!(command.completion_id, 9);
    assert!(matches!(command.operation, PromiseOperation::Get));
}

#[test]
fn promise_and_attach_notifications_preserve_completion_ids() {
    use super::NotificationId;
    let frames = [
        Frame::promise_value(9, Ok(Bytes::from_static(b"value"))).unwrap(),
        Frame::promise_peek(9, None).unwrap(),
        Frame::promise_completed(9, Ok(())).unwrap(),
        Frame::attached(9, Err(Failure::new(404, "missing"))).unwrap(),
        Frame::execution_output(9, None).unwrap(),
    ];
    for frame in frames {
        assert!(matches!(
            frame.notification_id(ProtocolVersion::V7).unwrap(),
            Some(NotificationId::Completion(9))
        ));
    }
}

#[test]
fn attach_requires_target() {
    use super::{MessageKind, messages as p};
    let frame = Frame::encode_message(
        MessageKind::AttachExecution,
        &p::AttachInvocationCommandMessage::default(),
    )
    .unwrap();
    assert!(decode_message(&frame, ProtocolVersion::V7).is_err());
}

#[test]
fn terminal_failure_metadata_survives_run_notifications() {
    let failure = Failure {
        code: 409,
        message: "failed".into(),
        metadata: vec![("reason".into(), "test".into())],
    };
    for version in [
        ProtocolVersion::V7,
        ProtocolVersion::V8,
        ProtocolVersion::V9,
    ] {
        let frame = Frame::run_completion(12, Err(failure.clone())).unwrap();
        let Message::RunCompletion {
            result: Err(decoded),
            ..
        } = decode_message(&frame, version).unwrap()
        else {
            panic!("expected failed run completion");
        };
        assert!(decoded == failure);
    }
}

#[test]
fn sdk_error_preserves_delay_and_behavior() {
    let frame = super::Frame::encode_message(
        super::MessageKind::Error,
        &super::messages::ErrorMessage {
            code: 570,
            message: "journal mismatch".into(),
            next_retry_delay: Some(42),
            behavior: 2,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(
        matches!(super::decode_message(&frame, super::ProtocolVersion::V9).unwrap(),
        super::Message::Error { failure, next_retry_delay: Some(42), behavior: 2 } if failure.code == 570)
    );
}

#[test]
fn start_reports_retry_count_and_elapsed_time() {
    let frame = super::Frame::start_with_retry_state(
        super::StartInfo {
            scope: Some("orders"),
            limit_key: Some("submit"),
            idempotency_key: Some("once"),
            id: &[0; 24],
            debug_id: "test",
            key: "",
            known_entries: 1,
            random_seed: 0,
        },
        &[],
        false,
        3,
        90,
    )
    .unwrap();
    let super::commands::Decoded::Start(message) =
        frame.decode(super::ProtocolVersion::V9).unwrap().0
    else {
        panic!("expected start")
    };
    assert_eq!(message.scope.as_deref(), Some("orders"));
    assert_eq!(message.limit_key.as_deref(), Some("submit"));
    assert_eq!(message.idempotency_key.as_deref(), Some("once"));
    assert_eq!(message.retry_count_since_last_stored_entry, 3);
    assert_eq!(message.duration_since_last_stored_entry, 90);
}

#[test]
fn given_cancelled_parent_when_decoding_sdk_replies_then_each_targets_its_child() {
    #[derive(serde::Deserialize)]
    struct Cancellation {
        child: String,
        response: String,
    }
    let samples: std::collections::BTreeMap<String, Cancellation> =
        serde_json::from_str(include_str!("../../fixtures/cancellation.json")).unwrap();
    assert_eq!(samples.len(), 4);
    for (sdk, sample) in samples {
        let mut reader = super::FrameReader::default();
        reader.push(hex::decode(sample.response).unwrap().into());
        let mut forwarded = 0;
        while let Some(frame) = reader.take_frame().unwrap() {
            if frame.header().kind() == super::MessageKind::SendSignal {
                let Message::Notify {
                    target,
                    notification,
                } = decode_message(&frame, ProtocolVersion::V7).unwrap()
                else {
                    panic!("{sdk} did not send a notification");
                };
                assert_eq!(target.to_string(), sample.child, "{sdk}");
                assert!(matches!(
                    notification.notification_id(ProtocolVersion::V7).unwrap(),
                    Some(NotificationId::Signal(1))
                ));
                forwarded += 1;
            }
        }
        assert!(reader.finish().unwrap().is_none());
        assert_eq!(forwarded, 1, "{sdk}");
    }
}
