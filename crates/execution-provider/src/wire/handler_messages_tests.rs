use bytes::Bytes;

use super::{
    Failure, Frame, HandlerCommand, NotificationId, NotificationValue, ProtocolVersion, StartInfo,
    WireMessage,
};
use crate::execution_id::ExecutionId;

const VERSION: ProtocolVersion = ProtocolVersion::V7;

fn run(completion_id: u32, name: &str) -> WireMessage {
    let name = name.to_owned();
    let command = HandlerCommand::Run {
        completion_id,
        name,
    };
    command.try_into().unwrap()
}

#[test]
fn given_a_recorded_command_when_only_its_payload_changes_then_it_repeats() {
    let set = |key: &'static str, value: &'static str| {
        let command = HandlerCommand::SetState {
            key: Bytes::from_static(key.as_bytes()),
            value: Bytes::from_static(value.as_bytes()),
        };
        WireMessage::try_from(command).unwrap()
    };
    let recorded = set("k", "1").encode_frame().unwrap();
    assert!(set("k", "2").repeats(&recorded, VERSION).unwrap());
    assert!(!set("other", "1").repeats(&recorded, VERSION).unwrap());
    assert!(!run(1, "k").repeats(&recorded, VERSION).unwrap());
}

#[test]
fn given_a_recorded_step_when_its_name_or_completion_changes_then_it_does_not_repeat() {
    let recorded = run(1, "a").encode_frame().unwrap();
    assert!(run(1, "a").repeats(&recorded, VERSION).unwrap());
    assert!(!run(1, "b").repeats(&recorded, VERSION).unwrap());
    assert!(!run(2, "a").repeats(&recorded, VERSION).unwrap());
}

#[test]
fn given_result_frames_when_read_then_each_gives_its_id_and_value() {
    let read = |frame: Frame| frame.notification(VERSION).unwrap().unwrap();

    let (id, value) = read(Frame::timer_fired(3).unwrap());
    assert!(id == NotificationId::Completion(3));
    assert!(matches!(value, NotificationValue::Void));

    let (_, value) = read(Frame::call_result(4, Err(Failure::new(409, "no"))).unwrap());
    assert!(matches!(value, NotificationValue::Failure(failure) if failure.code == 409));

    let child = ExecutionId::from_bytes([5; 24]);
    let (_, value) = read(Frame::child_id(5, child.to_text()).unwrap());
    assert!(matches!(value, NotificationValue::Execution(id) if id == child));

    let command = run(1, "a").encode_frame().unwrap();
    assert!(command.notification(VERSION).unwrap().is_none());
}

#[test]
fn given_a_start_frame_when_read_then_the_attempt_input_matches() {
    let id = ExecutionId::from_bytes([9; 24]);
    let info = StartInfo {
        scope: None,
        limit_key: None,
        idempotency_key: None,
        id: &id.to_bytes(),
        debug_id: "",
        key: "order-1",
        known_entries: 4,
        random_seed: 11,
    };
    let state = vec![(Bytes::from_static(b"k"), Bytes::from_static(b"v"))];
    let start = Frame::start_with_state(info, &state, true).unwrap();
    let (input, entries) = start.attempt_input(VERSION).unwrap();
    assert!(input.id == id);
    assert_eq!(input.key, "order-1");
    assert_eq!(input.random_seed, 11);
    assert_eq!(input.state, state);
    assert!(input.partial_state);
    assert_eq!(entries, 4);
}
