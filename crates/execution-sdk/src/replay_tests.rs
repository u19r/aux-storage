//! Runs `fixtures/replay-cases.json` against the replay decisions.
use std::{
    collections::BTreeMap,
    task::{Poll, Waker},
};

use bytes::Bytes;
use execution_provider::{
    execution_id::ExecutionId,
    wire::{
        AttemptInput, CallCommand, Failure, Frame, HandlerCommand, NotificationId,
        NotificationValue, ProtocolVersion, WireMessage,
    },
};
use serde::Deserialize;

use super::replay::{Delivery, Replay, StateRead};
use crate::HandlerError;

const VERSION: ProtocolVersion = ProtocolVersion::V7;

#[derive(Deserialize)]
struct Fixture {
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    #[serde(default)]
    journal: Vec<Entry>,
    #[serde(default)]
    state: BTreeMap<String, String>,
    #[serde(default)]
    partial_state: bool,
    steps: Vec<CaseStep>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Entry {
    Command(Command),
    Result(u32, String),
    Child(u32),
    Cancel,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Command {
    Run(String),
    Sleep(u64),
    Read(String, String),
    Load(String, u32),
}

/// What the handler or its driver does, or what the test expects.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CaseStep {
    Command(Command),
    Call(u32, u32),
    Read(String, Option<String>),
    Load(String, u32),
    Set(String, String),
    Clear,
    Step(bool),
    FinishStep(u32, String),
    Return(String),
    Wait(u32),
    Receive(Vec<Entry>),
    Deliver(String),
    Observe(u32, String),
    Cancelled(u32),
    Pending(u32),
    IdleOn(Option<Vec<u32>>),
    Sent(Vec<String>),
    Aborted(bool),
}

fn child() -> ExecutionId {
    ExecutionId::from_bytes([7; 24])
}

impl Command {
    fn issue(self, completion_id: u32) -> HandlerCommand {
        match self {
            Self::Run(name) => HandlerCommand::Run {
                completion_id,
                name,
            },
            Self::Sleep(due_ms) => HandlerCommand::Sleep {
                due_ms,
                completion_id,
            },
            Self::Read(key, value) => HandlerCommand::ReadState {
                key: key.into(),
                value: Some(value.into()),
            },
            Self::Load(key, completion_id) => HandlerCommand::LoadState {
                key: key.into(),
                completion_id,
            },
        }
    }
}

fn frames(entries: Vec<Entry>) -> Vec<Frame> {
    let mut next_completion = 0;
    let frame = |entry| match entry {
        Entry::Command(command) => {
            next_completion += 1;
            WireMessage::try_from(command.issue(next_completion))
                .and_then(|message| message.encode_frame())
        }
        Entry::Result(id, value) => Frame::call_result(id, Ok(value.into())),
        Entry::Child(id) => Frame::child_id(id, child().to_text()),
        Entry::Cancel => Frame::signal(NotificationId::Signal(1), Ok(Bytes::new())),
    };
    entries
        .into_iter()
        .map(frame)
        .collect::<Result<_, _>>()
        .unwrap()
}

fn call(id: u32, result: u32) -> CallCommand {
    CallCommand {
        service: "Child".into(),
        handler: "run".into(),
        key: None,
        body: Bytes::new(),
        headers: Vec::new(),
        idempotency_key: None,
        scope: None,
        limit_key: None,
        invoke_time: None,
        invocation_id_completion: id,
        result_completion: Some(result),
        affinity: Default::default(),
    }
}

fn run_case(case: Case) {
    let name = &case.name;
    let waker = Waker::noop();
    let mut input = AttemptInput {
        id: child(),
        key: String::new(),
        version: VERSION,
        random_seed: 0,
        retries: 0,
        state: case
            .state
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect(),
        partial_state: case.partial_state,
        entries: Vec::new(),
    };
    let mut replay = Replay::try_new(&mut input, frames(case.journal)).unwrap();
    // One future waits for each completion, so its id is also its ticket.
    let poll = |replay: &mut Replay, id: u32| {
        replay.poll_wait(&NotificationId::Completion(id), id.into(), waker)
    };
    for (index, step) in case.steps.into_iter().enumerate() {
        let context = format!("{name}, step {index}");
        match step {
            CaseStep::Command(command) => {
                let id = replay.next_completion();
                replay.issue(command.issue(id));
            }
            CaseStep::Call(id, result) => {
                assert_eq!(replay.call(call), (id, result), "{context}");
            }
            CaseStep::Read(key, expected) => {
                let StateRead::Ready(value) = replay.read_state(key.into()) else {
                    panic!("{context}: the read waits");
                };
                assert_eq!(value, expected.map(Bytes::from), "{context}");
            }
            CaseStep::Load(key, expected) => {
                let StateRead::Wait(id) = replay.read_state(key.into()) else {
                    panic!("{context}: the read does not wait");
                };
                assert!(id == NotificationId::Completion(expected), "{context}");
            }
            CaseStep::Set(key, value) => replay.set_state(key.into(), value.into()),
            CaseStep::Clear => replay.clear_all_state(),
            CaseStep::Step(executes) => {
                assert_eq!(replay.begin_step(waker).is_ready(), executes, "{context}");
            }
            CaseStep::FinishStep(id, value) => {
                replay.end_step();
                replay.propose(id, Ok(value.into()));
            }
            CaseStep::Return(value) => replay.finish(Ok(value.into())),
            CaseStep::Wait(id) | CaseStep::Pending(id) => {
                assert!(poll(&mut replay, id).is_pending(), "{context}");
            }
            CaseStep::Receive(entries) => replay.receive(frames(entries)).unwrap(),
            CaseStep::Deliver(expected) => {
                let resumed = replay.deliver() == Delivery::Resume;
                assert_eq!(resumed, expected == "resume", "{context}");
            }
            CaseStep::Observe(id, expected) => match poll(&mut replay, id) {
                Poll::Ready(Ok(NotificationValue::Value(value))) => {
                    assert_eq!(value, Bytes::from(expected), "{context}");
                }
                _ => panic!("{context}: no value"),
            },
            CaseStep::Cancelled(id) => {
                let Poll::Ready(Err(HandlerError::Terminal(Failure { code, .. }))) =
                    poll(&mut replay, id)
                else {
                    panic!("{context}: not cancelled");
                };
                assert_eq!(code, 409, "{context}");
            }
            CaseStep::IdleOn(expected) => {
                let expected =
                    expected.map(|ids| ids.into_iter().map(NotificationId::Completion).collect());
                assert!(replay.idle_on() == expected, "{context}");
            }
            CaseStep::Sent(expected) => {
                let sent = replay.take_outbox();
                let kinds = sent
                    .iter()
                    .map(|message| format!("{:?}", message.kind()))
                    .collect::<Vec<_>>();
                assert_eq!(kinds, expected, "{context}");
            }
            CaseStep::Aborted(expected) => {
                assert_eq!(replay.take_abort().is_some(), expected, "{context}");
            }
        }
    }
}

#[test]
fn given_each_journal_when_a_handler_replays_then_the_decisions_match_the_fixture() {
    let fixture: Fixture =
        serde_json::from_str(include_str!("../fixtures/replay-cases.json")).unwrap();
    assert!(!fixture.cases.is_empty());
    fixture.cases.into_iter().for_each(run_case);
}
