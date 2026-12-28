//! What a handler and the engine exchange when a frame is not the only form.
//! A handler in this process sends the typed message with its journal frame.
use bytes::Bytes;

use super::{
    AttachCommand, CallCommand, Failure, Frame, Message, MessageKind, NotificationId,
    PromiseCommand, PromiseOperation, ProtocolFault, ProtocolVersion, WireMessage,
    commands::Decoded, messages as p,
};
use crate::execution_id::{CallbackId, ExecutionId};

/// One journaled step of a handler.
pub enum HandlerCommand {
    Output(Result<Bytes, Failure>),
    ReadState { key: Bytes, value: Option<Bytes> },
    ReadStateKeys(Vec<Bytes>),
    LoadState { key: Bytes, completion_id: u32 },
    LoadStateKeys { completion_id: u32 },
    SetState { key: Bytes, value: Bytes },
    ClearState(Bytes),
    ClearAllState,
    Promise(PromiseCommand),
    Sleep { due_ms: u64, completion_id: u32 },
    Call(CallCommand),
    Run { completion_id: u32, name: String },
    Attach(AttachCommand),
    CompleteCallback(CallbackId, Result<Bytes, Failure>),
    SendSignal(ExecutionId, String, Result<Bytes, Failure>),
    Cancel(ExecutionId),
}

/// Drives one attempt. The journal never contains it.
pub enum HandlerControl {
    RunResult(u32, Result<Bytes, Failure>),
    AwaitingOn(Vec<NotificationId>),
    Suspend(Vec<NotificationId>),
    End,
    Fail {
        failure: Failure,
        retry_delay_ms: Option<u64>,
        pause: bool,
    },
}

/// The result that a notification carries.
#[derive(Clone)]
pub enum NotificationValue {
    Void,
    Value(Bytes),
    Failure(Failure),
    Execution(ExecutionId),
    StateKeys(Vec<Bytes>),
}

/// A recorded state read. It keeps the form of its first attempt, because a
/// later attempt can receive more or less of the state eagerly.
pub enum RecordedRead {
    Value { key: Bytes, value: Option<Bytes> },
    Load { key: Bytes, completion_id: u32 },
    Keys(Vec<Bytes>),
    LoadKeys { completion_id: u32 },
}

/// Everything a handler needs for one attempt.
pub struct AttemptInput {
    pub id: ExecutionId,
    pub key: String,
    pub version: ProtocolVersion,
    pub random_seed: u64,
    pub retries: u32,
    pub state: Vec<(Bytes, Bytes)>,
    pub partial_state: bool,
    /// The journal, input first.
    pub entries: Vec<Frame>,
}

/// A message from a handler in this process.
pub struct HandlerMessage {
    pub(crate) message: Message,
    pub(crate) frame: Option<Frame>,
    pub(crate) acknowledge: bool,
}

impl HandlerMessage {
    pub fn message(&self) -> &Message {
        &self.message
    }

    pub(crate) fn from_frame(
        frame: Frame,
        version: ProtocolVersion,
    ) -> Result<Self, ProtocolFault> {
        Ok(Self {
            message: super::decode_message(&frame, version)?,
            acknowledge: frame.requests_ack(),
            frame: Some(frame),
        })
    }

    /// A ready call, with the frame that its journal entry stores.
    pub fn into_call(self: Box<Self>) -> Result<(Frame, CallCommand), Box<Self>> {
        match *self {
            Self {
                message: Message::Call(command),
                frame: Some(frame),
                ..
            } => Ok((frame, command)),
            other => Err(Box::new(other)),
        }
    }
}

impl TryFrom<WireMessage> for HandlerMessage {
    type Error = ProtocolFault;

    fn try_from(message: WireMessage) -> Result<Self, ProtocolFault> {
        let kind = message.kind();
        Ok(Self {
            frame: kind
                .is_command()
                .then(|| message.encode_frame())
                .transpose()?,
            acknowledge: kind == MessageKind::ProposeRunCompletion,
            message: message.try_into()?,
        })
    }
}

fn value(content: Bytes) -> p::Value {
    p::Value { content }
}

fn headers(headers: Vec<(String, Bytes)>) -> Result<Vec<p::Header>, ProtocolFault> {
    headers
        .into_iter()
        .map(|(key, value)| {
            String::from_utf8(value.to_vec())
                .map(|value| p::Header { key, value })
                .map_err(|_| ProtocolFault::InvalidMessage)
        })
        .collect()
}

fn call(command: CallCommand) -> Result<Decoded, ProtocolFault> {
    let key = command.key.unwrap_or_default();
    let headers = headers(command.headers)?;
    Ok(match command.result_completion {
        Some(result_completion_id) => Decoded::Call(p::CallCommandMessage {
            service_name: command.service,
            handler_name: command.handler,
            parameter: command.body,
            headers,
            key,
            idempotency_key: command.idempotency_key,
            scope: command.scope,
            limit_key: command.limit_key,
            invocation_id_notification_idx: command.invocation_id_completion,
            result_completion_id,
            affinity: command.affinity,
            ..Default::default()
        }),
        None => Decoded::OneWayCall(p::OneWayCallCommandMessage {
            service_name: command.service,
            handler_name: command.handler,
            parameter: command.body,
            invoke_time: command.invoke_time.unwrap_or_default(),
            headers,
            key,
            idempotency_key: command.idempotency_key,
            scope: command.scope,
            limit_key: command.limit_key,
            invocation_id_notification_idx: command.invocation_id_completion,
            affinity: command.affinity,
            ..Default::default()
        }),
    })
}

fn promise(command: PromiseCommand) -> Decoded {
    let PromiseCommand {
        key,
        completion_id: result_completion_id,
        operation,
    } = command;
    match operation {
        PromiseOperation::Get => Decoded::GetPromise(p::GetPromiseCommandMessage {
            key,
            result_completion_id,
            ..Default::default()
        }),
        PromiseOperation::Peek => Decoded::PeekPromise(p::PeekPromiseCommandMessage {
            key,
            result_completion_id,
            ..Default::default()
        }),
        PromiseOperation::Complete(result) => {
            use p::complete_promise_command_message::Completion;
            Decoded::CompletePromise(p::CompletePromiseCommandMessage {
                key,
                completion: Some(match result {
                    Ok(content) => Completion::CompletionValue(value(content)),
                    Err(failure) => Completion::CompletionFailure(failure.into()),
                }),
                result_completion_id,
                ..Default::default()
            })
        }
    }
}

fn attach(command: AttachCommand) -> Decoded {
    let id = command.target.to_text();
    if command.wait {
        Decoded::AttachExecution(p::AttachInvocationCommandMessage {
            target: Some(p::attach_invocation_command_message::Target::InvocationId(
                id,
            )),
            result_completion_id: command.completion_id,
            ..Default::default()
        })
    } else {
        Decoded::GetExecutionOutput(p::GetInvocationOutputCommandMessage {
            target: Some(p::get_invocation_output_command_message::Target::InvocationId(id)),
            result_completion_id: command.completion_id,
            ..Default::default()
        })
    }
}

impl TryFrom<HandlerCommand> for WireMessage {
    type Error = ProtocolFault;

    fn try_from(command: HandlerCommand) -> Result<Self, ProtocolFault> {
        use p::send_signal_command_message::{Result as Signalled, SignalId};
        Ok(Self(match command {
            HandlerCommand::Output(result) => {
                use p::output_command_message::Result as R;
                Decoded::Output(p::OutputCommandMessage {
                    result: Some(match result {
                        Ok(content) => R::Value(value(content)),
                        Err(failure) => R::Failure(failure.into()),
                    }),
                    ..Default::default()
                })
            }
            HandlerCommand::ReadState { key, value: read } => {
                use p::get_eager_state_command_message::Result as R;
                Decoded::GetEagerState(p::GetEagerStateCommandMessage {
                    key,
                    result: Some(match read {
                        Some(content) => R::Value(value(content)),
                        None => R::Void(p::Void {}),
                    }),
                    ..Default::default()
                })
            }
            HandlerCommand::ReadStateKeys(keys) => {
                Decoded::GetEagerStateKeys(p::GetEagerStateKeysCommandMessage {
                    value: Some(p::StateKeys { keys }),
                    ..Default::default()
                })
            }
            HandlerCommand::LoadState { key, completion_id } => {
                Decoded::GetLazyState(p::GetLazyStateCommandMessage {
                    key,
                    result_completion_id: completion_id,
                    ..Default::default()
                })
            }
            HandlerCommand::LoadStateKeys { completion_id } => {
                Decoded::GetLazyStateKeys(p::GetLazyStateKeysCommandMessage {
                    result_completion_id: completion_id,
                    ..Default::default()
                })
            }
            HandlerCommand::SetState {
                key,
                value: content,
            } => Decoded::SetState(p::SetStateCommandMessage {
                key,
                value: Some(value(content)),
                ..Default::default()
            }),
            HandlerCommand::ClearState(key) => Decoded::ClearState(p::ClearStateCommandMessage {
                key,
                ..Default::default()
            }),
            HandlerCommand::ClearAllState => Decoded::ClearAllState(Default::default()),
            HandlerCommand::Promise(command) => promise(command),
            HandlerCommand::Sleep {
                due_ms,
                completion_id,
            } => Decoded::Sleep(p::SleepCommandMessage {
                wake_up_time: due_ms,
                result_completion_id: completion_id,
                ..Default::default()
            }),
            HandlerCommand::Call(command) => call(command)?,
            HandlerCommand::Run {
                completion_id,
                name,
            } => Decoded::Run(p::RunCommandMessage {
                result_completion_id: completion_id,
                name,
            }),
            HandlerCommand::Attach(command) => attach(command),
            HandlerCommand::CompleteCallback(id, result) => {
                use p::complete_awakeable_command_message::Result as R;
                Decoded::CompleteCallback(p::CompleteAwakeableCommandMessage {
                    awakeable_id: id.to_string(),
                    result: Some(match result {
                        Ok(content) => R::Value(value(content)),
                        Err(failure) => R::Failure(failure.into()),
                    }),
                    ..Default::default()
                })
            }
            HandlerCommand::SendSignal(target, name, result) => {
                Decoded::SendSignal(p::SendSignalCommandMessage {
                    target_invocation_id: target.to_text(),
                    signal_id: Some(SignalId::Name(name)),
                    result: Some(match result {
                        Ok(content) => Signalled::Value(value(content)),
                        Err(failure) => Signalled::Failure(failure.into()),
                    }),
                    ..Default::default()
                })
            }
            HandlerCommand::Cancel(target) => Decoded::SendSignal(p::SendSignalCommandMessage {
                target_invocation_id: target.to_text(),
                signal_id: Some(SignalId::Idx(p::BuiltInSignal::Cancel as u32)),
                result: Some(Signalled::Void(p::Void {})),
                ..Default::default()
            }),
        }))
    }
}

fn future(ids: Vec<NotificationId>) -> p::Future {
    let mut future = p::Future {
        combinator_type: p::CombinatorType::FirstCompleted as i32,
        ..Default::default()
    };
    for id in ids {
        match id {
            NotificationId::Completion(id) => future.waiting_completions.push(id),
            NotificationId::Signal(id) => future.waiting_signals.push(id),
            NotificationId::Named(name) => future.waiting_named_signals.push(name),
        }
    }
    future
}

impl From<HandlerControl> for WireMessage {
    fn from(control: HandlerControl) -> Self {
        Self(match control {
            HandlerControl::RunResult(result_completion_id, result) => {
                use p::propose_run_completion_message::Result as R;
                Decoded::ProposeRunCompletion(p::ProposeRunCompletionMessage {
                    result_completion_id,
                    result: Some(match result {
                        Ok(content) => R::Value(content),
                        Err(failure) => R::Failure(failure.into()),
                    }),
                })
            }
            HandlerControl::AwaitingOn(ids) => Decoded::AwaitingOn(p::AwaitingOnMessage {
                awaiting_on: Some(future(ids)),
                executing_side_effects: false,
            }),
            HandlerControl::Suspend(ids) => Decoded::Suspension(p::SuspensionMessage {
                awaiting_on: Some(future(ids)),
            }),
            HandlerControl::End => Decoded::End(p::EndMessage {}),
            HandlerControl::Fail {
                failure,
                retry_delay_ms,
                pause,
            } => Decoded::Error(p::ErrorMessage {
                code: failure.code,
                message: failure.message,
                next_retry_delay: retry_delay_ms,
                behavior: if pause {
                    p::ErrorBehavior::Pause
                } else {
                    p::ErrorBehavior::Retry
                } as i32,
                ..Default::default()
            }),
        })
    }
}

/// Removes what a replay may legitimately compute differently.
fn retain_identity(message: &mut Decoded) {
    match message {
        Decoded::Output(m) => m.result = None,
        Decoded::SetState(m) => m.value = None,
        Decoded::CompletePromise(m) => m.completion = None,
        Decoded::Sleep(m) => m.wake_up_time = 0,
        Decoded::Call(m) => {
            m.parameter = Bytes::new();
            m.headers.clear();
        }
        Decoded::OneWayCall(m) => {
            m.parameter = Bytes::new();
            m.headers.clear();
            m.invoke_time = 0;
        }
        Decoded::SendSignal(m) => m.result = None,
        Decoded::CompleteCallback(m) => m.result = None,
        _ => {}
    }
}

impl WireMessage {
    /// Whether this command repeats the recorded one. Payloads and times can
    /// differ. The recorded command wins.
    pub fn repeats(
        &self,
        recorded: &Frame,
        version: ProtocolVersion,
    ) -> Result<bool, ProtocolFault> {
        if self.kind() != recorded.header().kind() {
            return Ok(false);
        }
        let mut recorded = recorded.decode(version)?.0;
        let mut repeated = self.0.clone();
        retain_identity(&mut recorded);
        retain_identity(&mut repeated);
        Ok(recorded == repeated)
    }
}

impl Frame {
    pub fn recorded_read(
        &self,
        version: ProtocolVersion,
    ) -> Result<Option<RecordedRead>, ProtocolFault> {
        use p::get_eager_state_command_message::Result as R;
        Ok(Some(match self.decode(version)?.0 {
            Decoded::GetEagerState(m) => RecordedRead::Value {
                key: m.key,
                value: match m.result.ok_or(ProtocolFault::InvalidMessage)? {
                    R::Value(value) => Some(value.content),
                    R::Void(_) => None,
                },
            },
            Decoded::GetLazyState(m) => RecordedRead::Load {
                key: m.key,
                completion_id: m.result_completion_id,
            },
            Decoded::GetEagerStateKeys(m) => {
                RecordedRead::Keys(m.value.ok_or(ProtocolFault::InvalidMessage)?.keys)
            }
            Decoded::GetLazyStateKeys(m) => RecordedRead::LoadKeys {
                completion_id: m.result_completion_id,
            },
            _ => return Ok(None),
        }))
    }

    /// The message that starts an attempt on a stream, and the number of
    /// journal entries that follow it.
    pub fn attempt_input(
        &self,
        version: ProtocolVersion,
    ) -> Result<(AttemptInput, usize), ProtocolFault> {
        let Decoded::Start(start) = self.decode(version)?.0 else {
            return Err(ProtocolFault::InvalidMessage);
        };
        let id = <[u8; 24]>::try_from(start.id.as_ref()).map_err(|_| ProtocolFault::InvalidId)?;
        let entries = start.known_entries as usize;
        Ok((
            AttemptInput {
                id: ExecutionId::from_bytes(id),
                key: start.key,
                version,
                random_seed: start.random_seed,
                retries: start.retry_count_since_last_stored_entry,
                state: start
                    .state_map
                    .into_iter()
                    .map(|entry| (entry.key, entry.value))
                    .collect(),
                partial_state: start.partial_state,
                entries: Vec::new(),
            },
            entries,
        ))
    }

    /// A result for the handler, or none for a frame that carries no result.
    pub fn notification(
        &self,
        version: ProtocolVersion,
    ) -> Result<Option<(NotificationId, NotificationValue)>, ProtocolFault> {
        use NotificationValue as N;
        macro_rules! result {
            ($module:ident, $message:ident { $($variant:ident($bound:pat) => $value:expr),+ $(,)? }) => {
                match $message.result.ok_or(ProtocolFault::InvalidMessage)? {
                    $(p::$module::Result::$variant($bound) => $value,)+
                }
            };
        }
        if self.header().kind() == MessageKind::ProposeRunCompletionAck {
            let Decoded::ProposeRunCompletionAck(m) = self.decode(version)?.0 else {
                return Err(ProtocolFault::InvalidMessage);
            };
            return Ok(Some((NotificationId::Completion(m.completion_id), N::Void)));
        }
        let Some(id) = self.notification_id(version)? else {
            return Ok(None);
        };
        let value = match self.decode(version)?.0 {
            Decoded::StateValue(m) => {
                result!(get_lazy_state_completion_notification_message, m {
                    Void(_) => N::Void, Value(v) => N::Value(v.content),
                })
            }
            Decoded::StateKeys(m) => {
                N::StateKeys(m.state_keys.ok_or(ProtocolFault::InvalidMessage)?.keys)
            }
            Decoded::PromiseValue(m) => {
                result!(get_promise_completion_notification_message, m {
                    Value(v) => N::Value(v.content), Failure(f) => N::Failure(f.into()),
                })
            }
            Decoded::PromisePeek(m) => {
                result!(peek_promise_completion_notification_message, m {
                    Void(_) => N::Void, Value(v) => N::Value(v.content),
                    Failure(f) => N::Failure(f.into()),
                })
            }
            Decoded::PromiseCompleted(m) => {
                result!(complete_promise_completion_notification_message, m {
                    Void(_) => N::Void, Failure(f) => N::Failure(f.into()),
                })
            }
            Decoded::TimerFired(_) => N::Void,
            Decoded::CallResult(m) => result!(call_completion_notification_message, m {
                Value(v) => N::Value(v.content), Failure(f) => N::Failure(f.into()),
            }),
            Decoded::ChildId(m) => N::Execution(ExecutionId::parse_text(&m.invocation_id)?),
            Decoded::RunResult(m) => result!(run_completion_notification_message, m {
                Value(v) => N::Value(v.content), Failure(f) => N::Failure(f.into()),
            }),
            Decoded::Attached(m) => {
                result!(attach_invocation_completion_notification_message, m {
                    Value(v) => N::Value(v.content), Failure(f) => N::Failure(f.into()),
                })
            }
            Decoded::ExecutionOutput(m) => {
                result!(get_invocation_output_completion_notification_message, m {
                    Void(_) => N::Void, Value(v) => N::Value(v.content),
                    Failure(f) => N::Failure(f.into()),
                })
            }
            Decoded::Signal(m) => result!(signal_notification_message, m {
                Void(_) => N::Void, Value(v) => N::Value(v.content),
                Failure(f) => N::Failure(f.into()),
            }),
            _ => return Ok(None),
        };
        Ok(Some((id, value)))
    }
}
