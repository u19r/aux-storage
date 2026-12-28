use bytes::Bytes;

use super::{Frame, MessageKind, ProtocolFault, ProtocolVersion, commands::Decoded, messages as p};

pub struct StartInfo<'a> {
    pub scope: Option<&'a str>,
    pub limit_key: Option<&'a str>,
    pub idempotency_key: Option<&'a str>,
    pub id: &'a [u8],
    pub debug_id: &'a str,
    pub key: &'a str,
    pub known_entries: u32,
    pub random_seed: u64,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Failure {
    pub code: u32,
    pub message: String,
    pub metadata: Vec<(String, String)>,
}

impl Failure {
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            metadata: Vec::new(),
        }
    }
}

pub enum StateCommand {
    Set(Bytes, Bytes),
    Clear(Bytes),
    ClearAll,
    Eager,
    Get {
        key: Bytes,
        completion_id: u32,
        ephemeral: bool,
    },
    Keys {
        completion_id: u32,
    },
}

#[derive(Clone, Eq, Hash, PartialEq)]
pub enum NotificationId {
    Completion(u32),
    Signal(u32),
    Named(String),
}

pub struct CallCommand {
    pub service: String,
    pub handler: String,
    pub key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    pub idempotency_key: Option<String>,
    pub headers: Vec<(String, Bytes)>,
    pub body: Bytes,
    pub invoke_time: Option<u64>,
    pub invocation_id_completion: u32,
    pub result_completion: Option<u32>,
    pub affinity: i32,
}

pub struct PromiseCommand {
    pub key: String,
    pub completion_id: u32,
    pub operation: PromiseOperation,
}
pub enum PromiseOperation {
    Get,
    Peek,
    Complete(Result<Bytes, Failure>),
}
pub struct AttachCommand {
    pub target: crate::execution_id::ExecutionId,
    pub completion_id: u32,
    pub wait: bool,
}

pub enum Message {
    Promise(PromiseCommand),
    Attach(AttachCommand),
    State(StateCommand),
    Output(Result<Bytes, Failure>),
    Run {
        completion_id: u32,
        name: String,
    },
    ProposeRunCompletion {
        completion_id: u32,
        result: Result<Bytes, Failure>,
    },
    RunCompletion {
        completion_id: u32,
        result: Result<Bytes, Failure>,
    },
    Suspension(Vec<NotificationId>),
    Call(CallCommand),
    Notify {
        target: crate::execution_id::ExecutionId,
        notification: Frame,
    },
    Sleep {
        due_ms: u64,
        completion_id: u32,
    },
    End,
    Error {
        failure: Failure,
        next_retry_delay: Option<u64>,
        behavior: i32,
    },
    AwaitingOn {
        idle: bool,
    },
    Unexpected(MessageKind),
}

impl From<p::Failure> for Failure {
    fn from(value: p::Failure) -> Self {
        Self {
            code: value.code,
            message: value.message,
            metadata: value
                .metadata
                .into_iter()
                .map(|entry| (entry.key, entry.value))
                .collect(),
        }
    }
}
impl From<Failure> for p::Failure {
    fn from(value: Failure) -> Self {
        Self {
            code: value.code,
            message: value.message,
            metadata: value
                .metadata
                .into_iter()
                .map(|(key, value)| p::FailureMetadata { key, value })
                .collect(),
        }
    }
}

impl Frame {
    pub fn start(info: StartInfo<'_>) -> Result<Self, ProtocolFault> {
        Self::start_with_state(info, &[], false)
    }
    pub fn start_with_state(
        info: StartInfo<'_>,
        state: &[(Bytes, Bytes)],
        partial: bool,
    ) -> Result<Self, ProtocolFault> {
        Self::start_with_retry_state(info, state, partial, 0, 0)
    }
    pub fn start_with_retry_state(
        info: StartInfo<'_>,
        state: &[(Bytes, Bytes)],
        partial: bool,
        retries: u32,
        elapsed_ms: u64,
    ) -> Result<Self, ProtocolFault> {
        if info.id.len() != 24 {
            return Err(ProtocolFault::InvalidMessage);
        }
        Self::encode_message(
            MessageKind::Start,
            &p::StartMessage {
                id: Bytes::copy_from_slice(info.id),
                debug_id: info.debug_id.into(),
                key: info.key.into(),
                known_entries: info.known_entries,
                random_seed: info.random_seed,
                state_map: state
                    .iter()
                    .map(|(key, value)| p::start_message::StateEntry {
                        key: key.clone(),
                        value: value.clone(),
                    })
                    .collect(),
                partial_state: partial,
                retry_count_since_last_stored_entry: retries,
                duration_since_last_stored_entry: elapsed_ms,
                scope: info.scope.map(str::to_owned),
                limit_key: info.limit_key.map(str::to_owned),
                idempotency_key: info.idempotency_key.map(str::to_owned),
            },
        )
    }
    pub fn state_result(
        completion_id: u32,
        ephemeral: bool,
        value: Option<Bytes>,
    ) -> Result<Self, ProtocolFault> {
        if ephemeral {
            use p::get_state_ephemeral_notification_message::Result as R;
            let result = Some(match value {
                Some(content) => R::Value(p::Value { content }),
                None => R::Void(p::Void {}),
            });
            Self::encode_message(
                MessageKind::EphemeralState,
                &p::GetStateEphemeralNotificationMessage {
                    ephemeral_completion_id: completion_id,
                    result,
                },
            )
        } else {
            use p::get_lazy_state_completion_notification_message::Result as R;
            let result = Some(match value {
                Some(content) => R::Value(p::Value { content }),
                None => R::Void(p::Void {}),
            });
            Self::encode_message(
                MessageKind::StateValue,
                &p::GetLazyStateCompletionNotificationMessage {
                    completion_id,
                    result,
                },
            )
        }
    }
    pub fn state_keys(completion_id: u32, keys: Vec<Bytes>) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::StateKeys,
            &p::GetLazyStateKeysCompletionNotificationMessage {
                completion_id,
                state_keys: Some(p::StateKeys { keys }),
            },
        )
    }
    pub fn input_parts(&self) -> Result<(Vec<(String, Bytes)>, Bytes), ProtocolFault> {
        let message = super::WireMessage::decode(MessageKind::Input, self.payload())?;
        let super::commands::Decoded::Input(input) = message.0 else {
            return Err(ProtocolFault::InvalidMessage);
        };
        Ok((
            input
                .headers
                .into_iter()
                .map(|header| (header.key, Bytes::from(header.value)))
                .collect(),
            input.value.ok_or(ProtocolFault::InvalidMessage)?.content,
        ))
    }
    pub fn input(headers: Vec<(String, Bytes)>, body: Bytes) -> Result<Self, ProtocolFault> {
        let headers = headers
            .into_iter()
            .map(|(key, value)| {
                String::from_utf8(value.to_vec())
                    .map(|value| p::Header { key, value })
                    .map_err(|_| ProtocolFault::InvalidMessage)
            })
            .collect::<Result<_, _>>()?;
        Self::encode_message(
            MessageKind::Input,
            &p::InputCommandMessage {
                headers,
                value: Some(p::Value { content: body }),
                ..Default::default()
            },
        )
    }
    pub fn command_ack(index: u32) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::CommandAck,
            &p::CommandAckMessage {
                command_index: index,
            },
        )
    }
    pub fn run_completion_ack(completion_id: u32) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::ProposeRunCompletionAck,
            &p::ProposeRunCompletionAckMessage { completion_id },
        )
    }
    pub fn run_completion(
        completion_id: u32,
        result: Result<Bytes, Failure>,
    ) -> Result<Self, ProtocolFault> {
        use p::run_completion_notification_message::Result as R;
        let result = Some(match result {
            Ok(content) => R::Value(p::Value { content }),
            Err(failure) => R::Failure(failure.into()),
        });
        Self::encode_message(
            MessageKind::RunResult,
            &p::RunCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
}

pub fn decode_message(frame: &Frame, version: ProtocolVersion) -> Result<Message, ProtocolFault> {
    frame.decode(version)?.try_into()
}

impl TryFrom<super::WireMessage> for Message {
    type Error = ProtocolFault;

    fn try_from(message: super::WireMessage) -> Result<Self, ProtocolFault> {
        let kind = message.kind();
        Ok(match message.0 {
            Decoded::GetPromise(v) => Message::Promise(PromiseCommand {
                key: v.key,
                completion_id: v.result_completion_id,
                operation: PromiseOperation::Get,
            }),
            Decoded::PeekPromise(v) => Message::Promise(PromiseCommand {
                key: v.key,
                completion_id: v.result_completion_id,
                operation: PromiseOperation::Peek,
            }),
            Decoded::CompletePromise(v) => Message::Promise(PromiseCommand {
                key: v.key,
                completion_id: v.result_completion_id,
                operation: PromiseOperation::Complete(
                    match v.completion.ok_or(ProtocolFault::InvalidMessage)? {
                        p::complete_promise_command_message::Completion::CompletionValue(v) => {
                            Ok(v.content)
                        }
                        p::complete_promise_command_message::Completion::CompletionFailure(v) => {
                            Err(v.into())
                        }
                    },
                ),
            }),
            Decoded::AttachExecution(v) => {
                use p::attach_invocation_command_message::Target;
                let target = match v.target.ok_or(ProtocolFault::InvalidMessage)? {
                    Target::InvocationId(id) => crate::execution_id::ExecutionId::parse_text(&id)?,
                    Target::WorkflowTarget(v) => workflow_target(v)?,
                    Target::IdempotentRequestTarget(v) => idempotent_target(v)?,
                };
                Message::Attach(AttachCommand {
                    target,
                    completion_id: v.result_completion_id,
                    wait: true,
                })
            }
            Decoded::GetExecutionOutput(v) => {
                use p::get_invocation_output_command_message::Target;
                let target = match v.target.ok_or(ProtocolFault::InvalidMessage)? {
                    Target::InvocationId(id) => crate::execution_id::ExecutionId::parse_text(&id)?,
                    Target::WorkflowTarget(v) => workflow_target(v)?,
                    Target::IdempotentRequestTarget(v) => idempotent_target(v)?,
                };
                Message::Attach(AttachCommand {
                    target,
                    completion_id: v.result_completion_id,
                    wait: false,
                })
            }
            Decoded::SetState(value) => Message::State(StateCommand::Set(
                value.key,
                value.value.ok_or(ProtocolFault::InvalidMessage)?.content,
            )),
            Decoded::ClearState(value) => Message::State(StateCommand::Clear(value.key)),
            Decoded::ClearAllState(_) => Message::State(StateCommand::ClearAll),
            Decoded::GetEagerState(_) | Decoded::GetEagerStateKeys(_) => {
                Message::State(StateCommand::Eager)
            }
            Decoded::GetLazyState(value) => Message::State(StateCommand::Get {
                key: value.key,
                completion_id: value.result_completion_id,
                ephemeral: false,
            }),
            Decoded::GetStateEphemeral(value) => Message::State(StateCommand::Get {
                key: value.key,
                completion_id: value.ephemeral_completion_id,
                ephemeral: true,
            }),
            Decoded::GetLazyStateKeys(value) => Message::State(StateCommand::Keys {
                completion_id: value.result_completion_id,
            }),
            Decoded::Output(value) => {
                Message::Output(match value.result.ok_or(ProtocolFault::InvalidMessage)? {
                    p::output_command_message::Result::Value(value) => Ok(value.content),
                    p::output_command_message::Result::Failure(value) => Err(value.into()),
                })
            }
            Decoded::Run(value) => Message::Run {
                completion_id: value.result_completion_id,
                name: value.name,
            },
            Decoded::ProposeRunCompletion(value) => Message::ProposeRunCompletion {
                completion_id: value.result_completion_id,
                result: match value.result.ok_or(ProtocolFault::InvalidMessage)? {
                    p::propose_run_completion_message::Result::Value(value) => Ok(value),
                    p::propose_run_completion_message::Result::Failure(value) => Err(value.into()),
                },
            },
            Decoded::RunResult(value) => Message::RunCompletion {
                completion_id: value.completion_id,
                result: match value.result.ok_or(ProtocolFault::InvalidMessage)? {
                    p::run_completion_notification_message::Result::Value(value) => {
                        Ok(value.content)
                    }
                    p::run_completion_notification_message::Result::Failure(value) => {
                        Err(value.into())
                    }
                },
            },
            Decoded::Call(v) => Message::Call(CallCommand {
                service: v.service_name,
                handler: v.handler_name,
                key: nonempty(v.key),
                scope: v.scope,
                limit_key: v.limit_key,
                idempotency_key: v.idempotency_key,
                headers: v
                    .headers
                    .into_iter()
                    .map(|h| (h.key, Bytes::from(h.value)))
                    .collect(),
                body: v.parameter,
                invoke_time: None,
                invocation_id_completion: v.invocation_id_notification_idx,
                result_completion: Some(v.result_completion_id),
                affinity: v.affinity,
            }),
            Decoded::OneWayCall(v) => Message::Call(CallCommand {
                service: v.service_name,
                handler: v.handler_name,
                key: nonempty(v.key),
                scope: v.scope,
                limit_key: v.limit_key,
                idempotency_key: v.idempotency_key,
                headers: v
                    .headers
                    .into_iter()
                    .map(|h| (h.key, Bytes::from(h.value)))
                    .collect(),
                body: v.parameter,
                invoke_time: Some(v.invoke_time),
                invocation_id_completion: v.invocation_id_notification_idx,
                result_completion: None,
                affinity: v.affinity,
            }),
            Decoded::CompleteCallback(v) => {
                use p::complete_awakeable_command_message::Result as R;
                let id = crate::execution_id::CallbackId::parse_text(&v.awakeable_id)?;
                let result = match v.result.ok_or(ProtocolFault::InvalidMessage)? {
                    R::Value(value) => Ok(value.content),
                    R::Failure(failure) => Err(failure.into()),
                };
                Message::Notify {
                    target: id.execution(),
                    notification: Frame::signal(NotificationId::Signal(id.signal().get()), result)?,
                }
            }
            Decoded::SendSignal(v) => {
                use p::{
                    send_signal_command_message::{Result as R, SignalId},
                    signal_notification_message::{Result as N, SignalId as Id},
                };
                let target = crate::execution_id::ExecutionId::parse_text(&v.target_invocation_id)?;
                let signal_id = Some(match v.signal_id.ok_or(ProtocolFault::InvalidMessage)? {
                    SignalId::Idx(index) => {
                        Id::Idx(crate::execution_id::SignalIndex::try_new(index)?.get())
                    }
                    SignalId::Name(name) => Id::Name(name),
                });
                let result = Some(match v.result.ok_or(ProtocolFault::InvalidMessage)? {
                    R::Void(void) => N::Void(void),
                    R::Value(value) => N::Value(value),
                    R::Failure(failure) => N::Failure(failure),
                });
                let notification = Frame::encode_message(
                    MessageKind::Signal,
                    &p::SignalNotificationMessage { signal_id, result },
                )?;
                Message::Notify {
                    target,
                    notification,
                }
            }
            Decoded::Sleep(v) => Message::Sleep {
                due_ms: v.wake_up_time,
                completion_id: v.result_completion_id,
            },
            Decoded::Suspension(v) => {
                let mut ids = Vec::new();
                let mut pending = vec![v.awaiting_on.ok_or(ProtocolFault::InvalidMessage)?];
                while let Some(future) = pending.pop() {
                    ids.extend(
                        future
                            .waiting_completions
                            .into_iter()
                            .map(NotificationId::Completion),
                    );
                    ids.extend(
                        future
                            .waiting_signals
                            .into_iter()
                            .map(NotificationId::Signal),
                    );
                    ids.extend(
                        future
                            .waiting_named_signals
                            .into_iter()
                            .map(NotificationId::Named),
                    );
                    pending.extend(future.nested_futures);
                }
                Message::Suspension(ids)
            }
            Decoded::End(_) => Message::End,
            Decoded::Error(value) => Message::Error {
                failure: Failure::new(value.code, value.message),
                next_retry_delay: value.next_retry_delay,
                behavior: value.behavior,
            },
            Decoded::AwaitingOn(report) => Message::AwaitingOn {
                idle: !report.executing_side_effects && report.awaiting_on.is_some(),
            },
            _ => Message::Unexpected(kind),
        })
    }
}

fn nonempty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

fn workflow_target(
    v: p::WorkflowTarget,
) -> Result<crate::execution_id::ExecutionId, ProtocolFault> {
    use crate::execution_id::{ExecutionId, IdOrigin, PendingId, RoutingKey, Scope};
    let scope = v.scope.and_then(nonempty).map(Scope::try_new).transpose()?;
    let PendingId::Known(id) = ExecutionId::derive(
        IdOrigin::WorkflowRun {
            scope: scope.as_ref(),
            service: &v.workflow_name,
            key: &v.workflow_key,
        },
        RoutingKey(0),
    ) else {
        return Err(ProtocolFault::InvalidMessage);
    };
    Ok(id)
}
fn idempotent_target(
    v: p::IdempotentRequestTarget,
) -> Result<crate::execution_id::ExecutionId, ProtocolFault> {
    use crate::execution_id::{ExecutionId, IdOrigin, PendingId, RoutingKey, Scope};
    let scope = v.scope.and_then(nonempty).map(Scope::try_new).transpose()?;
    let PendingId::Known(id) = ExecutionId::derive(
        IdOrigin::Idempotent {
            scope: scope.as_ref(),
            service: &v.service_name,
            key: v.service_key.as_deref(),
            handler: &v.handler_name,
            idempotency_key: &v.idempotency_key,
        },
        RoutingKey(0),
    ) else {
        return Err(ProtocolFault::InvalidMessage);
    };
    Ok(id)
}
