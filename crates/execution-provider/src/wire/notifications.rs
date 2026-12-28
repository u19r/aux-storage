use bytes::Bytes;

use super::{
    Failure, Frame, MessageKind, NotificationId, ProtocolFault, ProtocolVersion, commands::Decoded,
    messages as p,
};

impl Frame {
    pub fn promise_value(
        completion_id: u32,
        result: Result<Bytes, Failure>,
    ) -> Result<Self, ProtocolFault> {
        use p::get_promise_completion_notification_message::Result as R;
        let result = Some(match result {
            Ok(content) => R::Value(p::Value { content }),
            Err(failure) => R::Failure(failure.into()),
        });
        Self::encode_message(
            MessageKind::PromiseValue,
            &p::GetPromiseCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
    pub fn promise_peek(
        completion_id: u32,
        result: Option<Result<Bytes, Failure>>,
    ) -> Result<Self, ProtocolFault> {
        use p::peek_promise_completion_notification_message::Result as R;
        let result = Some(match result {
            Some(Ok(content)) => R::Value(p::Value { content }),
            Some(Err(failure)) => R::Failure(failure.into()),
            None => R::Void(p::Void {}),
        });
        Self::encode_message(
            MessageKind::PromisePeek,
            &p::PeekPromiseCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
    pub fn attached(
        completion_id: u32,
        result: Result<Bytes, Failure>,
    ) -> Result<Self, ProtocolFault> {
        use p::attach_invocation_completion_notification_message::Result as R;
        let result = Some(match result {
            Ok(content) => R::Value(p::Value { content }),
            Err(failure) => R::Failure(failure.into()),
        });
        Self::encode_message(
            MessageKind::Attached,
            &p::AttachInvocationCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
    pub fn execution_output(
        completion_id: u32,
        result: Option<Result<Bytes, Failure>>,
    ) -> Result<Self, ProtocolFault> {
        use p::get_invocation_output_completion_notification_message::Result as R;
        let result = Some(match result {
            Some(Ok(content)) => R::Value(p::Value { content }),
            Some(Err(failure)) => R::Failure(failure.into()),
            None => R::Void(p::Void {}),
        });
        Self::encode_message(
            MessageKind::ExecutionOutput,
            &p::GetInvocationOutputCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
    pub fn promise_completed(
        completion_id: u32,
        result: Result<(), Failure>,
    ) -> Result<Self, ProtocolFault> {
        use p::complete_promise_completion_notification_message::Result as R;
        let result = Some(match result {
            Ok(()) => R::Void(p::Void {}),
            Err(failure) => R::Failure(failure.into()),
        });
        Self::encode_message(
            MessageKind::PromiseCompleted,
            &p::CompletePromiseCompletionNotificationMessage {
                completion_id,
                result,
            },
        )
    }
    pub fn child_id(completion_id: u32, id: String) -> Result<Self, ProtocolFault> {
        if id.is_empty() {
            return Err(ProtocolFault::InvalidMessage);
        }
        Self::encode_message(
            MessageKind::ChildId,
            &p::CallInvocationIdCompletionNotificationMessage {
                completion_id,
                invocation_id: id,
            },
        )
    }

    pub fn call_result(
        completion_id: u32,
        result: Result<Bytes, Failure>,
    ) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::CallResult,
            &Self::call_message(completion_id, result),
        )
    }

    pub(crate) fn max_result_size(result: &Result<Bytes, Failure>) -> usize {
        use prost::Message;
        super::frame::HEADER_BYTES + Self::call_message(u32::MAX, result.clone()).encoded_len()
    }

    fn call_message(
        completion_id: u32,
        result: Result<Bytes, Failure>,
    ) -> p::CallCompletionNotificationMessage {
        use p::call_completion_notification_message::Result as R;
        let result = Some(match result {
            Ok(content) => R::Value(p::Value { content }),
            Err(failure) => R::Failure(failure.into()),
        });
        p::CallCompletionNotificationMessage {
            completion_id,
            result,
        }
    }

    pub fn timer_fired(completion_id: u32) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::TimerFired,
            &p::SleepCompletionNotificationMessage {
                completion_id,
                void: Some(p::Void {}),
            },
        )
    }

    pub fn signal(
        id: NotificationId,
        result: Result<Bytes, Failure>,
    ) -> Result<Self, ProtocolFault> {
        use p::signal_notification_message::{Result as R, SignalId};
        let signal_id = Some(match id {
            NotificationId::Signal(id) => SignalId::Idx(id),
            NotificationId::Named(name) => SignalId::Name(name),
            NotificationId::Completion(_) => return Err(ProtocolFault::InvalidMessage),
        });
        let result = Some(match result {
            Ok(content) => R::Value(p::Value { content }),
            Err(failure) => R::Failure(failure.into()),
        });
        Self::encode_message(
            MessageKind::Signal,
            &p::SignalNotificationMessage { signal_id, result },
        )
    }

    pub fn notification_id(
        &self,
        version: ProtocolVersion,
    ) -> Result<Option<NotificationId>, ProtocolFault> {
        let id = match self.decode(version)?.0 {
            Decoded::EphemeralState(v) => v.ephemeral_completion_id,
            Decoded::StateValue(v) => v.completion_id,
            Decoded::StateKeys(v) => v.completion_id,
            Decoded::PromiseValue(v) => v.completion_id,
            Decoded::PromisePeek(v) => v.completion_id,
            Decoded::PromiseCompleted(v) => v.completion_id,
            Decoded::TimerFired(v) => v.completion_id,
            Decoded::CallResult(v) => v.completion_id,
            Decoded::ChildId(v) => v.completion_id,
            Decoded::RunResult(v) => v.completion_id,
            Decoded::Attached(v) => v.completion_id,
            Decoded::ExecutionOutput(v) => v.completion_id,
            Decoded::Signal(v) => {
                return Ok(Some(
                    match v.signal_id.ok_or(ProtocolFault::InvalidMessage)? {
                        p::signal_notification_message::SignalId::Idx(id) => {
                            NotificationId::Signal(id)
                        }
                        p::signal_notification_message::SignalId::Name(name) => {
                            NotificationId::Named(name)
                        }
                    },
                ));
            }
            _ => return Ok(None),
        };
        Ok(Some(NotificationId::Completion(id)))
    }
}

impl Frame {
    pub fn terminal_failure(failure: Failure) -> Result<Self, ProtocolFault> {
        Self::encode_message(
            MessageKind::Output,
            &p::OutputCommandMessage {
                result: Some(p::output_command_message::Result::Failure(failure.into())),
                name: String::new(),
            },
        )
    }

    pub(crate) fn cancel() -> Result<Self, ProtocolFault> {
        use p::signal_notification_message::{Result, SignalId};
        Self::encode_message(
            MessageKind::Signal,
            &p::SignalNotificationMessage {
                signal_id: Some(SignalId::Idx(1)),
                result: Some(Result::Void(p::Void {})),
            },
        )
    }

    pub(crate) fn child_invocation(
        &self,
        version: ProtocolVersion,
    ) -> Result<crate::execution_id::ExecutionId, ProtocolFault> {
        let Decoded::ChildId(id) = self.decode(version)?.0 else {
            return Err(ProtocolFault::InvalidMessage);
        };
        crate::execution_id::ExecutionId::parse_text(&id.invocation_id)
    }
}
