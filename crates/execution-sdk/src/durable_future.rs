use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use execution_provider::{
    execution_id::ExecutionId,
    wire::{NotificationId, NotificationValue},
};

use crate::{HandlerError, Payload, handler_context::Attempt};

type Decode<T> = fn(NotificationValue) -> Result<T, HandlerError>;

/// The result of a command that is already journaled.
///
/// The command takes effect even if nothing awaits this.
pub struct DurableFuture<T>(State<T>);

enum State<T> {
    Ready(Result<T, HandlerError>),
    Waiting {
        attempt: Arc<Attempt>,
        id: NotificationId,
        ticket: u64,
        decode: Decode<T>,
    },
    Taken,
}

impl<T> DurableFuture<T> {
    pub(crate) fn ready(result: Result<T, HandlerError>) -> Self {
        Self(State::Ready(result))
    }

    pub(crate) fn waiting(attempt: &Arc<Attempt>, id: NotificationId, decode: Decode<T>) -> Self {
        let ticket = attempt.replay().next_ticket();
        Self(State::Waiting {
            attempt: attempt.clone(),
            id,
            ticket,
            decode,
        })
    }
}

impl<T> Unpin for DurableFuture<T> {}

impl<T> Future for DurableFuture<T> {
    type Output = Result<T, HandlerError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = match &self.0 {
            State::Ready(_) => None,
            State::Waiting {
                attempt,
                id,
                ticket,
                decode,
            } => {
                let Poll::Ready(value) = attempt.replay().poll_wait(id, *ticket, cx.waker()) else {
                    return Poll::Pending;
                };
                Some(value.and_then(decode))
            }
            State::Taken => Some(Err(HandlerError::retry(
                "a durable result was awaited twice",
            ))),
        };
        // Take the state without running the drop code for a finished wait.
        match (std::mem::replace(&mut self.0, State::Taken), result) {
            (State::Ready(result), _) => Poll::Ready(result),
            (_, Some(result)) => Poll::Ready(result),
            (_, None) => Poll::Pending,
        }
    }
}

impl<T> Drop for DurableFuture<T> {
    fn drop(&mut self) {
        if let State::Waiting {
            attempt,
            id,
            ticket,
            ..
        } = &self.0
        {
            attempt.replay().stop_waiting(id, *ticket);
        }
    }
}

pub(crate) fn raw(value: NotificationValue) -> Result<NotificationValue, HandlerError> {
    Ok(value)
}

pub(crate) fn payload<T: Payload>(value: NotificationValue) -> Result<T, HandlerError> {
    optional(value)?.map_or_else(|| Ok(T::decode(Bytes::new())?), Ok)
}

pub(crate) fn optional<T: Payload>(value: NotificationValue) -> Result<Option<T>, HandlerError> {
    match value {
        NotificationValue::Void => Ok(None),
        NotificationValue::Value(bytes) => Ok(Some(T::decode(bytes)?)),
        NotificationValue::Failure(failure) => Err(HandlerError::Terminal(failure)),
        NotificationValue::Execution(_) | NotificationValue::StateKeys(_) => Err(unexpected()),
    }
}

pub(crate) fn unit(value: NotificationValue) -> Result<(), HandlerError> {
    optional::<()>(value).map(|_| ())
}

pub(crate) fn execution(value: NotificationValue) -> Result<ExecutionId, HandlerError> {
    match value {
        NotificationValue::Execution(id) => Ok(id),
        _ => Err(unexpected()),
    }
}

pub(crate) fn state_keys(value: NotificationValue) -> Result<Vec<Bytes>, HandlerError> {
    match value {
        NotificationValue::StateKeys(keys) => Ok(keys),
        _ => Err(unexpected()),
    }
}

fn unexpected() -> HandlerError {
    HandlerError::mismatch("a result has the wrong type for its command")
}
