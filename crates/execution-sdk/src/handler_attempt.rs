//! Runs one handler attempt between a frame source and a message sink.
use std::{
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use bytes::Bytes;
use execution_provider::wire::{
    Failure, Frame, HandlerControl, NotificationId, ProtocolFault, WireMessage,
};
use futures::FutureExt;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::{
    HandlerError,
    handler_context::Attempt,
    replay::{Delivery, Replay},
};

pub(crate) type HandlerFuture = Pin<Box<dyn Future<Output = Result<Bytes, HandlerError>> + Send>>;

enum Outcome {
    Finished(Result<Bytes, HandlerError>),
    Suspended(Vec<NotificationId>),
    Disconnected,
}

pub(crate) async fn drive(
    attempt: Arc<Attempt>,
    handler: HandlerFuture,
    input: UnboundedReceiver<Vec<Frame>>,
    messages: UnboundedSender<WireMessage>,
) {
    let mut driver = Driver {
        handler: AssertUnwindSafe(handler).catch_unwind(),
        attempt,
        input,
        messages,
        reported_wait: false,
    };
    let outcome = std::future::poll_fn(|cx| driver.poll(cx)).await;
    let mut replay = driver.attempt.replay();
    let last = match outcome {
        Outcome::Disconnected => return,
        Outcome::Suspended(ids) => Some(HandlerControl::Suspend(ids)),
        Outcome::Finished(Ok(output)) => {
            replay.finish(Ok(output));
            None
        }
        Outcome::Finished(Err(HandlerError::Terminal(failure))) => {
            replay.finish(Err(failure));
            None
        }
        Outcome::Finished(Err(error)) => {
            replay.abort(error);
            None
        }
    };
    // A command that failed to replay ends the attempt before its result does.
    let last = replay.take_abort().map(fail).or(last);
    for message in replay
        .take_outbox()
        .into_iter()
        .chain(last.map(WireMessage::from))
    {
        if driver.messages.send(message).is_err() {
            return;
        }
    }
}

fn fail(error: HandlerError) -> HandlerControl {
    let (failure, delay) = match error {
        HandlerError::Terminal(failure) => (failure, None),
        HandlerError::Retry { failure, delay } => (failure, delay),
    };
    HandlerControl::Fail {
        failure,
        retry_delay_ms: delay.map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
        pause: false,
    }
}

struct Driver<H> {
    attempt: Arc<Attempt>,
    handler: H,
    input: UnboundedReceiver<Vec<Frame>>,
    messages: UnboundedSender<WireMessage>,
    /// The engine knows that only a notification can continue the handler.
    reported_wait: bool,
}

impl<H> Driver<H>
where H: Future<Output = std::thread::Result<Result<Bytes, HandlerError>>> + Unpin
{
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome> {
        loop {
            if let Poll::Ready(result) = self.handler.poll_unpin(cx) {
                return Poll::Ready(Outcome::Finished(result.unwrap_or_else(|_| {
                    Err(HandlerError::Retry {
                        failure: Failure::new(500, "handler panicked"),
                        delay: None,
                    })
                })));
            }
            if let Some(outcome) = std::task::ready!(self.poll_blocked(cx)) {
                return Poll::Ready(outcome);
            }
        }
    }

    /// Returns nothing when the handler can run again.
    fn poll_blocked(&mut self, cx: &mut Context<'_>) -> Poll<Option<Outcome>> {
        loop {
            let (delivery, wakes) = {
                let mut replay = self.attempt.replay();
                let delivery = replay.deliver();
                if send(&mut replay, &self.messages, &mut self.reported_wait).is_err() {
                    return Poll::Ready(Some(Outcome::Disconnected));
                }
                if let Some(error) = replay.take_abort() {
                    return Poll::Ready(Some(Outcome::Finished(Err(retryable(error)))));
                }
                (delivery, replay.take_wakes())
            };
            for waker in wakes {
                // This task is already running. Only wake nested executors.
                if !waker.will_wake(cx.waker()) {
                    waker.wake();
                }
            }
            if delivery == Delivery::Resume {
                return Poll::Ready(None);
            }
            match self.input.poll_recv(cx) {
                Poll::Ready(Some(frames)) => {
                    self.reported_wait = false;
                    if let Err(fault) = self.attempt.replay().receive(frames) {
                        return Poll::Ready(Some(faulted(fault)));
                    }
                }
                Poll::Ready(None) => {
                    let idle = self.attempt.replay().idle_on();
                    return match idle {
                        Some(ids) => Poll::Ready(Some(Outcome::Suspended(ids))),
                        None => Poll::Pending,
                    };
                }
                Poll::Pending => {
                    if !self.reported_wait
                        && let Some(ids) = self.attempt.replay().idle_on()
                    {
                        self.reported_wait = true;
                        if self
                            .messages
                            .send(HandlerControl::AwaitingOn(ids).into())
                            .is_err()
                        {
                            return Poll::Ready(Some(Outcome::Disconnected));
                        }
                    }
                    return Poll::Pending;
                }
            }
        }
    }
}

struct Disconnected;

fn send(
    replay: &mut Replay,
    messages: &UnboundedSender<WireMessage>,
    reported_wait: &mut bool,
) -> Result<(), Disconnected> {
    for message in replay.take_outbox() {
        *reported_wait = false;
        messages.send(message).map_err(|_| Disconnected)?;
    }
    Ok(())
}

fn faulted(fault: ProtocolFault) -> Outcome {
    Outcome::Finished(Err(fault.into()))
}

/// An aborted attempt never completes the execution.
fn retryable(error: HandlerError) -> HandlerError {
    match error {
        HandlerError::Terminal(failure) => HandlerError::Retry {
            failure,
            delay: None,
        },
        retry => retry,
    }
}
