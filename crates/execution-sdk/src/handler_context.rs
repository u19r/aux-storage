use std::{
    marker::PhantomData,
    pin::{Pin, pin},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use execution_provider::{
    execution_id::{CallbackId, ExecutionId, SignalIndex},
    wire::{
        AttachCommand, CallCommand, Failure, HandlerCommand, NotificationId, NotificationValue,
        PromiseCommand, PromiseOperation,
    },
};
use storage_types::TimestampMillis;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_128;

use crate::{
    DurableFuture, HandlerError, HandlerTarget, Payload,
    durable_future::{execution, optional, payload, raw, state_keys, unit},
    replay::{Replay, StateRead},
};

pub(crate) struct Attempt {
    pub(crate) id: ExecutionId,
    pub(crate) key: String,
    pub(crate) headers: Vec<(String, Bytes)>,
    pub(crate) random_seed: u64,
    pub(crate) retries: u32,
    pub(crate) replay: Mutex<Replay>,
}

impl Attempt {
    pub(crate) fn replay(&self) -> MutexGuard<'_, Replay> {
        // A handler can panic only outside this lock.
        self.replay.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a handler can do durably.
///
/// Every method journals its command when it is called, in call order. Outside
/// `run`, a handler must await only the futures that this returns, and must
/// make the same calls each time it replays.
#[derive(Clone)]
pub struct HandlerContext(pub(crate) Arc<Attempt>);

impl HandlerContext {
    pub fn execution_id(&self) -> ExecutionId {
        self.0.id
    }

    /// The object or workflow key. It is empty for a stateless service.
    pub fn key(&self) -> &str {
        &self.0.key
    }

    pub fn headers(&self) -> &[(String, Bytes)] {
        &self.0.headers
    }

    /// Failed attempts since the journal last grew.
    pub fn retries(&self) -> u32 {
        self.0.retries
    }

    /// Repeats the same sequence on replay.
    pub fn random_u64(&self) -> u64 {
        self.random() as u64
    }

    /// Repeats the same sequence on replay.
    pub fn random_uuid(&self) -> Uuid {
        uuid::Builder::from_random_bytes(self.random().to_be_bytes()).into_uuid()
    }

    fn random(&self) -> u128 {
        let index = self.0.replay().next_random();
        let mut input = [0; 16];
        input[..8].copy_from_slice(&self.0.random_seed.to_be_bytes());
        input[8..].copy_from_slice(&index.to_be_bytes());
        xxh3_128(&input)
    }

    /// Executes a step and journals its result, so replay does not repeat it.
    ///
    /// The step can execute more than once if the process stops before the
    /// result is durable. Use [`Step::token`] to make its effects idempotent.
    pub fn run<T, F, Fut>(
        &self,
        name: &str,
        step: F,
    ) -> impl Future<Output = Result<T, HandlerError>> + Send + use<T, F, Fut>
    where
        T: Payload,
        F: FnOnce(Step) -> Fut + Send,
        Fut: Future<Output = Result<T, HandlerError>> + Send,
    {
        let attempt = self.0.clone();
        let completion = attempt.replay().begin_run(name.to_owned());
        let mut recorded =
            DurableFuture::waiting(&attempt, NotificationId::Completion(completion), raw);
        async move {
            let started = std::future::poll_fn(|cx| {
                if let Poll::Ready(value) = Pin::new(&mut recorded).poll(cx) {
                    return Poll::Ready(Err(value));
                }
                attempt.replay().begin_step(cx.waker()).map(Ok)
            });
            if let Err(value) = started.await {
                return value.and_then(payload);
            }
            let executing = ExecutingStep(&attempt);
            let result = {
                let mut step = pin!(step(Step {
                    execution: attempt.id,
                    completion,
                }));
                std::future::poll_fn(|cx| {
                    // Cancellation drops the step at its current await.
                    if let Poll::Ready(value) = Pin::new(&mut recorded).poll(cx) {
                        return Poll::Ready(Err(value));
                    }
                    step.as_mut().poll(cx).map(Ok)
                })
                .await
            };
            drop(executing);
            let result = match result {
                Ok(result) => result,
                Err(value) => return value.and_then(payload),
            };
            let encoded = match &result {
                Ok(value) => value.encode().map_err(HandlerError::from),
                Err(error) => Err(error.clone()),
            };
            match encoded {
                Ok(bytes) => attempt.replay().propose(completion, Ok(bytes)),
                Err(HandlerError::Terminal(failure)) => {
                    attempt.replay().propose(completion, Err(failure));
                }
                Err(retry) => {
                    attempt.replay().abort(retry);
                    return std::future::pending().await;
                }
            }
            // The handler continues only when the result is durable.
            recorded.await?;
            result
        }
    }

    pub fn sleep(&self, duration: Duration) -> DurableFuture<()> {
        let millis = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
        self.sleep_until(TimestampMillis::now().saturating_add_millis(millis))
    }

    pub fn sleep_until(&self, due: TimestampMillis) -> DurableFuture<()> {
        self.complete(unit, |completion_id| HandlerCommand::Sleep {
            due_ms: due.timestamp_millis().max(0) as u64,
            completion_id,
        })
    }

    /// Starts a child execution. The handle resolves to its result.
    pub fn call<T: Payload>(&self, target: HandlerTarget, input: &impl Payload) -> CallHandle<T> {
        let body = match input.encode() {
            Ok(body) => body,
            Err(error) => {
                return CallHandle {
                    execution: DurableFuture::ready(Err(HandlerError::retry("the call failed"))),
                    result: DurableFuture::ready(Err(error.into())),
                };
            }
        };
        let (id, result) = self.0.replay().call(|id, result| CallCommand {
            result_completion: Some(result),
            ..call_command(target, body, id)
        });
        CallHandle {
            execution: DurableFuture::waiting(&self.0, NotificationId::Completion(id), execution),
            result: DurableFuture::waiting(&self.0, NotificationId::Completion(result), payload),
        }
    }

    /// Starts an execution that this handler does not wait for.
    pub fn send(
        &self,
        target: HandlerTarget,
        input: &impl Payload,
        delay: Option<Duration>,
    ) -> DurableFuture<ExecutionId> {
        let body = match input.encode() {
            Ok(body) => body,
            Err(error) => return DurableFuture::ready(Err(error.into())),
        };
        let invoke_time = delay.map_or(0, |delay| {
            let millis = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
            let due = TimestampMillis::now().saturating_add_millis(millis);
            due.timestamp_millis().max(0) as u64
        });
        self.complete(execution, |id| {
            HandlerCommand::Call(CallCommand {
                invoke_time: Some(invoke_time),
                ..call_command(target, body, id)
            })
        })
    }

    /// Waits for the result of any execution.
    pub fn attach<T: Payload>(&self, target: ExecutionId) -> DurableFuture<T> {
        self.complete(payload, |completion_id| {
            HandlerCommand::Attach(AttachCommand {
                target,
                completion_id,
                wait: true,
            })
        })
    }

    /// Reads the result of an execution, or nothing while it runs.
    pub fn output<T: Payload>(&self, target: ExecutionId) -> DurableFuture<Option<T>> {
        self.complete(optional, |completion_id| {
            HandlerCommand::Attach(AttachCommand {
                target,
                completion_id,
                wait: false,
            })
        })
    }

    pub fn cancel(&self, target: ExecutionId) {
        self.0.replay().issue(HandlerCommand::Cancel(target));
    }

    pub fn get<T: Payload>(&self, key: &str) -> DurableFuture<Option<T>> {
        let read = self
            .0
            .replay()
            .read_state(Bytes::copy_from_slice(key.as_bytes()));
        match read {
            StateRead::Ready(value) => DurableFuture::ready(
                value
                    .map(|bytes| T::decode(bytes).map_err(HandlerError::from))
                    .transpose(),
            ),
            StateRead::Wait(id) => DurableFuture::waiting(&self.0, id, optional),
        }
    }

    pub fn state_keys(&self) -> DurableFuture<Vec<Bytes>> {
        let read = self.0.replay().read_state_keys();
        match read {
            StateRead::Ready(keys) => DurableFuture::ready(Ok(keys)),
            StateRead::Wait(id) => DurableFuture::waiting(&self.0, id, state_keys),
        }
    }

    pub fn set(&self, key: &str, value: &impl Payload) -> Result<(), HandlerError> {
        let value = value.encode()?;
        self.0
            .replay()
            .set_state(Bytes::copy_from_slice(key.as_bytes()), value);
        Ok(())
    }

    pub fn clear(&self, key: &str) {
        self.0
            .replay()
            .clear_state(Bytes::copy_from_slice(key.as_bytes()));
    }

    pub fn clear_all(&self) {
        self.0.replay().clear_all_state();
    }

    /// A value that handlers of one workflow run share.
    pub fn promise<T: Payload>(&self, name: &str) -> DurablePromise<T> {
        DurablePromise {
            context: self.clone(),
            name: name.to_owned(),
            value: PhantomData,
        }
    }

    /// Creates an id that anything outside this execution can complete once.
    pub fn callback<T: Payload>(&self) -> Result<(CallbackId, DurableFuture<T>), HandlerError> {
        let signal = self.0.replay().next_signal();
        let id = CallbackId::try_new(self.0.id, SignalIndex::try_new(signal)?)?;
        let result = DurableFuture::waiting(&self.0, NotificationId::Signal(signal), payload);
        Ok((id, result))
    }

    pub fn resolve_callback(
        &self,
        id: CallbackId,
        value: &impl Payload,
    ) -> Result<(), HandlerError> {
        let value = value.encode()?;
        self.0
            .replay()
            .issue(HandlerCommand::CompleteCallback(id, Ok(value)));
        Ok(())
    }

    pub fn reject_callback(&self, id: CallbackId, failure: Failure) {
        self.0
            .replay()
            .issue(HandlerCommand::CompleteCallback(id, Err(failure)));
    }

    /// Waits for the next signal with this name.
    pub fn signal<T: Payload>(&self, name: &str) -> DurableFuture<T> {
        DurableFuture::waiting(&self.0, NotificationId::Named(name.to_owned()), payload)
    }

    pub fn send_signal(
        &self,
        target: ExecutionId,
        name: &str,
        value: &impl Payload,
    ) -> Result<(), HandlerError> {
        let value = value.encode()?;
        self.0.replay().issue(HandlerCommand::SendSignal(
            target,
            name.to_owned(),
            Ok(value),
        ));
        Ok(())
    }

    fn complete<T>(
        &self,
        decode: fn(NotificationValue) -> Result<T, HandlerError>,
        command: impl FnOnce(u32) -> HandlerCommand,
    ) -> DurableFuture<T> {
        let id = {
            let mut replay = self.0.replay();
            let id = replay.next_completion();
            replay.issue(command(id));
            id
        };
        DurableFuture::waiting(&self.0, NotificationId::Completion(id), decode)
    }
}

fn call_command(target: HandlerTarget, body: Bytes, id: u32) -> CallCommand {
    CallCommand {
        service: target.service.as_str().to_owned(),
        handler: target.handler.as_str().to_owned(),
        key: target.key,
        scope: target.scope,
        limit_key: target.limit_key,
        idempotency_key: target.idempotency_key,
        headers: target.headers,
        body,
        invoke_time: None,
        invocation_id_completion: id,
        result_completion: None,
        affinity: 0,
    }
}

struct ExecutingStep<'a>(&'a Attempt);

impl Drop for ExecutingStep<'_> {
    fn drop(&mut self) {
        self.0.replay().end_step();
    }
}

/// One execution of a `run` step.
pub struct Step {
    execution: ExecutionId,
    completion: u32,
}

impl Step {
    /// Identifies this step in every attempt, and no other step.
    ///
    /// It fits a DynamoDB `ClientRequestToken`.
    pub fn token(&self) -> String {
        let mut input = [0; 28];
        input[..24].copy_from_slice(&self.execution.to_bytes());
        input[24..].copy_from_slice(&self.completion.to_be_bytes());
        Uuid::from_u128(xxh3_128(&input)).to_string()
    }
}

/// A child execution. Await it for the result.
pub struct CallHandle<T> {
    pub execution: DurableFuture<ExecutionId>,
    pub result: DurableFuture<T>,
}

impl<T> Future for CallHandle<T> {
    type Output = Result<T, HandlerError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.result).poll(cx)
    }
}

pub struct DurablePromise<T> {
    context: HandlerContext,
    name: String,
    value: PhantomData<fn() -> T>,
}

impl<T: Payload> DurablePromise<T> {
    /// Waits until a handler resolves or rejects it.
    pub fn get(&self) -> DurableFuture<T> {
        self.issue(payload, PromiseOperation::Get)
    }

    /// Returns nothing while it is unresolved.
    pub fn peek(&self) -> DurableFuture<Option<T>> {
        self.issue(optional, PromiseOperation::Peek)
    }

    /// Fails if it is already resolved or rejected.
    pub fn resolve(&self, value: &T) -> DurableFuture<()> {
        match value.encode() {
            Ok(value) => self.issue(unit, PromiseOperation::Complete(Ok(value))),
            Err(error) => DurableFuture::ready(Err(error.into())),
        }
    }

    pub fn reject(&self, failure: Failure) -> DurableFuture<()> {
        self.issue(unit, PromiseOperation::Complete(Err(failure)))
    }

    fn issue<R>(
        &self,
        decode: fn(NotificationValue) -> Result<R, HandlerError>,
        operation: PromiseOperation,
    ) -> DurableFuture<R> {
        self.context.complete(decode, |completion_id| {
            HandlerCommand::Promise(PromiseCommand {
                key: self.name.clone(),
                completion_id,
                operation,
            })
        })
    }
}
