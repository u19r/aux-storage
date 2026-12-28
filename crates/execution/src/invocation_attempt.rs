//! One leased SDK attempt, from replay to a durable outcome.
use std::{sync::Arc, time::Duration};

use execution_provider::{
    constants::{EXECUTION_LEASE_MS, FLUSH_TRIGGER_BYTES, LEASE_SELF_FENCE_MS, MAX_WAVE_REQUESTS},
    errors::{ExecutionError, RunFailure},
    execution_id::{ExecutionId, PendingId},
    execution_run::{Committed, ExecutionRun, RunEvent, RunStep},
    execution_store::{OwnedExecution, Takeover},
    flush::{FlushKind, FlushPlan, FlushReceipt},
    wire::{CallCommand, Frame, Message, ProtocolVersion, decode_message},
};
use futures::FutureExt;
use storage_types::TimestampMillis;
use tokio::time::{Instant, sleep_until};

use crate::{
    attempt_stream::{AttemptStream, HostedStream},
    endpoint_pool::Permit,
    errors::AttemptError,
    ingress::LocalChild,
    invoker::{Invoker, Timeouts},
    wake_dispatch::OwnerWake,
};

pub(crate) async fn execute(
    invoker: &Arc<Invoker>,
    owned: OwnedExecution,
    permit: &Permit,
    timeouts: Timeouts,
    wake: &mut OwnerWake,
    reply: Option<tokio::sync::oneshot::Sender<crate::CompletedResult>>,
) -> Result<Option<Takeover>, AttemptError> {
    let mut run = ExecutionRun::new(owned);
    let mut stream = None;
    let outcome = if *invoker.stopping.borrow() {
        yield_run(invoker, &mut run).await
    } else {
        match open(&mut run, permit).await {
            Ok(endpoint) => {
                let mut session = Session::new(invoker, &mut run, timeouts, endpoint, reply);
                let outcome = session.drive(wake).await;
                stream = Some(session.stream);
                outcome
            }
            Err(error) => Err(error),
        }
    };
    let failure = match outcome {
        Ok(next) => return Ok(next),
        Err(AttemptError::Abandoned) => return Err(AttemptError::Abandoned),
        Err(AttemptError::Reported(failure)) => Some(failure),
        Err(AttemptError::Failed) => None,
    };
    let reported = matches!(failure, Some(RunFailure::Reported { .. }));
    let next = fail_attempt(invoker, &mut run, timeouts.retry, failure).await;
    invoker.signal(run.owned().fence.address());
    // An SDK that reports an error waits for request EOF, as it does after End.
    if let Some(mut stream) = stream.filter(|_| reported) {
        stream.finish().await;
    }
    Ok(next)
}

pub(crate) struct Session<'a> {
    reply: Option<tokio::sync::oneshot::Sender<crate::CompletedResult>>,
    invoker: &'a Arc<Invoker>,
    run: &'a mut ExecutionRun,
    timeouts: Timeouts,
    stream: AttemptStream,
    version: ProtocolVersion,
    check_inbound: bool,
    buffered: Option<RunEvent>,
    stopping: tokio::sync::watch::Receiver<bool>,
    closed: bool,
    inactive: Instant,
}

async fn open(
    run: &mut ExecutionRun,
    permit: &Permit,
) -> Result<(AttemptStream, ProtocolVersion), AttemptError> {
    if let Some(endpoint) = permit.hosted() {
        return open_hosted(run, endpoint);
    }
    let record = &run.owned().record;
    let service = record.target.service.as_str();
    let handler = record.target.handler.as_str();
    let mut path = String::with_capacity("/invoke//".len() + service.len() + handler.len());
    path.push_str("/invoke/");
    path.push_str(service);
    path.push('/');
    path.push_str(handler);
    let version = record.pin.ok_or(AttemptError::Failed)?.version;
    let start = run
        .start_attempt(version, TimestampMillis::now())
        .map_err(attempt_error)?;
    let open_budget = operation_budget(run.owned());
    if open_budget.is_zero() {
        return Err(AttemptError::Abandoned);
    }
    let opened = before_cutoff(
        run.owned(),
        open_budget,
        permit.open(&path, start.protocol, start.frames),
    )
    .await?;
    let stream = opened
        .ok_or(AttemptError::Failed)?
        .map_err(|_| AttemptError::Failed)?;
    Ok((stream.into(), version))
}

fn open_hosted(
    run: &mut ExecutionRun,
    endpoint: &execution_sdk::HandlerEndpoint,
) -> Result<(AttemptStream, ProtocolVersion), AttemptError> {
    let version = run.owned().record.pin.ok_or(AttemptError::Failed)?.version;
    let attempt = run
        .start_local_attempt(version, TimestampMillis::now())
        .map_err(attempt_error)?;
    let (input, frames) = tokio::sync::mpsc::unbounded_channel();
    let (sender, messages) = tokio::sync::mpsc::unbounded_channel();
    let target = &run.owned().record.target;
    let handler = endpoint
        .attempt(
            target.service.as_str(),
            target.handler.as_str(),
            attempt,
            frames,
            sender,
        )
        .map_err(|fault| AttemptError::Reported(RunFailure::Protocol(fault)))?
        .ok_or(AttemptError::Failed)?;
    let stream = HostedStream {
        messages,
        input: Some(input),
        task: tokio::spawn(handler),
    };
    Ok((AttemptStream::Hosted(stream), version))
}

/// Returns nothing when the budget runs out first. A stalled task can find both
/// the deadline and the operation ready, so check the deadline first, and check
/// the lease again before using a result.
pub(crate) async fn before_cutoff<T>(
    owner: &OwnedExecution,
    budget: Duration,
    operation: impl Future<Output = T>,
) -> Result<Option<T>, AttemptError> {
    let result = tokio::select! {
        biased;
        _ = tokio::time::sleep(budget) => None,
        result = operation => Some(result),
    };
    if owner.fence.lapsed(TimestampMillis::now()) {
        return Err(AttemptError::Abandoned);
    }
    Ok(result)
}

impl<'a> Session<'a> {
    pub(crate) fn new(
        invoker: &'a Arc<Invoker>,
        run: &'a mut ExecutionRun,
        timeouts: Timeouts,
        (stream, version): (impl Into<AttemptStream>, ProtocolVersion),
        reply: Option<tokio::sync::oneshot::Sender<crate::CompletedResult>>,
    ) -> Self {
        let check_inbound = run.has_replayed_inbound();
        Self {
            reply,
            invoker,
            run,
            timeouts,
            stream: stream.into(),
            version,
            check_inbound,
            buffered: None,
            stopping: invoker.stopping.subscribe(),
            closed: false,
            inactive: Instant::now() + timeouts.inactivity,
        }
    }

    pub(crate) async fn drive(
        &mut self,
        wake: &mut OwnerWake,
    ) -> Result<Option<Takeover>, AttemptError> {
        while let Some(step) = self.next_step(wake).await? {
            let (plan, children) = match step {
                RunStep::Continue => continue,
                RunStep::CollectResults => {
                    self.collect_results().await;
                    continue;
                }
                RunStep::CloseInput => {
                    self.close_input();
                    continue;
                }
                RunStep::Fail(RunFailure::LeaseLapsed) => return Err(AttemptError::Abandoned),
                RunStep::Fail(failure) => return Err(AttemptError::Reported(failure)),
                RunStep::Flush(plan) => (*plan, vec![]),
                RunStep::Call {
                    command,
                    index,
                    frame,
                } => self.prepare_calls(command, index, frame).await?,
            };
            let committed = self.commit(plan, children).await?;
            if committed.ended {
                if let (Some(reply), Some(result)) = (self.reply.take(), committed.output) {
                    let _ = reply.send(result);
                }
                self.stream.finish().await;
                return Ok(committed.takeover);
            }
            self.send_receipt(committed.frames).await?;
        }
        yield_run(self.invoker, self.run).await
    }

    async fn prepare_calls(
        &mut self,
        mut command: CallCommand,
        mut index: u32,
        mut frame: Frame,
    ) -> Result<(FlushPlan, Vec<(ExecutionId, LocalChild)>), AttemptError> {
        let mut children = Vec::new();
        let mut locals = Vec::new();
        let mut bytes = 0;
        let mut reads = 1;
        loop {
            let completion = command.invocation_id_completion;
            let (child, local) = match self
                .invoker
                .prepare_child(self.run.owned(), index, command)
                .await
            {
                Ok(prepared) => prepared,
                Err(error) if children.is_empty() => return Err(error),
                Err(_) => {
                    // Process a failing call only after the preceding commands
                    // are durable.
                    self.buffered = Some(RunEvent::Frame(Ok(Some(frame))));
                    break;
                }
            };
            let child_reads = child.read_count();
            let next_bytes = frame.bytes().len() + child.input.bytes().len() + 128;
            if !children.is_empty()
                && (children
                    .iter()
                    .any(|previous| !child.can_batch_with(previous))
                    || reads + child_reads > MAX_WAVE_REQUESTS
                    || bytes + next_bytes > FLUSH_TRIGGER_BYTES / 2)
            {
                self.buffered = Some(RunEvent::Frame(Ok(Some(frame))));
                break;
            }
            let PendingId::Known(id) = child.id else {
                return Err(AttemptError::Abandoned);
            };
            bytes += next_bytes;
            reads += child_reads;
            self.run
                .stage_call(frame, &child, completion)
                .map_err(attempt_error)?;
            if let Some(local) = local {
                locals.push((id, local));
            }
            children.push(child);
            // Bound preparation work and leave room for notifications and owner
            // writes.
            if children.len() >= 8
                || !self.run.can_collect_calls()
                || bytes >= FLUSH_TRIGGER_BYTES / 2
                || self.buffered.is_some()
                || self.closed
                || *self.stopping.borrow()
                || Instant::now() >= self.inactive
                || operation_budget(self.run.owned()).is_zero()
            {
                break;
            }
            let Some((next_frame, next_command)) = self.take_ready_call() else {
                break;
            };
            frame = next_frame;
            command = next_command;
            index += 1;
            self.inactive = Instant::now() + self.timeouts.inactivity;
        }
        let plan = self
            .run
            .finish_calls(children, TimestampMillis::now())
            .map_err(attempt_error)?;
        Ok((plan, locals))
    }

    // Never wait to fill a batch. The normal loop must still observe the
    // first non-call frame, stream error or end in its original order.
    fn take_ready_call(&mut self) -> Option<(Frame, CallCommand)> {
        let buffered = match self.stream.next_event().now_or_never()? {
            RunEvent::Frame(Ok(Some(frame))) => match decode_message(&frame, self.version) {
                Ok(Message::Call(command)) => return Some((frame, command)),
                _ => RunEvent::Frame(Ok(Some(frame))),
            },
            RunEvent::Message(message) => match message.into_call() {
                Ok(call) => return Some(call),
                Err(message) => RunEvent::Message(message),
            },
            other => other,
        };
        self.buffered = Some(buffered);
        None
    }

    // Shutdown and lease expiry take priority. A replayed inbox must be
    // persisted before the SDK can issue another command.
    async fn next_step(&mut self, wake: &mut OwnerWake) -> Result<Option<RunStep>, AttemptError> {
        let invoker = self.invoker;
        let run = &mut *self.run;
        while !*self.stopping.borrow() {
            let event = tokio::select! {
                biased;
                _ = self.stopping.changed() => { return Ok(None); },
                _ = tokio::time::sleep(remaining(run.owned(), EXECUTION_LEASE_MS / 2)) => RunEvent::LeaseDue,
                _ = sleep_until(self.inactive) => RunEvent::Inactive,
                _ = invoker.needs_slot.notified(), if !self.closed && run.idle() => {
                    if invoker.slots.available_permits() != 0 { continue; }
                    RunEvent::Inactive
                },
                _ = std::future::ready(()), if self.check_inbound => {
                    self.check_inbound = false;
                    RunEvent::Notified
                },
                version = wake.changed() => RunEvent::Probed(version),
                _ = std::future::ready(()), if run.has_prepared_results() => RunEvent::StreamPending,
                event = async {
                    if let Some(event) = self.buffered.take() { return event; }
                    self.stream.next_event().await
                } => {
                    if !self.closed { self.inactive = Instant::now() + self.timeouts.inactivity; }
                    event
                },
                // A shared handler may need this state to wake the writer. Drain
                // immediately available commands together, then publish before waiting.
                _ = std::future::ready(()), if run.has_pending_state() => RunEvent::StreamPending,
            };
            let mut step = run
                .apply(event, TimestampMillis::now())
                .map_err(attempt_error)?;
            if matches!(step, RunStep::Continue)
                && run.idle()
                && !run.owned().record.awaiting_reported
                && invoker.slots.available_permits() == 0
            {
                step = run
                    .report_wait(TimestampMillis::now())
                    .map_err(attempt_error)?;
            }
            return Ok(Some(step));
        }
        Ok(None)
    }

    fn close_input(&mut self) {
        self.stream.close_input();
        self.closed = true;
        self.inactive = Instant::now() + self.timeouts.abort;
    }

    async fn send_receipt(&mut self, frames: Vec<Frame>) -> Result<(), AttemptError> {
        // A flush can outlast the inactivity deadline. Close the SDK
        // input before releasing acknowledgements so it suspends and
        // replays the committed commands instead of continuing on an
        // expired stream.
        if !self.closed && Instant::now() >= self.inactive {
            let step = self
                .run
                .apply(RunEvent::Inactive, TimestampMillis::now())
                .map_err(|_| AttemptError::Abandoned)?;
            if !matches!(step, RunStep::CloseInput) {
                return Err(AttemptError::Failed);
            }
            self.close_input();
        }
        if self.closed {
            return Ok(());
        }
        let send_budget = remaining(self.run.owned(), LEASE_SELF_FENCE_MS);
        if send_budget.is_zero() {
            return Err(AttemptError::Abandoned);
        }
        if frames.is_empty() {
            return Ok(());
        }
        before_cutoff(self.run.owned(), send_budget, self.stream.send(frames))
            .await?
            .ok_or(AttemptError::Abandoned)?
            .map_err(|_| AttemptError::Failed)
    }

    // Parallel results can arrive in separate HTTP/2 chunks. Give them one
    // shared window, never a delay per result. A slow sibling must not hold
    // the first acknowledgement until it finishes.
    async fn collect_results(&mut self) {
        if self.closed || self.buffered.is_some() {
            return;
        }
        let deadline = (Instant::now() + Duration::from_millis(3)).min(self.inactive);
        while Instant::now() < deadline && self.run.can_collect_results() {
            let Ok(event) = tokio::time::timeout_at(deadline, self.stream.next_event()).await
            else {
                break;
            };
            if !self.prepare_or_buffer(event) {
                break;
            }
        }
    }

    async fn commit_while_reading(
        &mut self,
        plan: FlushPlan,
    ) -> Result<FlushReceipt, ExecutionError> {
        let committing = commit_and_signal(self.invoker, plan);
        if self.closed || self.buffered.is_some() || !self.run.committing_run_result() {
            return committing.await;
        }

        // Poll the commit first. Only prepare independent Run work. The next
        // transaction needs the owner marker returned by this one.
        tokio::pin!(committing);
        loop {
            let event = tokio::select! {
                biased;
                result = &mut committing => return result,
                event = self.stream.next_event() => event,
            };
            if !self.prepare_or_buffer(event) {
                return committing.await;
            }
        }
    }

    fn prepare_or_buffer(&mut self, event: RunEvent) -> bool {
        let now = Instant::now();
        let prepared = now < self.inactive
            && match &event {
                RunEvent::Frame(Ok(Some(frame))) => self.run.prepare_run(frame),
                RunEvent::Message(message) => self.run.prepare_message(message),
                _ => false,
            };
        if prepared {
            self.inactive = now + self.timeouts.inactivity;
            true
        } else {
            self.buffered = Some(event);
            false
        }
    }

    async fn commit(
        &mut self,
        plan: FlushPlan,
        mut children: Vec<(ExecutionId, LocalChild)>,
    ) -> Result<Committed, AttemptError> {
        let mut receipt = self
            .commit_while_reading(plan)
            .await
            .map_err(attempt_error)?;
        for owned in std::mem::take(&mut receipt.children) {
            let position = children
                .iter()
                .position(|(id, _)| *id == owned.fence.address().id)
                .ok_or(AttemptError::Abandoned)?;
            let (_, local) = children.swap_remove(position);
            self.invoker
                .spawn_with_wake(owned, local.permit, local.timeouts, local.wake, None);
        }
        self.run
            .committed(receipt)
            .map_err(|_| AttemptError::Abandoned)
    }
}

async fn commit_and_signal(
    invoker: &Invoker,
    plan: FlushPlan,
) -> Result<FlushReceipt, ExecutionError> {
    let wakes = plan.wake_after_commit();
    let timer = plan.schedules_timer();
    let receipt = invoker.store.commit_flush(plan).await?;
    for target in wakes {
        invoker.signal(target);
    }
    if timer {
        invoker.signal(receipt.fence.address());
    }
    Ok(receipt)
}

pub(crate) fn operation_budget(owner: &OwnedExecution) -> Duration {
    remaining(owner, LEASE_SELF_FENCE_MS).min(Duration::from_secs(9))
}

fn remaining(owner: &OwnedExecution, margin_ms: i64) -> Duration {
    let millis = owner.fence.lease_due().timestamp_millis()
        - TimestampMillis::now().timestamp_millis()
        - margin_ms;
    Duration::from_millis(millis.max(0) as u64)
}

pub(crate) async fn fail_attempt(
    invoker: &Arc<Invoker>,
    run: &mut ExecutionRun,
    policy: execution_provider::retry_policy::ResolvedRetryPolicy,
    reported: Option<RunFailure>,
) -> Option<Takeover> {
    use execution_provider::{
        service_definition::RetryLimitAction,
        wire::{Failure, Frame},
    };
    let now = TimestampMillis::now();
    let retries = run.owned().record.retries;
    let (failure, delay, behavior) = match reported {
        Some(RunFailure::Reported {
            failure,
            next_retry_delay,
            behavior,
        }) => (failure, next_retry_delay, behavior),
        Some(RunFailure::Stream(execution_provider::errors::EndpointFault::EntryTooLarge))
        | Some(RunFailure::Protocol(execution_provider::wire::ProtocolFault::OversizedFrame)) => {
            return pause_oversized(invoker, run).await;
        }
        Some(RunFailure::Protocol(fault)) => (
            Failure::new(fault.code(), "SDK protocol violation"),
            None,
            0,
        ),
        _ => (Failure::new(500, "Execution attempt failed"), None, 0),
    };
    let kind = match behavior {
        1 => FlushKind::Pause,
        2 => match Frame::terminal_failure(failure) {
            Ok(frame) => FlushKind::End(frame),
            Err(_) => return pause_oversized(invoker, run).await,
        },
        _ => match policy.delay(retries, delay) {
            Some(delay) => FlushKind::Retry(
                now.saturating_add_millis(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX)),
            ),
            None if policy.on_limit == RetryLimitAction::Pause => FlushKind::Pause,
            None => match Frame::terminal_failure(failure) {
                Ok(frame) => FlushKind::End(frame),
                Err(_) => return pause_oversized(invoker, run).await,
            },
        },
    };
    let plan = match run.stop(kind, now) {
        Ok(plan) => plan,
        Err(ExecutionError::EntryTooLarge) => return pause_oversized(invoker, run).await,
        Err(_) => return None,
    };
    commit_and_signal(invoker, plan).await.ok()?.takeover
}

async fn pause_oversized(invoker: &Invoker, run: &mut ExecutionRun) -> Option<Takeover> {
    let record = invoker.store.owner_record(run.owned().fence).await.ok()?;
    run.restore_record(record);
    let plan = run.stop(FlushKind::Pause, TimestampMillis::now()).ok()?;
    invoker.store.commit_flush(plan).await.ok()?;
    tracing::warn!(code = 413, "journal entry too large");
    None
}

pub(crate) async fn yield_run(
    invoker: &Invoker,
    run: &mut ExecutionRun,
) -> Result<Option<Takeover>, AttemptError> {
    let plan = run
        .stop(FlushKind::Yield, TimestampMillis::now())
        .map_err(|_| AttemptError::Abandoned)?;
    invoker
        .store
        .commit_flush(plan)
        .await
        .map_err(|_| AttemptError::Abandoned)?;
    Ok(None)
}

fn attempt_error(error: ExecutionError) -> AttemptError {
    match error {
        ExecutionError::EntryTooLarge
        | ExecutionError::ProtocolViolation(
            execution_provider::wire::ProtocolFault::OversizedFrame,
        ) => AttemptError::Reported(RunFailure::Protocol(
            execution_provider::wire::ProtocolFault::OversizedFrame,
        )),
        _ => AttemptError::Abandoned,
    }
}
