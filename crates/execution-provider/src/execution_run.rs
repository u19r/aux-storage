//! Pure SDK stream decisions. Storage receipts release acknowledgements.
use storage_types::TimestampMillis;

use crate::{
    errors::{EndpointFault, ExecutionError, RunFailure},
    execution_store::{OwnedExecution, Takeover},
    flush::{FlushKind, FlushPlan, FlushReceipt, PendingEntries},
    limiter::StateAccess,
    wire::{
        AttemptInput, Frame, HandlerMessage, Message, MessageKind, ProtocolFault, ProtocolVersion,
        StartInfo, StateCommand, decode_message,
    },
};

pub struct AttemptStart {
    pub protocol: ProtocolVersion,
    pub frames: Vec<Frame>,
}
pub enum RunEvent {
    StreamPending,
    Notified,
    Probed(Option<storage_types::ReadVersion>),
    Frame(Result<Option<Frame>, EndpointFault>),
    /// From a handler in this process.
    Message(Box<HandlerMessage>),
    Inactive,
    LeaseDue,
}
pub enum RunStep {
    Call {
        command: crate::wire::CallCommand,
        index: u32,
        frame: Frame,
    },
    Continue,
    CollectResults,
    Flush(Box<FlushPlan>),
    CloseInput,
    Fail(RunFailure),
}
pub struct Committed {
    pub frames: Vec<Frame>,
    pub ended: bool,
    pub output: Option<crate::execution_store::CompletedResult>,
    pub takeover: Option<Takeover>,
}
pub struct ExecutionRun {
    owned: OwnedExecution,
    protocol: ProtocolVersion,
    pending: PendingEntries,
    state_commands: Vec<StateCommand>,
    unresolved_runs: std::collections::HashSet<u32>,
    // Frames being prepared must never be released by an earlier receipt.
    acknowledgements: Vec<Frame>,
    committing_replies: Vec<Frame>,
    output: Option<Frame>,
    asked_to_suspend: bool,
    idle: bool,
    replay_len: usize,
    absorbed: Vec<[u8; 12]>,
}
impl ExecutionRun {
    pub fn new(owned: OwnedExecution) -> Self {
        Self {
            absorbed: vec![],
            replay_len: owned.journal.len(),
            owned,
            protocol: ProtocolVersion::V7,
            pending: PendingEntries::default(),
            state_commands: Vec::new(),
            unresolved_runs: Default::default(),
            acknowledgements: Vec::new(),
            committing_replies: Vec::new(),
            output: None,
            asked_to_suspend: false,
            idle: false,
        }
    }
    pub fn has_replayed_inbound(&self) -> bool {
        !self.absorbed.is_empty()
    }
    pub fn owned(&self) -> &OwnedExecution {
        &self.owned
    }
    /// The start of an attempt for an endpoint that reads a byte stream.
    pub fn start_attempt(
        &mut self,
        protocol: ProtocolVersion,
        now: TimestampMillis,
    ) -> Result<AttemptStart, ExecutionError> {
        self.begin_attempt(protocol, now)?;
        let mut frames = Vec::with_capacity(1 + self.replay_len);
        frames.push(self.start_frame(now)?);
        self.replay_into(&mut frames);
        Ok(AttemptStart { protocol, frames })
    }

    /// The same start for a handler in this process.
    pub fn start_local_attempt(
        &mut self,
        version: ProtocolVersion,
        now: TimestampMillis,
    ) -> Result<AttemptInput, ExecutionError> {
        self.begin_attempt(version, now)?;
        let mut entries = Vec::with_capacity(self.replay_len);
        self.replay_into(&mut entries);
        let record = &self.owned.record;
        Ok(AttemptInput {
            id: self.owned.fence.address().id,
            key: record.target.key.clone().unwrap_or_default(),
            version,
            random_seed: record.random_seed,
            retries: record.retries,
            state: self.owned.state.values.clone(),
            partial_state: self.owned.state.partial,
            entries,
        })
    }

    fn begin_attempt(
        &mut self,
        protocol: ProtocolVersion,
        now: TimestampMillis,
    ) -> Result<(), ExecutionError> {
        if self.owned.fence.lapsed(now) {
            return Err(ExecutionError::Fenced);
        }
        self.protocol = protocol;
        self.asked_to_suspend = false;
        self.idle = false;
        self.unresolved_runs.clear();
        let has_inbound = !self.owned.inbound.is_empty();
        let mut seen = std::collections::HashSet::new();
        for frame in &self.owned.journal {
            match frame.header().kind() {
                MessageKind::Run | MessageKind::RunResult => match decode_message(frame, protocol)?
                {
                    Message::Run { completion_id, .. } => {
                        self.unresolved_runs.insert(completion_id);
                    }
                    Message::RunCompletion { completion_id, .. } => {
                        self.unresolved_runs.remove(&completion_id);
                    }
                    _ => return Err(ExecutionError::JournalMismatch),
                },
                MessageKind::Output => self.output = Some(frame.clone()),
                _ => {}
            }
            if has_inbound
                && frame.header().kind().is_notification()
                && let Some(id) = frame.notification_id(protocol)?
            {
                seen.insert(id);
            }
        }
        if has_inbound {
            let mut bytes = 0;
            for (stamp, frame) in std::mem::take(&mut self.owned.inbound) {
                bytes += frame.bytes().len();
                if bytes > crate::constants::FLUSH_MAX_BYTES {
                    break;
                }
                self.absorbed.push(stamp);
                let id = frame
                    .notification_id(protocol)?
                    .ok_or(ExecutionError::JournalMismatch)?;
                if matches!(id, crate::wire::NotificationId::Named(_)) || seen.insert(id) {
                    self.pending.push(frame);
                }
            }
        }
        self.replay_len = self.owned.journal.len() + self.pending.frames().len();
        Ok(())
    }

    fn replay_into(&self, frames: &mut Vec<Frame>) {
        frames.extend(self.owned.journal.iter().cloned());
        frames.extend(self.pending.frames().iter().cloned());
    }

    fn start_frame(&self, now: TimestampMillis) -> Result<Frame, ProtocolFault> {
        let id = self.owned.fence.address().id;
        let target = &self.owned.record.target;
        Frame::start_with_retry_state(
            StartInfo {
                scope: target.scope.as_deref(),
                limit_key: target.limit_key.as_deref(),
                idempotency_key: target.idempotency_key.as_deref(),
                id: &id.to_bytes(),
                debug_id: id.write_text(&mut [0; 38])?,
                key: self.owned.record.target.key.as_deref().unwrap_or(""),
                known_entries: self.replay_len as u32,
                random_seed: self.owned.record.random_seed,
            },
            &self.owned.state.values,
            self.owned.state.partial,
            self.owned.record.retries,
            now.timestamp_millis()
                .saturating_sub(self.owned.record.last_stored_at.timestamp_millis())
                .max(0) as u64,
        )
    }
    pub fn idle(&self) -> bool {
        self.idle && self.unresolved_runs.is_empty()
    }

    pub fn report_wait(&mut self, now: TimestampMillis) -> Result<RunStep, ExecutionError> {
        std::sync::Arc::make_mut(&mut self.owned.record).awaiting_reported = true;
        self.take_flush(FlushKind::Commands, now)
    }

    pub fn has_pending_state(&self) -> bool {
        self.state_commands.iter().any(|command| {
            matches!(
                command,
                StateCommand::Set(..) | StateCommand::Clear(_) | StateCommand::ClearAll
            )
        })
    }

    pub fn apply(
        &mut self,
        event: RunEvent,
        now: TimestampMillis,
    ) -> Result<RunStep, ExecutionError> {
        if self.owned.fence.lapsed(now) {
            return Ok(RunStep::Fail(RunFailure::LeaseLapsed));
        }
        match event {
            RunEvent::Probed(version) => {
                let mut plan = self.inbox_flush(FlushKind::Commands, now)?;
                // A command may have committed while the probe was in flight.
                // Reading its predecessor would incorrectly fence this owner.
                let version = version.filter(|v| {
                    plan.fence
                        .version
                        .is_none_or(|owner| owner.get() <= v.get())
                });
                plan.read_version = version.map_or(
                    storage_types::ReadVersionPolicy::Fresh,
                    storage_types::ReadVersionPolicy::Pinned,
                );
                Ok(RunStep::Flush(Box::new(plan)))
            }
            RunEvent::StreamPending => self.take_flush(FlushKind::Commands, now),
            RunEvent::Notified => Ok(RunStep::Flush(Box::new(
                self.inbox_flush(FlushKind::Commands, now)?,
            ))),
            RunEvent::Frame(Ok(Some(frame))) => {
                match HandlerMessage::from_frame(frame, self.protocol) {
                    Ok(message) => self.on_message(message, now),
                    Err(fault) => Ok(RunStep::Fail(RunFailure::Protocol(fault))),
                }
            }
            RunEvent::Message(message) => self.on_message(*message, now),
            RunEvent::Frame(Ok(None)) => Ok(RunStep::Fail(RunFailure::StreamEnded)),
            RunEvent::Frame(Err(fault)) => Ok(RunStep::Fail(RunFailure::Stream(fault))),
            RunEvent::LeaseDue => self.take_flush(FlushKind::Renew, now),
            RunEvent::Inactive if self.asked_to_suspend => {
                Ok(RunStep::Fail(RunFailure::AbortTimeout))
            }
            RunEvent::Inactive => {
                self.asked_to_suspend = true;
                Ok(RunStep::CloseInput)
            }
        }
    }
    fn on_message(
        &mut self,
        HandlerMessage {
            message,
            frame,
            acknowledge,
        }: HandlerMessage,
        now: TimestampMillis,
    ) -> Result<RunStep, ExecutionError> {
        self.idle = false;
        let journaled = || frame.ok_or(ProtocolFault::InvalidMessage);
        match message {
            Message::Output(_) if self.output.is_none() => {
                let frame = journaled()?;
                self.output = Some(frame.clone());
                self.push_command(frame, now)
            }
            command @ (Message::Promise(_) | Message::Attach(_)) => {
                use crate::execution_store::workflow::Command;
                let command = match command {
                    Message::Promise(cmd) => {
                        if !matches!(
                            self.owned.record.target.access,
                            crate::limiter::StateAccess::Workflow { .. }
                        ) {
                            return Ok(RunStep::Fail(RunFailure::Protocol(
                                ProtocolFault::InvalidMessage,
                            )));
                        }
                        let object = self
                            .owned
                            .record
                            .target
                            .object(self.owned.fence.address().namespace)
                            .ok_or(ExecutionError::JournalMismatch)?;
                        Command::Promise(object, cmd, now)
                    }
                    Message::Attach(cmd) => Command::Attach(cmd),
                    _ => unreachable!(),
                };
                self.stage_command(journaled()?)?;
                let mut plan = self.take_plan(FlushKind::Commands, now)?;
                plan.command = Some(command);
                plan.completion_record = Some(self.owned.record.clone());
                Ok(RunStep::Flush(Box::new(plan)))
            }
            Message::Notify {
                target,
                notification,
            } => {
                self.stage_command(journaled()?)?;
                let mut plan = self.take_plan(FlushKind::Commands, now)?;
                let address = crate::execution_address::ExecutionAddress {
                    namespace: self.owned.fence.address().namespace,
                    id: target,
                };
                plan.reply = Some((address, notification));
                Ok(RunStep::Flush(Box::new(plan)))
            }
            Message::Sleep {
                due_ms,
                completion_id,
            } => {
                let due = TimestampMillis::from_timestamp(
                    due_ms
                        .try_into()
                        .map_err(|_| ProtocolFault::InvalidMessage)?,
                );
                self.stage_command(journaled()?)?;
                let mut plan = self.take_plan(FlushKind::Commands, now)?;
                let address = self.owned.fence.address();
                let mut transition = crate::execution_transition::Transition::create(
                    address.namespace,
                    crate::execution_id::PendingId::Known(address.id),
                    self.owned.record.random_seed,
                );
                transition.put_timer(
                    due,
                    crate::execution_transition::TimerKind::Sleep,
                    completion_id,
                    now,
                );
                plan.writes.extend(transition.writes);
                Ok(RunStep::Flush(Box::new(plan)))
            }
            Message::Suspension(awaiting) => {
                std::sync::Arc::make_mut(&mut self.owned.record).awaiting = awaiting;
                Ok(RunStep::Flush(Box::new(
                    self.inbox_flush(FlushKind::Suspend, now)?,
                )))
            }
            Message::Call(command) => {
                let index = self.owned.record.commands + self.pending.command_count();
                Ok(RunStep::Call {
                    command,
                    index,
                    frame: journaled()?,
                })
            }
            Message::State(command) => {
                match self.owned.record.target.access {
                    StateAccess::Stateless => {
                        return Ok(RunStep::Fail(RunFailure::Protocol(
                            ProtocolFault::InvalidMessage,
                        )));
                    }
                    StateAccess::Shared { .. } | StateAccess::Workflow { run: false, .. }
                        if matches!(
                            command,
                            StateCommand::Set(..) | StateCommand::Clear(_) | StateCommand::ClearAll
                        ) =>
                    {
                        return Ok(RunStep::Fail(RunFailure::Protocol(
                            ProtocolFault::StateWriteFromSharedHandler,
                        )));
                    }
                    _ => {}
                }
                let immediate = matches!(
                    command,
                    StateCommand::Get { .. } | StateCommand::Keys { .. }
                );
                let ephemeral = matches!(
                    command,
                    StateCommand::Get {
                        ephemeral: true,
                        ..
                    }
                );
                self.state_commands.push(command);
                if ephemeral {
                    return self.take_flush(FlushKind::Commands, now);
                }
                if immediate {
                    self.stage_command(journaled()?)?;
                    self.take_flush(FlushKind::Commands, now)
                } else {
                    self.push_command(journaled()?, now)
                }
            }
            Message::AwaitingOn { idle } => {
                self.idle = idle;
                Ok(RunStep::Continue)
            }
            Message::Run { completion_id, .. } if self.unresolved_runs.insert(completion_id) => {
                self.push_command(journaled()?, now)
            }
            Message::ProposeRunCompletion {
                completion_id,
                result,
            } if self.unresolved_runs.remove(&completion_id) => {
                self.stage_result(completion_id, result, acknowledge)?;
                if self.can_collect_results() {
                    return Ok(RunStep::CollectResults);
                }
                self.take_flush(FlushKind::Commands, now)
            }
            Message::End => match self.output.clone() {
                Some(output) => self.take_flush(FlushKind::End(output), now),
                None => Ok(RunStep::Fail(RunFailure::Protocol(
                    ProtocolFault::InvalidMessage,
                ))),
            },
            Message::Error {
                failure,
                next_retry_delay,
                behavior,
            } => Ok(RunStep::Fail(RunFailure::Reported {
                failure,
                next_retry_delay,
                behavior,
            })),
            _ => Ok(RunStep::Fail(RunFailure::Protocol(
                ProtocolFault::InvalidMessage,
            ))),
        }
    }

    fn stage_result(
        &mut self,
        completion_id: u32,
        result: Result<bytes::Bytes, crate::wire::Failure>,
        acknowledge: bool,
    ) -> Result<(), ProtocolFault> {
        let notification = Frame::run_completion(completion_id, result)?;
        let response = if acknowledge {
            Frame::run_completion_ack(completion_id)?
        } else {
            notification.clone()
        };
        self.pending.push(notification);
        self.acknowledgements.push(response);
        Ok(())
    }

    pub fn committing_run_result(&self) -> bool {
        self.committing_replies.last().is_some_and(|reply| {
            matches!(
                reply.header().kind(),
                MessageKind::RunResult | MessageKind::ProposeRunCompletionAck
            )
        })
    }

    // Before committing, collect only replies to already issued commands.
    // During a commit, independent Run commands can start the next batch.
    // Leave other commands and malformed input for ordered processing.
    pub fn prepare_run(&mut self, frame: &Frame) -> bool {
        matches!(
            frame.header().kind(),
            MessageKind::Run | MessageKind::ProposeRunCompletion
        ) && HandlerMessage::from_frame(frame.clone(), self.protocol)
            .is_ok_and(|message| self.prepare_message(&message))
    }

    pub fn prepare_message(&mut self, message: &HandlerMessage) -> bool {
        if self.pending.full() {
            return false;
        }
        match (&message.message, &message.frame) {
            (Message::Run { completion_id, .. }, Some(frame))
                if self.committing_run_result() && !message.acknowledge =>
            {
                if !self.unresolved_runs.insert(*completion_id) {
                    return false;
                }
                self.pending.push(frame.clone());
            }
            (
                Message::ProposeRunCompletion {
                    completion_id,
                    result,
                },
                _,
            ) => {
                if !self.unresolved_runs.contains(completion_id)
                    || self
                        .stage_result(*completion_id, result.clone(), message.acknowledge)
                        .is_err()
                {
                    return false;
                }
                self.unresolved_runs.remove(completion_id);
            }
            _ => return false,
        }
        self.idle = false;
        true
    }

    pub fn can_collect_results(&self) -> bool {
        !self.unresolved_runs.is_empty() && !self.pending.full()
    }

    pub fn has_prepared_results(&self) -> bool {
        !self.acknowledgements.is_empty() || self.pending.full()
    }

    fn inbox_flush(
        &mut self,
        kind: FlushKind,
        now: TimestampMillis,
    ) -> Result<FlushPlan, ExecutionError> {
        let replayed_through = self.absorbed.last().copied();
        let mut plan = self.take_plan(kind, now)?;
        plan.read_inbox(&self.owned, self.replay_len, replayed_through)?;
        Ok(plan)
    }

    pub fn call_plan(
        &mut self,
        command: Frame,
        child: crate::execution_store::StartPlan,
        completion: u32,
        now: TimestampMillis,
    ) -> Result<FlushPlan, ExecutionError> {
        self.stage_call(command, &child, completion)?;
        self.finish_calls(vec![child], now)
    }

    pub fn stage_call(
        &mut self,
        command: Frame,
        child: &crate::execution_store::StartPlan,
        completion: u32,
    ) -> Result<(), ExecutionError> {
        let crate::execution_id::PendingId::Known(id) = child.id else {
            return Err(ExecutionError::JournalMismatch);
        };
        let notification = Frame::child_id(completion, id.to_string())?;
        self.stage_command(command)?;
        self.pending.push(notification.clone());
        self.acknowledgements.push(notification);
        Ok(())
    }

    pub fn can_collect_calls(&self) -> bool {
        !self.pending.full()
    }

    pub fn finish_calls(
        &mut self,
        children: Vec<crate::execution_store::StartPlan>,
        now: TimestampMillis,
    ) -> Result<FlushPlan, ExecutionError> {
        let mut plan = self.take_plan(FlushKind::Commands, now)?;
        plan.children = children;
        Ok(plan)
    }

    fn stage_command(&mut self, frame: Frame) -> Result<(), ExecutionError> {
        if frame.requests_ack() {
            self.acknowledgements.push(Frame::command_ack(
                self.owned.record.commands + self.pending.command_count(),
            )?);
        }
        self.pending.push(frame);
        Ok(())
    }

    fn push_command(
        &mut self,
        frame: Frame,
        now: TimestampMillis,
    ) -> Result<RunStep, ExecutionError> {
        let urgent = frame.requests_ack();
        self.stage_command(frame)?;
        if urgent || self.pending.full() {
            self.take_flush(FlushKind::Commands, now)
        } else {
            Ok(RunStep::Continue)
        }
    }
    fn take_flush(
        &mut self,
        kind: FlushKind,
        now: TimestampMillis,
    ) -> Result<RunStep, ExecutionError> {
        Ok(RunStep::Flush(Box::new(self.take_plan(kind, now)?)))
    }
    fn take_plan(
        &mut self,
        kind: FlushKind,
        now: TimestampMillis,
    ) -> Result<FlushPlan, ExecutionError> {
        let mut plan = FlushPlan::with_state(
            &mut self.owned,
            std::mem::take(&mut self.pending),
            kind,
            now,
            std::mem::take(&mut self.state_commands),
        )?;
        self.committing_replies = std::mem::take(&mut self.acknowledgements);
        let address = self.owned.fence.address();
        for stamp in self.absorbed.drain(..) {
            plan.writes
                .push(crate::execution_port::ExecutionWrite::Delete(
                    crate::execution_port::ExecutionKey::Inbound(
                        address.namespace,
                        address.id,
                        Some(stamp),
                    ),
                ));
        }
        Ok(plan)
    }
    pub fn restore_record(&mut self, record: crate::execution_record::ExecutionRecord) {
        self.owned.record = record.into();
        self.pending = PendingEntries::default();
        self.state_commands.clear();
        self.absorbed.clear();
        self.committing_replies.clear();
        self.acknowledgements.clear();
    }

    pub fn stop(
        &mut self,
        kind: FlushKind,
        now: TimestampMillis,
    ) -> Result<FlushPlan, ExecutionError> {
        self.acknowledgements.clear();
        self.take_plan(kind, now)
    }
    pub fn committed(&mut self, mut receipt: FlushReceipt) -> Result<Committed, ProtocolFault> {
        use crate::execution_record::ExecutionPhase;
        let reinvoke = self.owned.record.phase == ExecutionPhase::Suspended
            && matches!(receipt.phase, ExecutionPhase::Running(_));
        let ended = reinvoke
            || receipt.takeover.is_some()
            || !matches!(
                receipt.phase,
                crate::execution_record::ExecutionPhase::Running(_)
            );
        let mut frames = std::mem::take(&mut self.committing_replies);
        frames.reserve(usize::from(receipt.response.is_some()) + receipt.delivered.len());
        frames.extend(receipt.response.take());
        frames.extend(receipt.delivered.iter().cloned());
        let mut takeover = receipt.takeover.take();
        if !frames.is_empty() {
            self.idle = false;
        }
        // Only the receipt can release the result decoded when planning End.
        let output = receipt
            .output
            .take()
            .map(|result| crate::execution_store::CompletedResult::new(&self.owned.record, result));
        self.owned.committed(receipt);
        if reinvoke {
            takeover = Some(Takeover {
                record: self.owned.record.clone(),
                fence: self.owned.fence,
                journal: vec![],
                inbound: None,
                retry: (None, None),
                inactivity: None,
                abort: std::time::Duration::from_secs(600),
            });
        }
        Ok(Committed {
            output,
            frames,
            ended,
            takeover,
        })
    }
}
