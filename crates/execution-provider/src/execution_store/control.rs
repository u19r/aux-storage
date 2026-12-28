//! Admin control and durable propagation share the same phase changes.
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use storage_types::{
    AttemptPlan, AttemptTry,
    ReadProtection::{Conflict, Snapshot},
    ReadVersionPolicy, TimestampMillis,
};

use super::{
    ExecutionStore, Takeover,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    handover::{Candidates, Release},
    subscribers::{Completion, Subscribers},
    workflow::{AbandonedWaits, WorkflowCleanup},
};
use crate::{
    codec::Record,
    constants::{NOTIFY_FANOUT_LIMIT, OWNER_WRITE},
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, PendingId},
    execution_port::{
        ExecutionKey, ExecutionPart, ExecutionPort, ExecutionRead, ExecutionWrite, ExecutionWrites,
        WaveObservation,
    },
    execution_record::{EndpointPin, ExecutionPhase as Phase, ExecutionRecord},
    execution_transition::{TimerKind, Transition},
    notification_effects::{notify, notify_local},
    owner_lease::{FlushMarker, MarkerValue},
    shard_rows::ReadyReason,
    wire::{Failure, Frame, Message, MessageKind, NotificationId, decode_message},
};

#[derive(Clone, Copy)]
pub enum Control {
    Kill,
    Cancel,
    Pause,
    Resume(Option<EndpointPin>),
    Purge,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlOutcome {
    Done,
    Accepted,
    Conflict,
}

pub(crate) struct ControlPlan {
    address: ExecutionAddress,
    action: Control,
    now: TimestampMillis,
    previous: ExecutionRecord,
    children: Vec<ExecutionId>,
    release: Option<Release>,
    timer: Option<(ExecutionKey, Bytes)>,
    resolving_unknown: bool,
    local: Option<NodeIncarnation>,
}

pub(crate) enum PendingControl {
    Terminate(Box<Termination>),
    Purge(Box<ExecutionRecord>, AbandonedWaits, ExecutionWrites),
}

pub(crate) struct Termination {
    writes: ExecutionWrites,
    recipients: Subscribers,
    completion: Completion,
    candidates: Option<Candidates>,
    caller: Option<(ExecutionAddress, Option<ExecutionRecord>)>,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn restart_input(
        &self,
        address: ExecutionAddress,
    ) -> Result<(ExecutionRecord, Frame), ExecutionError> {
        let (rows, _) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                vec![
                    ExecutionRead::Record(address.key(ExecutionPart::Record), Snapshot),
                    ExecutionRead::Record(address.key(ExecutionPart::Journal(0)), Snapshot),
                ],
            )
            .await?;
        let [record, input] = rows.groups()?;
        let record = ExecutionRecord::decode(&point(record)?.ok_or(ExecutionError::NotFound)?)?;
        if record.phase != Phase::Completed {
            return Err(crate::errors::InvalidRequest::StillRunning.into());
        }
        if matches!(
            record.target.access,
            crate::limiter::StateAccess::Workflow { run: true, .. }
        ) {
            return Err(crate::errors::InvalidRequest::WorkflowRestart.into());
        }
        let input = Frame::from_bytes(point(input)?.ok_or(ExecutionError::JournalMismatch)?)?;
        Ok((record, input))
    }

    pub async fn control(
        &self,
        address: ExecutionAddress,
        action: Control,
        now: TimestampMillis,
    ) -> Result<ControlOutcome, ExecutionError> {
        self.control_local(address, action, now, None, None)
            .await
            .map(|(outcome, _)| outcome)
    }

    pub async fn control_local(
        &self,
        address: ExecutionAddress,
        action: Control,
        now: TimestampMillis,
        parent: Option<&super::timer_fire::DueTimer>,
        local: Option<NodeIncarnation>,
    ) -> Result<(ControlOutcome, Option<Takeover>), ExecutionError> {
        // Discover the limiter and caller keys before the two decision waves.
        // Kill also needs the journal, which can span several bounded pages.
        // The write checks the same generation and journal length under
        // conflict.
        for _ in 0..crate::constants::MAX_UNKNOWN_RESOLUTIONS {
            let previous = self.find_record(address).await?;
            if parent.is_some_and(|timer| {
                previous
                    .caller
                    .is_none_or(|c| c.id != timer.address.id || c.generation != timer.generation)
            }) {
                return Ok((ControlOutcome::Conflict, None));
            }
            let children = if matches!(action, Control::Kill) && previous.phase != Phase::Completed
            {
                self.open_calls(address, &previous).await?
            } else {
                vec![]
            };
            let release = Release::held(&previous, address.namespace, None, now);
            let mut plan = Arc::new(ControlPlan {
                resolving_unknown: false,
                local,
                address,
                action,
                now,
                previous,
                children,
                release,
                timer: parent.map(|timer| (timer.key(), timer.value.clone())),
            });
            match self.commit_plan(plan.clone()).await {
                Err(ExecutionError::UnknownOutcome) => {
                    Arc::get_mut(&mut plan)
                        .ok_or(ExecutionError::UnknownOutcome)?
                        .resolving_unknown = true;
                    match self.commit_plan(plan).await {
                        Err(ExecutionError::NotFound) if matches!(action, Control::Purge) => {
                            return Ok((ControlOutcome::Done, None));
                        }
                        Err(ExecutionError::Fenced) => continue,
                        result => return result.map(|(outcome, _)| outcome),
                    }
                }
                Err(ExecutionError::Fenced) => continue,
                result => return result.map(|(outcome, _)| outcome),
            }
        }
        Err(ExecutionError::Fenced)
    }

    pub(super) async fn cancellation(
        &self,
        address: ExecutionAddress,
        now: TimestampMillis,
    ) -> Result<Option<ControlPlan>, ExecutionError> {
        let previous = match self.find_record(address).await {
            Ok(record) if record.pin.is_none() && record.phase != Phase::Completed => record,
            Ok(_) | Err(ExecutionError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let release = Release::held(&previous, address.namespace, None, now);
        Ok(Some(ControlPlan {
            resolving_unknown: false,
            local: None,
            address,
            action: Control::Cancel,
            now,
            previous,
            children: vec![],
            release,
            timer: None,
        }))
    }

    async fn open_calls(
        &self,
        address: ExecutionAddress,
        record: &ExecutionRecord,
    ) -> Result<Vec<ExecutionId>, ExecutionError> {
        let mut calls = BTreeMap::new();
        let mut result_id = None;
        let mut from = 1;
        let version = record.output_version();
        while from < record.entries {
            let (rows, _) = self
                .read_at(
                    ReadVersionPolicy::Fresh,
                    vec![ExecutionRead::JournalPage {
                        namespace: address.namespace,
                        id: address.id,
                        from,
                        limit: 256.min(record.entries - from),
                    }],
                )
                .await?;
            let [page] = rows.groups()?;
            if page.is_empty() {
                return Err(ExecutionError::JournalMismatch);
            }
            from += page.len() as u32;
            for bytes in page {
                let frame = Frame::from_bytes(bytes)?;
                match frame.header().kind() {
                    MessageKind::Call => {
                        let Message::Call(call) = decode_message(&frame, version)? else {
                            return Err(ExecutionError::JournalMismatch);
                        };
                        result_id = call.result_completion;
                    }
                    MessageKind::ChildId => {
                        if let Some(id) = result_id.take() {
                            calls.insert(id, frame.child_invocation(version)?);
                        }
                    }
                    MessageKind::CallResult => {
                        if let Some(NotificationId::Completion(id)) =
                            frame.notification_id(version)?
                        {
                            calls.remove(&id);
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(calls.into_values().collect())
    }
}

fn done(
    value: ControlOutcome,
    writes: ExecutionWrites,
) -> DecisionStep<(ControlOutcome, Option<Takeover>), PendingControl> {
    DecisionStep::Done(Decision {
        value: (value, None),
        writes,
    })
}

impl DecisionPlan for ControlPlan {
    type Output = (ControlOutcome, Option<Takeover>);
    type Pending = PendingControl;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        self.requests()
    }
    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<(ControlOutcome, Option<Takeover>), PendingControl>, ExecutionError>
    {
        let mut rows = observed.0.into_iter();
        let row = |rows: &mut std::vec::IntoIter<Vec<Bytes>>| {
            point(rows.next().ok_or(CodecError::Invalid)?)
        };
        let mut record =
            ExecutionRecord::decode(&row(&mut rows)?.ok_or(ExecutionError::NotFound)?)?;
        if record.created_at != self.previous.created_at
            || record.random_seed != self.previous.random_seed
        {
            return match self.action {
                _ if !self.resolving_unknown => Err(ExecutionError::Fenced),
                Control::Purge => Ok(done(ControlOutcome::Done, vec![])),
                _ => Err(ExecutionError::UnknownOutcome),
            };
        }
        if record.epoch != self.previous.epoch || record.phase != self.previous.phase {
            if !self.resolving_unknown {
                return Err(ExecutionError::Fenced);
            }
            let resolved = match self.action {
                Control::Kill | Control::Cancel if record.phase == Phase::Completed => true,
                // A landed kill or first-run cancel always completes. A
                // landed signal can resume its target, as can any other
                // notification, but a second signal has no further effect.
                Control::Kill | Control::Cancel => return Err(ExecutionError::Fenced),
                Control::Pause => matches!(record.phase, Phase::Paused | Phase::PausedAdmission),
                // Admission can queue a resumed execution, and a runner can
                // claim it before this read.
                Control::Resume(_) => !matches!(
                    record.phase,
                    Phase::Paused | Phase::PausedAdmission | Phase::BackingOff(_)
                ),
                Control::Purge => false,
            };
            return if resolved {
                Ok(done(ControlOutcome::Done, vec![]))
            } else {
                Err(ExecutionError::UnknownOutcome)
            };
        }
        if record.held != self.previous.held
            || (matches!(self.action, Control::Kill) && record.entries != self.previous.entries)
        {
            return Err(ExecutionError::Fenced);
        }
        if let Some((_, value)) = &self.timer
            && row(&mut rows)?.as_ref() != Some(value)
        {
            return Ok(done(ControlOutcome::Conflict, vec![]));
        }
        let waiting = row(&mut rows)?;
        let address = self.address;
        let mut t = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            record.random_seed,
        );
        let rejected = || Ok(done(ControlOutcome::Conflict, vec![]));
        if matches!(self.action, Control::Purge) {
            if record.phase != Phase::Completed
                || !rows.next().ok_or(CodecError::Invalid)?.is_empty()
            {
                return rejected();
            }
            let waits = match self.cleanup() {
                None => None,
                Some(cleanup) => match cleanup.prepare(&mut rows)? {
                    None => return rejected(),
                    waits => waits,
                },
            };
            if let Some(due) = record.retain_until {
                t.writes.push(ExecutionWrite::Delete(t.timer_key(
                    due,
                    TimerKind::Retention,
                    0,
                )));
            }
            let Some((waits, wave)) = waits else {
                record.clear(address, &mut t.writes)?;
                return Ok(done(ControlOutcome::Done, t.writes));
            };
            let pending = PendingControl::Purge(Box::new(record), waits, t.writes);
            if wave.is_empty() {
                return self
                    .decide_after(pending, WaveObservation(vec![]))
                    .map(DecisionStep::Done);
            }
            return Ok(DecisionStep::ReadMore { pending, wave });
        }
        if record.phase == Phase::Completed {
            return rejected();
        }
        if matches!(self.action, Control::Cancel) && record.pin.is_some() {
            let takeover = notify_local(
                address,
                Some(record),
                Frame::cancel()?,
                self.local.map(|node| (node, self.now)),
                &mut t.writes,
            )?;
            return Ok(DecisionStep::Done(Decision {
                value: (ControlOutcome::Accepted, takeover),
                writes: t.writes,
            }));
        }
        if let Control::Resume(pin) = self.action {
            if !matches!(
                record.phase,
                Phase::Paused | Phase::PausedAdmission | Phase::BackingOff(_)
            ) {
                return rejected();
            }
            if let Phase::BackingOff(due) = record.phase {
                t.writes.push(ExecutionWrite::Delete(t.timer_key(
                    due,
                    TimerKind::Backoff,
                    0,
                )));
            }
            if let Some(pin) = pin {
                record.pin = Some(pin);
            }
            record.retries = 0;
            if record.phase == Phase::PausedAdmission {
                t.admit(&mut record, &mut rows)?;
            }
            if record.phase != Phase::Queued {
                t.become_ready(&mut record, ReadyReason::Resume);
            }
            t.put(ExecutionPart::Record, record.encode());
            return Ok(done(ControlOutcome::Done, t.writes));
        }
        if matches!(self.action, Control::Pause)
            && matches!(record.phase, Phase::Paused | Phase::PausedAdmission)
        {
            return Ok(done(ControlOutcome::Done, vec![]));
        }
        t.stop_processing(&mut record, waiting)?;
        if matches!(self.action, Control::Pause) {
            t.change_phase(&mut record, crate::execution_transition::PhaseEvent::Pause);
            t.put(ExecutionPart::Record, record.encode());
            return Ok(done(ControlOutcome::Accepted, t.writes));
        }
        let failure = if matches!(self.action, Control::Kill) {
            Failure::new(409, "killed")
        } else {
            Failure::new(409, "cancelled")
        };
        let output = Frame::terminal_failure(failure)?;
        let retain_until = self.now.saturating_add_millis(record.retention_ms);
        let completion =
            Completion::new(&output, &record, address.namespace, self.now, retain_until)?;
        t.change_phase(
            &mut record,
            crate::execution_transition::PhaseEvent::Complete,
        );
        record.held = 0;
        record.retain_until = Some(retain_until);
        t.put(ExecutionPart::Output, output.into_bytes());
        t.put(ExecutionPart::Record, record.encode());
        t.writes
            .push(ExecutionWrite::TouchWake(address.output_slot()));
        for (page, ids) in self.children.chunks(NOTIFY_FANOUT_LIMIT).enumerate() {
            let bytes: Vec<u8> = ids.iter().flat_map(|id| id.to_bytes()).collect();
            t.put_timer_value(
                self.now,
                TimerKind::KillPropagation,
                page as u32,
                self.now,
                bytes.into(),
            );
        }
        let subscribers = rows.next().ok_or(CodecError::Invalid)?;
        let mut caller = None;
        if let Some(sink) = record.caller {
            let target = ExecutionAddress {
                id: sink.id,
                ..address
            };
            let mut recipient = row(&mut rows)?
                .map(|bytes| ExecutionRecord::decode(&bytes))
                .transpose()?;
            notify(
                target,
                recipient
                    .as_mut()
                    .filter(|record| record.random_seed == sink.generation),
                Frame::call_result(sink.completion_id, completion.result.clone())?,
                &mut t.writes,
            )?;
            caller = Some((target, recipient));
        }
        let mut wave = vec![];
        let recipients =
            Subscribers::prepare(address, &completion, subscribers, &mut wave, &mut t.writes)?;
        let candidates = if let Some(release) = &self.release {
            let (candidates, reads) = release.prepare(WaveObservation(rows.collect()))?;
            wave.extend(reads);
            Some(candidates)
        } else {
            None
        };
        let pending = PendingControl::Terminate(Box::new(Termination {
            writes: t.writes,
            recipients,
            completion,
            candidates,
            caller,
        }));
        if wave.is_empty() {
            return Ok(DecisionStep::Done(
                self.decide_after(pending, WaveObservation(vec![]))?,
            ));
        }
        Ok(DecisionStep::ReadMore { pending, wave })
    }

    fn decide_after(
        &self,
        pending: PendingControl,
        rows: WaveObservation,
    ) -> Result<Decision<(ControlOutcome, Option<Takeover>)>, ExecutionError> {
        let mut pending = match pending {
            PendingControl::Terminate(termination) => *termination,
            PendingControl::Purge(record, waits, mut writes) => {
                let outcome = self.cleanup().ok_or(CodecError::Invalid)?.finish(
                    self.address,
                    *record,
                    waits,
                    rows,
                    self.now,
                    &mut writes,
                )?;
                return Ok(Decision {
                    value: (outcome, None),
                    writes,
                });
            }
        };
        let mut rows = rows.0.into_iter();
        pending.recipients.finish(
            &pending.completion.result,
            &mut rows,
            &mut pending.caller,
            &mut pending.writes,
        )?;
        if let Some(candidates) = pending.candidates {
            self.release.as_ref().ok_or(CodecError::Invalid)?.finish(
                candidates,
                WaveObservation(rows.collect()),
                &mut pending.writes,
            )?;
        }
        Ok(Decision {
            value: (ControlOutcome::Done, None),
            writes: pending.writes,
        })
    }
}

impl ControlPlan {
    fn cleanup(&self) -> Option<WorkflowCleanup> {
        matches!(self.action, Control::Purge)
            .then(|| WorkflowCleanup::new(&self.previous, self.address.namespace))
            .flatten()
    }

    pub(super) fn requests(&self) -> Vec<ExecutionRead> {
        let read = |part| ExecutionRead::Record(self.address.key(part), Conflict);
        let mut wave = vec![
            read(ExecutionPart::Record),
            read(ExecutionPart::WaitingStamp),
        ];
        if let Some((key, _)) = &self.timer {
            wave.insert(1, ExecutionRead::Record(key.clone(), Conflict));
        }
        if matches!(
            self.action,
            Control::Kill | Control::Cancel | Control::Purge
        ) {
            wave.push(ExecutionRead::Subscribers(self.address, Conflict));
            if let Some(cleanup) = self.cleanup() {
                wave.extend(cleanup.reads());
            }
            if let Some(caller) = self.previous.caller {
                let address = ExecutionAddress {
                    id: caller.id,
                    ..self.address
                };
                wave.push(ExecutionRead::Record(
                    address.key(ExecutionPart::Record),
                    Conflict,
                ));
            }
            if let Some(release) = &self.release {
                wave.extend(release.reads());
            }
        } else if matches!(self.action, Control::Resume(_)) {
            wave.extend(self.previous.missing_limits(self.address.namespace));
        }
        wave
    }
}

impl Transition {
    fn stop_processing(
        &mut self,
        record: &mut ExecutionRecord,
        waiting: Option<Bytes>,
    ) -> Result<(), ExecutionError> {
        let PendingId::Known(id) = self.id else {
            return Err(CodecError::Invalid.into());
        };
        match record.phase {
            Phase::Running(_) => {
                self.leave_running(record.owner_marker.ok_or(CodecError::Invalid)?)
            }
            Phase::Scheduled(due) => self.writes.push(ExecutionWrite::Delete(self.timer_key(
                due,
                TimerKind::DelayedStart,
                0,
            ))),
            Phase::BackingOff(due) => self.writes.push(ExecutionWrite::Delete(self.timer_key(
                due,
                TimerKind::Backoff,
                0,
            ))),
            Phase::Queued => {
                let key = record
                    .waiting_key(self.namespace)
                    .ok_or(CodecError::Invalid)?;
                let stamp = waiting
                    .as_deref()
                    .unwrap_or(&id.uuid[..12])
                    .try_into()
                    .map_err(|_| CodecError::Invalid)?;
                self.writes
                    .push(ExecutionWrite::Delete(ExecutionKey::Waiting(
                        key,
                        Some(stamp),
                    )));
                if waiting.is_some() {
                    self.writes
                        .push(ExecutionWrite::Delete(ExecutionKey::Invocation(
                            self.namespace,
                            self.id,
                            ExecutionPart::WaitingStamp,
                        )));
                }
            }
            _ => {}
        }
        record.epoch = record.epoch.checked_add(1).ok_or(CodecError::Invalid)?;
        record.owner_marker = Some(MarkerValue {
            marker: FlushMarker {
                epoch: record.epoch,
                sequence: 0,
            },
            lease_due: TimestampMillis::from_timestamp(0),
        });
        Ok(())
    }
}

impl ExecutionRecord {
    pub(super) fn clear(
        &self,
        address: ExecutionAddress,
        writes: &mut ExecutionWrites,
    ) -> Result<(), ExecutionError> {
        if matches!(
            self.target.access,
            crate::limiter::StateAccess::Workflow { run: true, .. }
        ) {
            writes.push(ExecutionWrite::ClearObject(
                self.target
                    .object(address.namespace)
                    .ok_or(CodecError::Invalid)?,
            ));
        }
        writes.push(ExecutionWrite::ClearInvocation(
            address.namespace,
            address.id,
        ));
        Ok(())
    }
}
