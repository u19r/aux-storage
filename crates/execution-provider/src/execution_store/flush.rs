use std::sync::Arc;

use storage_types::{
    AttemptPlan, AttemptTry, ReadProtection, ReadVersion, ReadVersionPolicy, StorageResult,
};

use super::{
    ExecutionStore, OwnedExecution,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    handover::{Candidates, Takeover},
    start::StartDecision,
};
use crate::{
    codec::Record,
    constants::{FLUSH_MAX_BYTES, MAX_JOURNAL_BYTES, MAX_UNKNOWN_RESOLUTIONS, OWNER_WRITE},
    errors::ExecutionError,
    execution_port::{
        ExecutionAttempt, ExecutionPart, ExecutionPort, ExecutionRead, ExecutionWrite,
        ExecutionWrites, WaveObservation,
    },
    execution_record::{ExecutionFence, ExecutionPhase, ExecutionRecord, FenceVerdict},
    flush::{FlushPlan, FlushReceipt},
    notification_effects::notify,
    wire::Frame,
};

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn commit_flush(&self, mut plan: FlushPlan) -> Result<FlushReceipt, ExecutionError> {
        // A cancel command targeting a queued child must remove its waiting
        // row in the parent command commit. A running child receives signal 1.
        if let Some((address, frame)) = &plan.reply
            && frame.header().kind() == crate::wire::MessageKind::Signal
            && frame.notification_id(crate::wire::ProtocolVersion::V7)?
                == Some(crate::wire::NotificationId::Signal(1))
        {
            plan.read_version = ReadVersionPolicy::Fresh;
            plan.cancel = self.cancellation(*address, plan.now).await?.map(Box::new);
        }
        let mut plan = Arc::new(plan);
        let mut unresolved = 0;
        while unresolved < MAX_UNKNOWN_RESOLUTIONS {
            match self.commit_plan(Arc::clone(&plan)).await {
                Ok((
                    FlushDecision::Applied {
                        response,
                        mut takeover,
                        mut children,
                        delivered,
                        phase,
                    },
                    commit,
                )) => {
                    let mut plan =
                        Arc::try_unwrap(plan).map_err(|_| ExecutionError::UnknownOutcome)?;
                    for owned in &mut children {
                        owned.fence.version = commit.version;
                    }
                    if let Some(holder) = &mut takeover {
                        holder.fence.version = commit.version;
                    }
                    if plan.completion_record.is_some() {
                        plan.entries.extend(response.iter().cloned());
                    }
                    return Ok(FlushReceipt {
                        output: plan.completion.take().map(|value| value.result),
                        now: plan.now,
                        response,
                        takeover: takeover.map(|value| *value),
                        children,
                        delivered,
                        fence: plan.advanced(commit.version),
                        entries: plan.entries,
                        phase,
                    });
                }
                Ok((FlushDecision::EmptyInbox, _)) => {
                    return Ok(FlushReceipt {
                        output: None,
                        now: plan.now,
                        fence: plan.fence,
                        phase: plan.phase,
                        entries: vec![],
                        delivered: vec![],
                        response: None,
                        children: vec![],
                        takeover: None,
                    });
                }
                Ok((FlushDecision::Lost, _)) => return Err(ExecutionError::Fenced),
                Ok((FlushDecision::ChildMoved, _)) => {
                    // The child committed a transition after it was read. The
                    // parent still owns its batch. Each retry follows another
                    // child commit and ends when the parent's lease does.
                    let plan = Arc::get_mut(&mut plan).ok_or(ExecutionError::UnknownOutcome)?;
                    let (address, _) =
                        plan.reply.as_ref().ok_or(ExecutionError::JournalMismatch)?;
                    plan.cancel = self.cancellation(*address, plan.now).await?.map(Box::new);
                }
                Ok((FlushDecision::CheckCommit, _)) | Err(ExecutionError::UnknownOutcome) => {
                    unresolved += 1;
                    if let Some(receipt) = self.resolve_unknown_flush(&plan).await? {
                        return Ok(receipt);
                    }
                    Arc::get_mut(&mut plan)
                        .ok_or(ExecutionError::UnknownOutcome)?
                        .read_version = ReadVersionPolicy::Fresh;
                }
                Err(error) => return Err(error),
            }
        }
        Err(ExecutionError::UnknownOutcome)
    }

    async fn resolve_unknown_flush(
        &self,
        plan: &FlushPlan,
    ) -> Result<Option<FlushReceipt>, ExecutionError> {
        let address = plan.fence.address;
        let mut wave = plan.fence.owner_reads(ReadProtection::Snapshot);
        let extra = if plan.inbox.is_some() {
            crate::constants::INBOUND_ABSORB_LIMIT
        } else {
            u32::from(plan.completion_record.is_some())
        };
        let limit = plan.entries.len() as u32 + extra;
        if limit != 0 {
            wave.push(ExecutionRead::Journal {
                namespace: address.namespace,
                id: address.id,
                from: plan.from,
                limit,
            });
        }
        let (mut observed, commit) = self.read_at(ReadVersionPolicy::Fresh, wave).await?;
        let mut entries = if limit == 0 {
            vec![]
        } else {
            observed.0.pop().ok_or(ExecutionError::JournalMismatch)?
        };
        let landed = if plan.inbox.is_some() {
            observed
                .0
                .first()
                .and_then(|rows| rows.first())
                .map(|row| ExecutionRecord::decode(row))
                .transpose()?
        } else {
            None
        };
        match plan.verdict(observed)? {
            FenceVerdict::Current => Ok(None),
            FenceVerdict::Lost => Err(ExecutionError::Fenced),
            FenceVerdict::AlreadyCommitted => {
                let fence = plan.advanced(commit.read_version);
                let mut delivered = Vec::new();
                let mut phase = plan.phase;
                if let Some(record) = landed {
                    if entries.len() < plan.entries.len()
                        || record.entries != plan.from + entries.len() as u32
                    {
                        return Err(ExecutionError::JournalMismatch);
                    }
                    delivered = entries
                        .split_off(plan.entries.len())
                        .into_iter()
                        .map(Frame::from_bytes)
                        .collect::<Result<_, _>>()?;
                    phase = record.phase;
                }
                let response =
                    if plan.completion_record.is_some() && entries.len() > plan.entries.len() {
                        Some(Frame::from_bytes(
                            entries.pop().ok_or(ExecutionError::JournalMismatch)?,
                        )?)
                    } else if plan.state_read.is_some() {
                        // An ephemeral result was never journalled. Only a
                        // fresh SDK attempt may repeat the read.
                        return Err(ExecutionError::UnknownOutcome);
                    } else {
                        None
                    };
                if !entries.iter().eq(plan.entries.iter().map(Frame::bytes)) {
                    return Err(ExecutionError::JournalMismatch);
                }
                let mut entries = entries
                    .into_iter()
                    .map(Frame::from_bytes)
                    .collect::<Result<Vec<_>, _>>()?;
                entries.extend(response.iter().cloned());
                Ok(Some(FlushReceipt {
                    output: plan.completion.as_ref().map(|value| value.result.clone()),
                    now: plan.now,
                    response,
                    takeover: None,
                    children: vec![],
                    delivered,
                    fence,
                    entries,
                    phase,
                }))
            }
        }
    }
}

impl FlushPlan {
    fn advanced(&self, version: Option<ReadVersion>) -> ExecutionFence {
        ExecutionFence {
            marker: self.next,
            version,
            ..self.fence
        }
    }

    fn conflict_only(&self, attempt: AttemptTry) -> bool {
        attempt.is_first()
            && matches!(self.read_version, ReadVersionPolicy::Pinned(version) if Some(version) == self.fence.version)
    }

    pub(crate) fn verdict(
        &self,
        observed: WaveObservation,
    ) -> Result<FenceVerdict, ExecutionError> {
        let record = observed.owner()?;
        // End and suspension leave Running atomically. The exact next marker,
        // phase and journal must still identify a landed terminal operation.
        if let Some(record) = &record
            && let Some(marker) = record.owner_marker
            && marker.marker == self.next.marker
            && record.random_seed == self.fence.generation
            && record.epoch == self.next.marker.epoch
            && record.phase == self.phase
        {
            return Ok(FenceVerdict::AlreadyCommitted);
        }
        Ok(self.fence.judge(record.as_ref()))
    }
}

pub(super) enum FlushDecision {
    EmptyInbox,
    ChildMoved,
    Lost,
    CheckCommit,
    Applied {
        response: Option<Frame>,
        takeover: Option<Box<Takeover>>,
        children: Vec<OwnedExecution>,
        delivered: Vec<Frame>,
        phase: ExecutionPhase,
    },
}

pub(super) enum PendingFlush {
    End(Box<PendingRelease>),
    Cancel(super::control::PendingControl),
    Promise(super::workflow::PromisePage, ExecutionWrites, Option<Frame>),
}

pub(super) struct PendingRelease {
    candidates: Option<Candidates>,
    subscribers: super::subscribers::Subscribers,
    reply: Option<(
        crate::execution_address::ExecutionAddress,
        Option<ExecutionRecord>,
    )>,
    writes: ExecutionWrites,
}

impl DecisionPlan for FlushPlan {
    type Output = FlushDecision;
    type Pending = PendingFlush;
    // Finishing siblings read their caller under conflict while it is still
    // committing calls. Five attempts can expire before a ten-way fan-out ends.
    // Retain the transaction deadline and re-evaluate ownership on every retry.
    const ATTEMPT: AttemptPlan = OWNER_WRITE.retrying(storage_types::WriteRetryPolicy::new(
        16,
        std::time::Duration::from_millis(2),
    ));

    fn first_read_version(&self) -> ReadVersionPolicy {
        self.read_version
    }

    fn stage_fence(
        &self,
        attempt: &mut impl ExecutionAttempt,
        attempt_try: AttemptTry,
    ) -> StorageResult<()> {
        if self.conflict_only(attempt_try) {
            attempt.stage_fence(self.fence.address.namespace, self.fence.address.id)?;
        }
        Ok(())
    }

    fn reads(&self, attempt: AttemptTry) -> Vec<ExecutionRead> {
        let mut wave = if self.conflict_only(attempt) {
            vec![]
        } else {
            self.fence.owner_reads(ReadProtection::Conflict)
        };
        if let Some(cancel) = &self.cancel {
            wave.extend(cancel.requests());
        } else if let Some((address, _)) = &self.reply {
            if self.caller_generation.is_some() {
                wave.push(ExecutionRead::Caller(*address));
            } else {
                wave.push(ExecutionRead::Record(
                    address.key(ExecutionPart::Record),
                    ReadProtection::Conflict,
                ));
            }
        }
        if self.completion.is_some() {
            wave.push(ExecutionRead::Subscribers(
                self.fence.address(),
                ReadProtection::Conflict,
            ));
        }
        if self.inbox.is_some() {
            let address = self.fence.address();
            // Running owners consume an immutable prefix. Each later append
            // wakes the owner. Suspension must serialize with those appends
            // because a notifier that saw Running did not enqueue Ready.
            let protection = if matches!(self.phase, ExecutionPhase::Running(_)) {
                ReadProtection::Snapshot
            } else {
                ReadProtection::Conflict
            };
            wave.push(ExecutionRead::Inbound(
                address.namespace,
                address.id,
                protection,
            ));
        }
        if let Some(command) = &self.command {
            wave.extend(command.reads(self.fence.address()));
        }
        for child in &self.children {
            wave.extend(child.requests());
        }
        if let Some(read) = &self.state_read {
            wave.push(read.request());
        }
        if let Some(release) = &self.release {
            wave.extend(release.reads());
        }
        wave
    }

    fn decide(
        &self,
        mut observed: WaveObservation,
    ) -> Result<DecisionStep<FlushDecision, PendingFlush>, ExecutionError> {
        let extra = usize::from(self.state_read.is_some())
            + self.release.as_ref().map_or(0, |r| r.reads().len())
            + usize::from(self.completion.is_some())
            + self
                .cancel
                .as_ref()
                .map_or(usize::from(self.reply.is_some()), |cancel| {
                    cancel.requests().len()
                })
            + usize::from(self.inbox.is_some())
            + self
                .command
                .as_ref()
                .map_or(0, |cmd| cmd.reads(self.fence.address()).len())
            + self
                .children
                .iter()
                .map(|child| child.read_count())
                .sum::<usize>();
        if observed.0.len() > extra {
            let rest = observed.0.split_off(1);
            let value = match self.verdict(observed)? {
                FenceVerdict::Current => None,
                FenceVerdict::Lost => Some(FlushDecision::Lost),
                FenceVerdict::AlreadyCommitted => Some(FlushDecision::CheckCommit),
            };
            if let Some(value) = value {
                return Ok(DecisionStep::Done(Decision {
                    value,
                    writes: vec![],
                }));
            }
            // A second wake can arrive after local delivery consumed the row.
            // Only a fresh, validated owner may skip the marker-only write.
            // Renewal, replay cleanup and suspension require other writes.
            if self.inbox.is_some()
                && self.read_version == ReadVersionPolicy::Fresh
                && matches!(self.phase, ExecutionPhase::Running(_))
                && self.entries.is_empty()
                && let [rows] = rest.as_slice()
                && rows.is_empty()
                && let [ExecutionWrite::RunningProgress(address, _)] = self.writes.as_slice()
                && *address == self.fence.address()
            {
                return Ok(DecisionStep::Done(Decision {
                    value: FlushDecision::EmptyInbox,
                    writes: vec![],
                }));
            }
            observed = WaveObservation(rest);
        }
        if let Some(cancel) = &self.cancel {
            let step = match cancel.decide(observed) {
                Err(ExecutionError::Fenced | ExecutionError::NotFound) => {
                    return Ok(DecisionStep::Done(Decision {
                        value: FlushDecision::ChildMoved,
                        writes: vec![],
                    }));
                }
                step => step?,
            };
            return match step {
                DecisionStep::Done(decision) => {
                    Ok(DecisionStep::Done(self.cancelled(decision.writes)))
                }
                DecisionStep::ReadMore { pending, wave } => Ok(DecisionStep::ReadMore {
                    pending: PendingFlush::Cancel(pending),
                    wave,
                }),
            };
        }
        let mut writes = self.writes.clone();
        let mut reply = None;
        if let Some((address, frame)) = &self.reply {
            let mut record = point(observed.0.remove(0))?
                .map(|row| ExecutionRecord::decode(&row))
                .transpose()?;
            if self.caller_generation.is_none_or(|generation| {
                record
                    .as_ref()
                    .is_some_and(|record| record.random_seed == generation)
            }) {
                notify(*address, record.as_mut(), frame.clone(), &mut writes)?;
            }
            reply = Some((*address, record));
        }
        if let Some(completion) = &self.completion {
            let mut wave = Vec::new();
            let subscribers = super::subscribers::Subscribers::prepare(
                self.fence.address(),
                completion,
                observed.0.remove(0),
                &mut wave,
                &mut writes,
            )?;
            let candidates = if let Some(release) = &self.release {
                let (candidates, reads) = release.prepare(observed)?;
                wave.extend(reads);
                Some(candidates)
            } else {
                None
            };
            let pending = PendingFlush::End(Box::new(PendingRelease {
                candidates,
                subscribers,
                reply,
                writes,
            }));
            if wave.is_empty() {
                return self
                    .decide_after(pending, WaveObservation(vec![]))
                    .map(DecisionStep::Done);
            }
            return Ok(DecisionStep::ReadMore { pending, wave });
        }
        let mut children = Vec::with_capacity(self.children.len());
        for plan in &self.children {
            let address = plan
                .deterministic_address()
                .ok_or(ExecutionError::JournalMismatch)?;
            let rows = observed.0.drain(..plan.read_count()).collect();
            let DecisionStep::Done(start) = plan.decide(WaveObservation(rows))?;
            writes.extend(start.writes);
            if let StartDecision::New(record, Some(marker), state) = start.value {
                let fence = ExecutionFence {
                    generation: record.random_seed,
                    address,
                    marker,
                    node: plan.node.ok_or(ExecutionError::Capacity)?,
                    version: None,
                };
                children.push(OwnedExecution {
                    record: record.into(),
                    state,
                    fence,
                    journal: vec![plan.input.clone()],
                    inbound: vec![],
                });
            }
        }
        let (delivered, phase) = if let Some(inbox) = &self.inbox {
            self.absorb(inbox, observed.0.remove(0), &mut writes)?
        } else {
            (vec![], self.phase)
        };
        let (response, page) = if let Some(command) = &self.command {
            command.decide(
                self.fence.address(),
                self.fence.generation,
                observed,
                &mut writes,
            )?
        } else if let Some(read) = &self.state_read {
            let [rows] = observed.groups()?;
            (Some(read.complete(rows, &writes)?), None)
        } else {
            (None, None)
        };
        if let (Some(frame), Some(record)) = (&response, &self.completion_record) {
            let len = frame.bytes().len();
            if record.journal_bytes as usize + len > MAX_JOURNAL_BYTES
                || self.entries.iter().map(|e| e.bytes().len()).sum::<usize>() + len
                    > FLUSH_MAX_BYTES
            {
                return Err(ExecutionError::EntryTooLarge);
            }
            let address = self.fence.address();
            writes.push(ExecutionWrite::Put(
                address.key(ExecutionPart::Journal(record.entries)),
                frame.bytes().clone(),
            ));
            let mut progress = record.progress();
            progress.append(len, self.now);
            writes.push(ExecutionWrite::RunningProgress(
                address,
                record.encode_progress(progress),
            ));
        }
        if let Some((page, wave)) = page {
            return Ok(DecisionStep::ReadMore {
                pending: PendingFlush::Promise(page, writes, response),
                wave,
            });
        }
        Ok(DecisionStep::Done(Decision {
            value: FlushDecision::Applied {
                response,
                takeover: None,
                children,
                delivered,
                phase,
            },
            writes,
        }))
    }

    fn decide_after(
        &self,
        pending: PendingFlush,
        rows: WaveObservation,
    ) -> Result<Decision<FlushDecision>, ExecutionError> {
        let pending = match pending {
            PendingFlush::End(end) => *end,
            PendingFlush::Cancel(termination) => {
                let cancel = self
                    .cancel
                    .as_ref()
                    .ok_or(ExecutionError::SecondWaveUnplanned)?;
                return Ok(self.cancelled(cancel.decide_after(termination, rows)?.writes));
            }
            PendingFlush::Promise(page, mut writes, response) => {
                page.waiters.finish(
                    &page.value.0,
                    &mut rows.0.into_iter(),
                    &mut None,
                    &mut writes,
                )?;
                return Ok(Decision {
                    value: FlushDecision::Applied {
                        response,
                        takeover: None,
                        children: vec![],
                        delivered: vec![],
                        phase: self.phase,
                    },
                    writes,
                });
            }
        };
        let mut writes = pending.writes;
        let mut rows = rows.0.into_iter();
        let mut reply = pending.reply;
        pending.subscribers.finish(
            &self
                .completion
                .as_ref()
                .ok_or(ExecutionError::SecondWaveUnplanned)?
                .result,
            &mut rows,
            &mut reply,
            &mut writes,
        )?;
        let takeover = if let Some(candidates) = pending.candidates {
            self.release
                .as_ref()
                .ok_or(ExecutionError::SecondWaveUnplanned)?
                .finish(candidates, WaveObservation(rows.collect()), &mut writes)?
        } else {
            None
        };
        Ok(Decision {
            value: FlushDecision::Applied {
                response: None,
                takeover: takeover.map(Box::new),
                children: vec![],
                delivered: vec![],
                phase: self.phase,
            },
            writes,
        })
    }
}

impl FlushPlan {
    fn cancelled(&self, mut writes: ExecutionWrites) -> Decision<FlushDecision> {
        writes.extend(self.writes.iter().cloned());
        Decision {
            value: FlushDecision::Applied {
                response: None,
                takeover: None,
                children: vec![],
                delivered: vec![],
                phase: self.phase,
            },
            writes,
        }
    }
}

impl ExecutionFence {
    fn owner_reads(&self, protection: ReadProtection) -> Vec<ExecutionRead> {
        vec![ExecutionRead::Record(
            self.address.key(ExecutionPart::Record),
            protection,
        )]
    }
}

impl WaveObservation {
    fn owner(self) -> Result<Option<ExecutionRecord>, ExecutionError> {
        let [record] = self.groups()?;
        let record = point(record)?
            .as_deref()
            .map(ExecutionRecord::decode)
            .transpose()?;
        Ok(record)
    }
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    // A rejected command batch may already have advanced the in-memory
    // record. Pause from the committed state, preserving any unabsorbed rows.
    pub(super) async fn owner_record(
        &self,
        fence: ExecutionFence,
    ) -> Result<ExecutionRecord, ExecutionError> {
        let (rows, _) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                fence.owner_reads(ReadProtection::Snapshot),
            )
            .await?;
        let record = rows.owner()?;
        if fence.judge(record.as_ref()) != FenceVerdict::Current {
            return Err(ExecutionError::Fenced);
        }
        record.ok_or(ExecutionError::Fenced)
    }
}
