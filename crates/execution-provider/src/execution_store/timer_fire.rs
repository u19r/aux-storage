use std::sync::Arc;

use bytes::Bytes;
use futures::{TryStreamExt, stream};
use storage_types::{
    AttemptPlan, AttemptTry, ReadProtection::Conflict, ReadVersion, ReadVersionPolicy,
    TimestampMillis,
};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    workflow::{AbandonedWaits, WorkflowCleanup},
};
use crate::{
    codec::Record,
    constants::OWNER_WRITE,
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::PendingId,
    execution_port::{
        ExecutionKey, ExecutionPart, ExecutionPort, ExecutionRead, ExecutionWrite, WaveObservation,
    },
    execution_record::{ExecutionPhase, ExecutionRecord},
    execution_transition::{TimerKind, Transition},
    limiter::LimitKey,
    owner_lease::MarkerValue,
    shard_rows::ReadyReason,
    wire::Frame,
};

const CHILD_KILL_CONCURRENCY: usize = 8;

pub struct DueTimer {
    pub address: ExecutionAddress,
    pub due_ms: u64,
    pub kind: TimerKind,
    pub index: u32,
    pub generation: u64,
    pub value: Bytes,
}

struct TimerFirePlan {
    promise: Option<super::workflow::PromiseKey>,
    cleanup: Option<WorkflowCleanup>,
    timer: DueTimer,
    now: TimestampMillis,
    version: Option<ReadVersion>,
    local: Option<crate::execution_id::NodeIncarnation>,
    release: Option<super::handover::Release>,
}

enum FirePending {
    Retention(ExecutionRecord, AbandonedWaits, Vec<ExecutionWrite>),
    Promise(super::workflow::PromisePage, Vec<ExecutionWrite>),
    Completion(
        super::subscribers::Subscribers,
        super::subscribers::Completion,
        Vec<ExecutionWrite>,
    ),
    Admission(ExecutionRecord, Vec<ExecutionWrite>),
    Handover(super::handover::Candidates, Vec<ExecutionWrite>),
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn fire_timer(
        &self,
        timer: DueTimer,
        now: TimestampMillis,
        version: Option<ReadVersion>,
        local: Option<crate::execution_id::NodeIncarnation>,
    ) -> Result<Option<super::Takeover>, ExecutionError> {
        if timer.kind == TimerKind::KillPropagation && timer.due_ms <= now.timestamp_millis() as u64
        {
            // A page is acknowledged only after each child is terminal or
            // absent. A lost reply leaves the page available for redelivery.
            stream::iter(timer.value.chunks(24).map(Ok::<_, ExecutionError>))
                .try_for_each_concurrent(CHILD_KILL_CONCURRENCY, |bytes| async {
                    let id = crate::execution_id::ExecutionId::from_bytes(
                        bytes.try_into().map_err(|_| CodecError::Invalid)?,
                    );
                    let address = ExecutionAddress {
                        id,
                        ..timer.address
                    };
                    match self
                        .control_local(address, super::Control::Kill, now, Some(&timer), None)
                        .await
                    {
                        Ok(_) | Err(ExecutionError::NotFound) => Ok(()),
                        Err(error) => Err(error),
                    }
                })
                .await?;
        }
        let release = if matches!(
            timer.kind,
            TimerKind::LimitHandover | TimerKind::LimitAdmission
        ) {
            Some(super::handover::Release {
                keys: vec![LimitKey::decode(&timer.value)?],
                placement: None,
                now,
            })
        } else {
            None
        };
        let promise = (timer.kind == TimerKind::PromiseFanout)
            .then(|| super::workflow::PromiseKey::decode(&timer.value))
            .transpose()?;
        let cleanup = (timer.kind == TimerKind::Retention && !timer.value.is_empty())
            .then(|| WorkflowCleanup::decode(&timer.value))
            .transpose()?;
        match self
            .commit_plan(Arc::new(TimerFirePlan {
                promise,
                cleanup,
                timer,
                now,
                version,
                release,
                local,
            }))
            .await
        {
            Ok((value, _)) => Ok(value),
            Err(ExecutionError::UnknownOutcome) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl DueTimer {
    pub(super) fn key(&self) -> ExecutionKey {
        ExecutionKey::Timer {
            namespace: self.address.namespace,
            id: PendingId::Known(self.address.id),
            due_ms: self.due_ms,
            kind: self.kind as u8,
            index: self.index,
            generation: self.generation,
        }
    }
}

impl TimerFirePlan {
    fn key(&self) -> ExecutionKey {
        self.timer.key()
    }
    fn ready(
        &self,
        mut record: ExecutionRecord,
        reason: ReadyReason,
        mut writes: Vec<ExecutionWrite>,
    ) -> Result<Decision<Option<super::Takeover>>, ExecutionError> {
        if reason == ReadyReason::Retry
            && record.pin.is_some()
            && let Some(node) = self.local
        {
            let value =
                super::Takeover::local(self.timer.address, record, node, self.now, &mut writes)?;
            return Ok(Decision {
                value: Some(value),
                writes,
            });
        }
        let mut transition = Transition::create(
            self.timer.address.namespace,
            PendingId::Known(self.timer.address.id),
            record.random_seed,
        );
        transition.become_ready(&mut record, reason);
        transition.put(ExecutionPart::Record, record.encode());
        writes.extend(transition.writes);
        Ok(Decision {
            value: None,
            writes,
        })
    }
}

impl DecisionPlan for TimerFirePlan {
    type Output = Option<super::Takeover>;
    type Pending = FirePending;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;
    fn first_read_version(&self) -> ReadVersionPolicy {
        self.version
            .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned)
    }
    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        let mut reads = vec![
            ExecutionRead::Record(self.key(), Conflict),
            ExecutionRead::Record(self.timer.address.key(ExecutionPart::Record), Conflict),
        ];
        if let Some(key) = &self.promise {
            reads.extend(key.reads());
        }
        if let Some(cleanup) = &self.cleanup {
            reads.extend(cleanup.reads());
        }
        if self.timer.kind == TimerKind::CompletionFanout {
            reads.push(ExecutionRead::Record(
                self.timer.address.key(ExecutionPart::Output),
                Conflict,
            ));
            reads.push(ExecutionRead::Subscribers(self.timer.address, Conflict));
        }
        if let Some(release) = &self.release {
            reads.extend(release.reads());
        }
        reads
    }
    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Self::Output, Self::Pending>, ExecutionError> {
        let mut rows = observed.0.into_iter();
        let timer = point(rows.next().ok_or(CodecError::Invalid)?)?;
        let record = point(rows.next().ok_or(CodecError::Invalid)?)?
            .map(|bytes| ExecutionRecord::decode(&bytes))
            .transpose()?;
        let mut decision = Decision {
            value: None,
            writes: Vec::new(),
        };
        if timer.as_ref() != Some(&self.timer.value)
            || self.timer.due_ms > self.now.timestamp_millis() as u64
        {
            return Ok(DecisionStep::Done(decision));
        }
        decision.writes.push(ExecutionWrite::Delete(self.key()));
        if let Some(release) = &self.release {
            let (candidates, wave) = release.prepare(WaveObservation(rows.collect()))?;
            return Ok(DecisionStep::ReadMore {
                pending: FirePending::Handover(candidates, decision.writes),
                wave,
            });
        }
        if let Some(key) = &self.promise {
            {
                let value =
                    point(rows.next().ok_or(CodecError::Invalid)?)?.ok_or(CodecError::Invalid)?;
                let value = super::workflow::PromiseRecord::decode(&value)?;
                let waiters = rows.next().ok_or(CodecError::Invalid)?;
                let count = super::workflow::fanout_count(rows.next().ok_or(CodecError::Invalid)?)?;
                let (page, wave) = key.page(
                    super::workflow::PromiseSource::Continuation(&self.timer),
                    self.now,
                    value,
                    count,
                    waiters,
                    &mut decision.writes,
                )?;
                if !wave.is_empty() {
                    return Ok(DecisionStep::ReadMore {
                        pending: FirePending::Promise(page, decision.writes),
                        wave,
                    });
                }
            }
            return Ok(DecisionStep::Done(decision));
        }
        // A reused id has a new generation. Its previous timers only need
        // deleting.
        let Some(mut record) = record.filter(|record| record.random_seed == self.timer.generation)
        else {
            return Ok(DecisionStep::Done(decision));
        };
        let due = |time: TimestampMillis| time.timestamp_millis() as u64 == self.timer.due_ms;
        match self.timer.kind {
            TimerKind::OwnerLease if matches!(record.phase, ExecutionPhase::Running(_)) => {
                let marker = record.owner_marker;
                if let Some(marker) = marker
                    && record.epoch == self.timer.index
                    && marker.marker.epoch == record.epoch
                    && due(marker.lease_due)
                    && marker.lease_due <= self.now
                {
                    if let Some(node) = self.local {
                        let takeover = super::Takeover::local(
                            self.timer.address,
                            record,
                            node,
                            self.now,
                            &mut decision.writes,
                        )?;
                        decision.value = Some(takeover);
                        return Ok(DecisionStep::Done(decision));
                    }
                    record.epoch = record.epoch.checked_add(1).ok_or(CodecError::Invalid)?;
                    let expired = MarkerValue {
                        marker: crate::owner_lease::FlushMarker {
                            epoch: record.epoch,
                            sequence: 0,
                        },
                        lease_due: TimestampMillis::from_timestamp(0),
                    };
                    record.owner_marker = Some(expired);
                    return Ok(DecisionStep::Done(self.ready(
                        record,
                        ReadyReason::LeaseExpired,
                        decision.writes,
                    )?));
                }
            }
            TimerKind::Retention
                if record.phase == ExecutionPhase::Completed
                    && record.retain_until.is_some_and(due) =>
            {
                let address = self.timer.address;
                let Some(cleanup) = &self.cleanup else {
                    record.clear(address, &mut decision.writes)?;
                    return Ok(DecisionStep::Done(decision));
                };
                let Some((waits, wave)) = cleanup.prepare(&mut rows)? else {
                    // Leave the first scan slot available for the pending
                    // promise page.
                    cleanup.defer(
                        address,
                        record,
                        self.now + 1_000,
                        self.now,
                        &mut decision.writes,
                    );
                    return Ok(DecisionStep::Done(decision));
                };
                let pending = FirePending::Retention(record, waits, decision.writes);
                if wave.is_empty() {
                    return self
                        .decide_after(pending, WaveObservation(vec![]))
                        .map(DecisionStep::Done);
                }
                return Ok(DecisionStep::ReadMore { pending, wave });
            }
            TimerKind::DelayedStart if matches!(record.phase, ExecutionPhase::Scheduled(time) if due(time)) =>
            {
                let wave = record.missing_limits(self.timer.address.namespace);
                if !wave.is_empty() {
                    return Ok(DecisionStep::ReadMore {
                        pending: FirePending::Admission(record, decision.writes),
                        wave,
                    });
                }
                return Ok(DecisionStep::Done(self.ready(
                    record,
                    ReadyReason::Start,
                    decision.writes,
                )?));
            }
            TimerKind::Backoff if matches!(record.phase, ExecutionPhase::BackingOff(time) if due(time)) =>
            {
                return Ok(DecisionStep::Done(self.ready(
                    record,
                    ReadyReason::Retry,
                    decision.writes,
                )?));
            }
            TimerKind::CompletionFanout if record.phase == ExecutionPhase::Completed => {
                let output =
                    point(rows.next().ok_or(CodecError::Invalid)?)?.ok_or(CodecError::Invalid)?;
                let completion = super::subscribers::Completion::new(
                    &Frame::from_bytes(output)?,
                    &record,
                    self.timer.address.namespace,
                    self.now,
                    record.retain_until.ok_or(CodecError::Invalid)?,
                )?;
                let mut wave = vec![];
                let subscribers = super::subscribers::Subscribers::prepare(
                    self.timer.address,
                    &completion,
                    rows.next().ok_or(CodecError::Invalid)?,
                    &mut wave,
                    &mut decision.writes,
                )?;
                if !wave.is_empty() {
                    return Ok(DecisionStep::ReadMore {
                        pending: FirePending::Completion(subscribers, completion, decision.writes),
                        wave,
                    });
                }
            }
            TimerKind::Sleep => {
                decision.value = crate::notification_effects::notify_local(
                    self.timer.address,
                    Some(record),
                    Frame::timer_fired(self.timer.index)?,
                    self.local.map(|node| (node, self.now)),
                    &mut decision.writes,
                )?;
            }
            _ => {}
        }
        Ok(DecisionStep::Done(decision))
    }
    fn decide_after(
        &self,
        pending: Self::Pending,
        observed: WaveObservation,
    ) -> Result<Decision<Self::Output>, ExecutionError> {
        let (mut record, writes) = match pending {
            FirePending::Retention(record, waits, mut writes) => {
                self.cleanup.as_ref().ok_or(CodecError::Invalid)?.finish(
                    self.timer.address,
                    record,
                    waits,
                    observed,
                    self.now,
                    &mut writes,
                )?;
                return Ok(Decision {
                    value: None,
                    writes,
                });
            }
            FirePending::Promise(page, mut writes) => {
                page.waiters.finish(
                    &page.value.0,
                    &mut observed.0.into_iter(),
                    &mut None,
                    &mut writes,
                )?;
                return Ok(Decision {
                    value: None,
                    writes,
                });
            }
            FirePending::Completion(subscribers, completion, mut writes) => {
                subscribers.finish(
                    &completion.result,
                    &mut observed.0.into_iter(),
                    &mut None,
                    &mut writes,
                )?;
                return Ok(Decision {
                    value: None,
                    writes,
                });
            }
            FirePending::Admission(record, writes) => (record, writes),
            FirePending::Handover(candidates, mut writes) => {
                let release = self.release.as_ref().ok_or(CodecError::Invalid)?;
                if self.timer.kind == TimerKind::LimitAdmission {
                    release.admit_waiters(candidates, observed, &self.timer, &mut writes)?;
                } else {
                    release.finish(candidates, observed, &mut writes)?;
                }
                return Ok(Decision {
                    value: None,
                    writes,
                });
            }
        };
        let mut transition = Transition::create(
            self.timer.address.namespace,
            PendingId::Known(self.timer.address.id),
            record.random_seed,
        );
        transition.writes = writes;
        transition.admit(&mut record, &mut observed.0.into_iter())?;
        let mut writes = transition.writes;
        if record.phase == ExecutionPhase::Ready {
            return self.ready(record, ReadyReason::Start, writes);
        }
        writes.push(ExecutionWrite::Put(
            self.timer.address.key(ExecutionPart::Record),
            record.encode(),
        ));
        Ok(Decision {
            value: None,
            writes,
        })
    }
}
