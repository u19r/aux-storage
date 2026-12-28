//! Promise waits and invocation attaches share the caller's command
//! transaction.
use bytes::{BufMut, Bytes, BytesMut};
use storage_types::{ReadProtection::Conflict, TimestampMillis};

use super::{ControlOutcome, decision_attempt::point, subscribers::Subscribers};
use crate::{
    codec::{self, Record},
    constants::NOTIFY_FANOUT_LIMIT,
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, PendingId},
    execution_port::{
        ExecutionKey as Key, ExecutionPart, ExecutionRead, ExecutionWrite, ExecutionWrites,
        WaveObservation,
    },
    execution_record::{ExecutionPhase, ExecutionRecord},
    execution_transition::{TimerKind, Transition},
    limiter::{LimitKey, ObjectAddress, StateAccess},
    namespace::NamespaceId,
    notification_effects::notify,
    wire::{AttachCommand, Failure, Frame, PromiseCommand, PromiseOperation},
};

pub(crate) enum Command {
    Promise(ObjectAddress, PromiseCommand, TimestampMillis),
    Attach(AttachCommand),
}

#[derive(Clone)]
pub(super) struct PromiseKey(pub ObjectAddress, pub String);
impl Record for PromiseKey {
    fn encode_fields(&self, out: &mut BytesMut) {
        LimitKey::Object(self.0.clone()).encode_fields(out);
        codec::put_bytes(out, self.1.as_bytes());
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let LimitKey::Object(address) = LimitKey::decode_fields(input)? else {
            return Err(CodecError::Invalid);
        };
        Ok(Self(address, codec::text(input)?))
    }
}

pub(super) struct PromiseRecord(pub Result<Bytes, Failure>);
impl Record for PromiseRecord {
    fn encode_fields(&self, out: &mut BytesMut) {
        match &self.0 {
            Ok(value) => {
                out.put_u8(0);
                codec::put_bytes(out, value);
            }
            Err(failure) => {
                out.put_u8(1);
                out.put_u32(failure.code);
                codec::put_bytes(out, failure.message.as_bytes());
                out.put_u32(failure.metadata.len() as u32);
                for (key, value) in &failure.metadata {
                    codec::put_bytes(out, key.as_bytes());
                    codec::put_bytes(out, value.as_bytes());
                }
            }
        }
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self(if codec::flag(input)? {
            Err(Failure {
                code: codec::number(input)?,
                message: codec::text(input)?,
                metadata: (0..codec::number(input)?)
                    .map(|_| Ok((codec::text(input)?, codec::text(input)?)))
                    .collect::<Result<_, CodecError>>()?,
            })
        } else {
            Ok(Bytes::copy_from_slice(codec::bytes(input)?))
        }))
    }
}

pub(super) type CommandResult = (Option<Frame>, Option<(PromisePage, Vec<ExecutionRead>)>);

pub(super) enum PromiseSource<'a> {
    Command(ExecutionAddress, u64, u32),
    Continuation(&'a super::timer_fire::DueTimer),
}

pub(super) struct PromisePage {
    pub waiters: Subscribers,
    pub value: PromiseRecord,
}

impl PromiseKey {
    pub fn reads(&self) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(Key::Promise(self.0.clone(), self.1.clone()), Conflict),
            ExecutionRead::PromiseWaiters(self.0.clone(), self.1.clone(), Conflict),
            ExecutionRead::Record(Key::PromiseFanoutCount(self.0.clone()), Conflict),
        ]
    }

    pub fn page(
        &self,
        origin: PromiseSource<'_>,
        now: TimestampMillis,
        value: PromiseRecord,
        count: u64,
        rows: Vec<Bytes>,
        writes: &mut ExecutionWrites,
    ) -> Result<(PromisePage, Vec<ExecutionRead>), ExecutionError> {
        let (source, generation, index, first_page) = match origin {
            PromiseSource::Command(address, generation, id) => (address, generation, id, true),
            PromiseSource::Continuation(timer) => {
                (timer.address, timer.generation, timer.index, false)
            }
        };
        let mut wave = Vec::new();
        let (waiters, more) =
            Subscribers::promise(source, self.clone(), &value.0, rows, &mut wave)?;
        let count = match (first_page, more) {
            (true, true) => count.checked_add(1).ok_or(CodecError::Invalid)?,
            (false, false) => count.checked_sub(1).ok_or(CodecError::Invalid)?,
            _ => count,
        };
        if first_page == more {
            let key = Key::PromiseFanoutCount(self.0.clone());
            writes.push(if count == 0 {
                ExecutionWrite::Delete(key)
            } else {
                ExecutionWrite::Put(key, Bytes::copy_from_slice(&count.to_be_bytes()))
            });
        }
        if more {
            let mut transition =
                Transition::create(source.namespace, PendingId::Known(source.id), generation);
            transition.put_timer_value(now, TimerKind::PromiseFanout, index, now, self.encode());
            writes.extend(transition.writes);
        }
        Ok((PromisePage { waiters, value }, wave))
    }
}

/// What a workflow's retention timer or purge must settle before its records
/// can go. The timer value carries it so the first wave can read the object.
pub(super) struct WorkflowCleanup {
    object: ObjectAddress,
    /// The run owns the object's state and promises. A shared handler owns
    /// only its own records.
    run: bool,
}

impl Record for WorkflowCleanup {
    fn encode_fields(&self, out: &mut BytesMut) {
        out.put_u8(u8::from(self.run));
        LimitKey::Object(self.object.clone()).encode_fields(out);
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let run = codec::flag(input)?;
        let LimitKey::Object(object) = LimitKey::decode_fields(input)? else {
            return Err(CodecError::Invalid);
        };
        Ok(Self { object, run })
    }
}

impl WorkflowCleanup {
    pub fn new(record: &ExecutionRecord, namespace: NamespaceId) -> Option<Self> {
        let StateAccess::Workflow { run, .. } = record.target.access else {
            return None;
        };
        Some(Self {
            object: record.target.object(namespace)?,
            run,
        })
    }

    pub fn reads(&self) -> Vec<ExecutionRead> {
        let mut reads = vec![ExecutionRead::Record(
            Key::PromiseFanoutCount(self.object.clone()),
            Conflict,
        )];
        if self.run {
            reads.push(ExecutionRead::ObjectWaiters(self.object.clone()));
        }
        reads
    }

    /// Returns nothing while a completed promise still has pages to deliver.
    /// Otherwise every remaining waiter is on an unresolved promise.
    pub fn prepare(
        &self,
        rows: &mut impl Iterator<Item = Vec<Bytes>>,
    ) -> Result<Option<(AbandonedWaits, Vec<ExecutionRead>)>, ExecutionError> {
        let count = fanout_count(rows.next().ok_or(CodecError::Invalid)?)?;
        let waiters = if self.run {
            rows.next().ok_or(CodecError::Invalid)?
        } else {
            vec![]
        };
        if count != 0 {
            return Ok(None);
        }
        let more = waiters.len() > NOTIFY_FANOUT_LIMIT;
        let mut targets = Vec::new();
        let mut waits = Vec::with_capacity(waiters.len().min(NOTIFY_FANOUT_LIMIT));
        for row in waiters.into_iter().take(NOTIFY_FANOUT_LIMIT) {
            let row = &mut row.as_ref();
            let caller = ExecutionId::from_bytes(codec::fixed(row)?);
            let completion_id = codec::number(row)?;
            let generation = u64::from_be_bytes(codec::fixed(row)?);
            let promise = std::str::from_utf8(row)
                .map_err(|_| CodecError::Invalid)?
                .to_owned();
            let target = targets
                .iter()
                .position(|target| *target == caller)
                .unwrap_or_else(|| {
                    targets.push(caller);
                    targets.len() - 1
                });
            waits.push(AbandonedWait {
                target,
                completion_id,
                generation,
                promise,
            });
        }
        let namespace = self.object.namespace;
        let wave = targets
            .iter()
            .map(|id| {
                let target = ExecutionAddress { namespace, id: *id };
                ExecutionRead::Record(target.key(ExecutionPart::Record), Conflict)
            })
            .collect();
        Ok(Some((
            AbandonedWaits {
                targets,
                waits,
                more,
            },
            wave,
        )))
    }

    /// Fail the waiters, which nothing could wake once their rows are gone.
    /// Clear the workflow after the last page.
    pub fn finish(
        &self,
        address: ExecutionAddress,
        record: ExecutionRecord,
        abandoned: AbandonedWaits,
        rows: WaveObservation,
        now: TimestampMillis,
        writes: &mut ExecutionWrites,
    ) -> Result<ControlOutcome, ExecutionError> {
        let mut records = rows
            .0
            .into_iter()
            .map(|row| {
                point(row)?
                    .map(|row| ExecutionRecord::decode(&row))
                    .transpose()
            })
            .collect::<Result<Vec<_>, CodecError>>()?;
        if records.len() != abandoned.targets.len() {
            return Err(CodecError::Invalid.into());
        }
        for wait in abandoned.waits {
            let caller = abandoned.targets[wait.target];
            let target = ExecutionAddress {
                id: caller,
                ..address
            };
            notify(
                target,
                records[wait.target]
                    .as_mut()
                    .filter(|record| record.random_seed == wait.generation),
                Frame::promise_value(
                    wait.completion_id,
                    Err(Failure::new(410, "workflow was removed")),
                )?,
                writes,
            )?;
            writes.push(ExecutionWrite::Delete(Key::PromiseWaiter(
                self.object.clone(),
                wait.promise,
                caller,
                wait.completion_id,
            )));
        }
        if abandoned.more {
            self.defer(address, record, now, now, writes);
            return Ok(ControlOutcome::Accepted);
        }
        record.clear(address, writes)?;
        Ok(ControlOutcome::Done)
    }

    pub fn defer(
        &self,
        address: ExecutionAddress,
        mut record: ExecutionRecord,
        due: TimestampMillis,
        now: TimestampMillis,
        writes: &mut ExecutionWrites,
    ) {
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            record.random_seed,
        );
        record.retain_until = Some(due);
        transition.put(ExecutionPart::Record, record.encode());
        transition.put_timer_value(due, TimerKind::Retention, 0, now, self.encode());
        writes.extend(transition.writes);
    }
}

struct AbandonedWait {
    /// Index of the caller in `AbandonedWaits::targets`.
    target: usize,
    completion_id: u32,
    generation: u64,
    promise: String,
}

pub(crate) struct AbandonedWaits {
    targets: Vec<ExecutionId>,
    waits: Vec<AbandonedWait>,
    more: bool,
}

impl Command {
    pub fn reads(&self, source: ExecutionAddress) -> Vec<ExecutionRead> {
        match self {
            Self::Promise(object, cmd, _) => {
                let key = PromiseKey(object.clone(), cmd.key.clone());
                if matches!(cmd.operation, PromiseOperation::Complete(_)) {
                    key.reads()
                } else {
                    vec![ExecutionRead::Record(Key::Promise(key.0, key.1), Conflict)]
                }
            }
            Self::Attach(cmd) => {
                let target = ExecutionAddress {
                    id: cmd.target,
                    ..source
                };
                [ExecutionPart::Record, ExecutionPart::Output]
                    .map(|part| ExecutionRead::Record(target.key(part), Conflict))
                    .into()
            }
        }
    }

    pub(super) fn decide(
        &self,
        source: ExecutionAddress,
        generation: u64,
        observed: WaveObservation,
        writes: &mut ExecutionWrites,
    ) -> Result<CommandResult, ExecutionError> {
        let mut rows = observed.0.into_iter();
        let stored = point(rows.next().ok_or(CodecError::Invalid)?)?;
        let response = match self {
            Self::Attach(cmd) => {
                let id = cmd.completion_id;
                let target = ExecutionAddress {
                    id: cmd.target,
                    ..source
                };
                let record = stored
                    .map(|row| ExecutionRecord::decode(&row))
                    .transpose()?;
                let result = match record {
                    None => Some(Err(Failure::new(404, "invocation not found"))),
                    Some(record) if record.phase == ExecutionPhase::Completed => {
                        let bytes = point(rows.next().ok_or(CodecError::Invalid)?)?
                            .ok_or(CodecError::Invalid)?;
                        Some(super::subscribers::output(
                            &Frame::from_bytes(bytes)?,
                            record.output_version(),
                        )?)
                    }
                    _ => None,
                };
                if cmd.wait {
                    if let Some(result) = result {
                        Some(Frame::attached(id, result)?)
                    } else {
                        writes.push(ExecutionWrite::Put(
                            Key::Subscriber(target, source.id, id),
                            Bytes::from([&[1][..], &generation.to_be_bytes()].concat()),
                        ));
                        None
                    }
                } else {
                    Some(Frame::execution_output(id, result)?)
                }
            }
            Self::Promise(object, cmd, now) => {
                let id = cmd.completion_id;
                let value = stored
                    .map(|v| PromiseRecord::decode(&v))
                    .transpose()?
                    .map(|p| p.0);
                match (&cmd.operation, value) {
                    (PromiseOperation::Get, Some(value)) => Some(Frame::promise_value(id, value)?),
                    (PromiseOperation::Get, None) => {
                        writes.push(ExecutionWrite::Put(
                            Key::PromiseWaiter(object.clone(), cmd.key.clone(), source.id, id),
                            Bytes::copy_from_slice(&generation.to_be_bytes()),
                        ));
                        None
                    }
                    (PromiseOperation::Peek, value) => Some(Frame::promise_peek(id, value)?),
                    (PromiseOperation::Complete(_), Some(_)) => Some(Frame::promise_completed(
                        id,
                        Err(Failure::new(409, "promise already completed")),
                    )?),
                    (PromiseOperation::Complete(result), None) => {
                        let key = PromiseKey(object.clone(), cmd.key.clone());
                        let value = PromiseRecord(result.clone());
                        writes.push(ExecutionWrite::Put(
                            Key::Promise(object.clone(), cmd.key.clone()),
                            value.encode(),
                        ));
                        let waiters = rows.next().ok_or(CodecError::Invalid)?;
                        let count = fanout_count(rows.next().ok_or(CodecError::Invalid)?)?;
                        let response = Frame::promise_completed(id, Ok(()))?;
                        if !waiters.is_empty() {
                            return Ok((
                                Some(response),
                                Some(key.page(
                                    PromiseSource::Command(source, generation, id),
                                    *now,
                                    value,
                                    count,
                                    waiters,
                                    writes,
                                )?),
                            ));
                        }
                        Some(response)
                    }
                }
            }
        };
        Ok((response, None))
    }
}

/// Missing counts represent objects without unfinished promise pages.
pub(super) fn fanout_count(rows: Vec<Bytes>) -> Result<u64, ExecutionError> {
    match point(rows)? {
        None => Ok(0),
        Some(bytes) => Ok(u64::from_be_bytes(
            bytes.as_ref().try_into().map_err(|_| CodecError::Invalid)?,
        )),
    }
}
