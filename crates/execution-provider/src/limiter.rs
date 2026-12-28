//! Object identity and ordered access to exclusive handlers.
use crate::{namespace::NamespaceId, service_definition::ServiceName};

#[derive(Clone, PartialEq, Eq)]
pub struct ObjectAddress {
    pub namespace: NamespaceId,
    pub scope: Option<String>,
    pub service: ServiceName,
    pub key: String,
}

#[derive(Clone, PartialEq, Eq)]
pub enum LimitKey {
    Object(ObjectAddress),
    Rule(NamespaceId, String),
}

use bytes::{BufMut, Bytes, BytesMut};

use crate::{
    codec::{self, Record},
    errors::CodecError,
    execution_id::PendingId,
    execution_port::{ExecutionKey, ExecutionWrite, ExecutionWrites},
    execution_record::{ExecutionPhase, ExecutionTarget},
    execution_transition::PhaseEvent,
    shard_rows::{ReadyEntry, ReadyReason},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StateAccess {
    Stateless,
    Exclusive { lazy: bool },
    Shared { lazy: bool },
    Workflow { run: bool, lazy: bool },
}

impl StateAccess {
    pub fn eager(self) -> bool {
        matches!(
            self,
            Self::Exclusive { lazy: false }
                | Self::Shared { lazy: false }
                | Self::Workflow { lazy: false, .. }
        )
    }
    pub(crate) fn encode(self, out: &mut BytesMut) {
        out.put_u8(match self {
            Self::Stateless => 0,
            Self::Exclusive { lazy } => 1 + u8::from(lazy),
            Self::Shared { lazy } => 3 + u8::from(lazy),
            Self::Workflow { run, lazy } => 5 + 2 * u8::from(run) + u8::from(lazy),
        });
    }
    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(match codec::byte(input)? {
            0 => Self::Stateless,
            n @ (1 | 2) => Self::Exclusive { lazy: n == 2 },
            n @ (3 | 4) => Self::Shared { lazy: n == 4 },
            n @ 5..=8 => Self::Workflow {
                run: n >= 7,
                lazy: n % 2 == 0,
            },
            _ => return Err(CodecError::Invalid),
        })
    }
}

impl ExecutionTarget {
    pub fn object(&self, namespace: NamespaceId) -> Option<ObjectAddress> {
        Some(ObjectAddress {
            namespace,
            key: self.key.clone()?,
            scope: self.scope.clone(),
            service: self.service.clone(),
        })
    }

    fn exclusive(&self) -> bool {
        matches!(
            self.access,
            StateAccess::Exclusive { .. } | StateAccess::Workflow { run: true, .. }
        ) && self.key.is_some()
    }

    pub(crate) fn limit_count(&self) -> usize {
        usize::from(self.exclusive()) + self.rules.len()
    }

    pub(crate) fn limits(
        &self,
        namespace: NamespaceId,
    ) -> impl Iterator<Item = (LimitKey, u32)> + '_ {
        let object = self.exclusive().then(|| self.object(namespace)).flatten();
        object
            .map(|address| (LimitKey::Object(address), 1))
            .into_iter()
            .chain(
                self.rules
                    .iter()
                    .map(move |rule| (LimitKey::Rule(namespace, rule.path.clone()), rule.capacity)),
            )
    }
}

impl LimitKey {
    pub fn namespace(&self) -> NamespaceId {
        match self {
            Self::Object(address) => address.namespace,
            Self::Rule(namespace, _) => *namespace,
        }
    }
}

use crate::{execution_port::ExecutionRead, execution_record::ExecutionRecord};

impl ExecutionRecord {
    pub(crate) fn missing_limits(&self, namespace: NamespaceId) -> Vec<ExecutionRead> {
        self.target
            .limits(namespace)
            .skip(usize::from(self.held))
            .map(|(key, _)| {
                ExecutionRead::Record(
                    ExecutionKey::Limiter(key),
                    storage_types::ReadProtection::Conflict,
                )
            })
            .collect()
    }
    pub(crate) fn waiting_key(&self, namespace: NamespaceId) -> Option<LimitKey> {
        self.target
            .limits(namespace)
            .nth(usize::from(self.held))
            .map(|(key, _)| key)
    }
}

pub(crate) struct LimiterRecord {
    pub(crate) held: u32,
    pub(crate) capacity: u32,
    pub(crate) admitting_waiters: bool,
}

impl Record for LimiterRecord {
    fn encode_fields(&self, out: &mut BytesMut) {
        out.put_u32(self.held);
        out.put_u32(self.capacity);
        out.put_u8(u8::from(self.admitting_waiters));
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let record = Self {
            held: codec::number(input)?,
            capacity: codec::number(input)?,
            admitting_waiters: match codec::byte(input)? {
                0 => false,
                1 => true,
                _ => return Err(CodecError::Invalid),
            },
        };
        if (record.held == 0 && !record.admitting_waiters) || record.capacity == 0 {
            return Err(CodecError::Invalid);
        }
        Ok(record)
    }
}

pub(crate) fn admit(
    record: &mut ExecutionRecord,
    namespace: NamespaceId,
    id: PendingId,
    rows: &mut impl Iterator<Item = Vec<Bytes>>,
    writes: &mut ExecutionWrites,
    is_new_start: bool,
) -> Result<PhaseEvent, CodecError> {
    for (key, capacity) in record
        .target
        .limits(namespace)
        .skip(usize::from(record.held))
    {
        let mut row = rows.next().ok_or(CodecError::Invalid)?;
        if row.len() > 1 || capacity == 0 {
            return Err(CodecError::Invalid);
        }
        let current = row.pop();
        let mut limit = match current {
            Some(bytes) => LimiterRecord::decode(&bytes)?,
            None => LimiterRecord {
                capacity,
                held: 0,
                admitting_waiters: false,
            },
        };
        let resized = is_new_start && limit.capacity != capacity;
        if resized {
            if capacity > limit.capacity && !limit.admitting_waiters {
                limit.admitting_waiters = true;
                let mut timer = crate::execution_transition::Transition::create(
                    namespace,
                    id,
                    record.random_seed,
                );
                timer.put_timer_value(
                    record.last_stored_at,
                    crate::execution_transition::TimerKind::LimitAdmission,
                    0,
                    record.last_stored_at,
                    key.encode(),
                );
                writes.extend(timer.writes);
            }
            limit.capacity = capacity;
        }
        if limit.held >= limit.capacity || limit.admitting_waiters {
            // An admission page can stop short of the queue's end, and its
            // range read does not conflict with a later append. Rewrite the
            // limiter that page reads so it cannot miss this waiter.
            if resized || limit.admitting_waiters {
                writes.push(ExecutionWrite::Put(
                    ExecutionKey::Limiter(key.clone()),
                    limit.encode(),
                ));
            }
            if let PendingId::Known(known) = id {
                writes.push(ExecutionWrite::Put(
                    crate::execution_port::ExecutionKey::Invocation(
                        namespace,
                        PendingId::Known(known),
                        crate::execution_port::ExecutionPart::WaitingStamp,
                    ),
                    Bytes::from_static(&[0; 12]),
                ));
            }
            let waiting = ReadyEntry {
                id,
                generation: record.random_seed,
                route: None,
                reason: ReadyReason::Start,
            };
            writes.push(ExecutionWrite::Put(
                ExecutionKey::Waiting(key, None),
                waiting.encode(),
            ));
            return Ok(PhaseEvent::Queue);
        }
        limit.held += 1;
        writes.push(ExecutionWrite::Put(
            ExecutionKey::Limiter(key),
            limit.encode(),
        ));
        record.held += 1;
    }
    Ok(PhaseEvent::Ready)
}

#[derive(Default)]
pub struct InitialState {
    pub values: Vec<(Bytes, Bytes)>,
    pub partial: bool,
}

impl InitialState {
    pub(crate) fn from_rows(mut rows: Vec<Bytes>) -> Result<Self, CodecError> {
        let partial = !rows.len().is_multiple_of(2);
        if partial && !rows.pop().ok_or(CodecError::Invalid)?.is_empty() {
            return Err(CodecError::Invalid);
        }
        let mut values = Vec::with_capacity(rows.len() / 2);
        let mut rows = rows.into_iter();
        while let Some(name) = rows.next() {
            values.push((name, rows.next().ok_or(CodecError::Invalid)?));
        }
        Ok(Self { values, partial })
    }
}

pub(crate) enum ReleaseDecision {
    HandOver(usize),
    Drain(usize, Bytes),
    Continue,
    Free(Option<Bytes>),
}

pub(crate) fn decide_release(
    key: &LimitKey,
    current: Option<Bytes>,
    candidates: &[Option<crate::execution_record::ExecutionRecord>],
) -> Result<ReleaseDecision, CodecError> {
    let limit = LimiterRecord::decode(&current.ok_or(CodecError::Invalid)?)?;
    for (index, candidate) in candidates.iter().enumerate() {
        if let Some(record) = candidate
            && record.phase == ExecutionPhase::Queued
            && record.waiting_key(key.namespace()).as_ref() == Some(key)
        {
            if limit.held > limit.capacity {
                return Ok(ReleaseDecision::Drain(
                    index,
                    LimiterRecord {
                        held: limit.held - 1,
                        ..limit
                    }
                    .encode(),
                ));
            }
            return Ok(ReleaseDecision::HandOver(index));
        }
    }
    if candidates.len() == crate::constants::HANDOVER_SCAN as usize {
        return Ok(ReleaseDecision::Continue);
    }
    Ok(ReleaseDecision::Free(
        (limit.held > 1 || limit.admitting_waiters).then(|| {
            LimiterRecord {
                held: limit.held - 1,
                capacity: limit.capacity,
                admitting_waiters: limit.admitting_waiters,
            }
            .encode()
        }),
    ))
}

impl Record for LimitKey {
    fn encode_fields(&self, out: &mut BytesMut) {
        let object = match self {
            Self::Object(object) => {
                out.put_u8(0);
                object
            }
            Self::Rule(namespace, path) => {
                out.put_u8(1);
                out.put_u32(namespace.0);
                codec::put_bytes(out, path.as_bytes());
                return;
            }
        };
        out.put_u32(object.namespace.0);
        codec::put_optional(out, object.scope.as_deref(), |out, value| {
            codec::put_bytes(out, value.as_bytes())
        });
        codec::put_bytes(out, object.service.as_str().as_bytes());
        codec::put_bytes(out, object.key.as_bytes());
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        match codec::byte(input)? {
            1 => {
                return Ok(Self::Rule(
                    NamespaceId(codec::number(input)?),
                    codec::text(input)?,
                ));
            }
            0 => (),
            _ => return Err(CodecError::Invalid),
        }
        Ok(Self::Object(ObjectAddress {
            namespace: NamespaceId(codec::number(input)?),
            scope: codec::optional(input, codec::text)?,
            service: ServiceName::parse(codec::text(input)?).map_err(|_| CodecError::Invalid)?,
            key: codec::text(input)?,
        }))
    }
}
