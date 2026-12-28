use bytes::Bytes;
use storage_types::{ReadProtection::Conflict, TimestampMillis};

use super::decision_attempt::point;
use crate::{
    codec::Record,
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{NodeIncarnation, PendingId},
    execution_port::{
        ExecutionKey, ExecutionPart, ExecutionRead, ExecutionWrite, ExecutionWrites,
        WaveObservation,
    },
    execution_record::{EndpointPin, ExecutionFence, ExecutionRecord},
    execution_transition::{TimerKind, Transition},
    limiter::{LimitKey, ReleaseDecision, decide_release},
    service_definition::ServiceRecord,
    shard_rows::{ReadyEntry, ReadyReason},
};

pub struct Takeover {
    pub(crate) record: std::sync::Arc<ExecutionRecord>,
    pub(crate) inbound: Option<Vec<Bytes>>,
    pub(crate) journal: Vec<crate::wire::Frame>,
    pub(crate) fence: ExecutionFence,
    pub inactivity: Option<std::time::Duration>,
    pub abort: std::time::Duration,
    pub retry: (
        Option<crate::service_definition::RetryPolicy>,
        Option<crate::service_definition::RetryPolicy>,
    ),
}

impl Takeover {
    pub(crate) fn local(
        address: ExecutionAddress,
        mut record: ExecutionRecord,
        node: NodeIncarnation,
        now: TimestampMillis,
        writes: &mut ExecutionWrites,
    ) -> Result<Self, ExecutionError> {
        let pin = record.pin.ok_or(ExecutionError::JournalMismatch)?;
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            record.random_seed,
        );
        let marker = transition.become_running(&mut record, node, pin, now);
        transition.put(ExecutionPart::Record, record.encode());
        writes.extend(transition.writes);
        Ok(Self {
            fence: ExecutionFence {
                generation: record.random_seed,
                address,
                node,
                marker,
                version: None,
            },
            record: record.into(),
            journal: vec![],
            inbound: None,
            retry: (None, None),
            inactivity: None,
            abort: std::time::Duration::from_secs(600),
        })
    }

    pub fn load_after_registration(&mut self) {
        self.fence.version = None;
    }
    pub fn address(&self) -> ExecutionAddress {
        self.fence.address()
    }
}

pub(crate) struct Release {
    pub keys: Vec<LimitKey>,
    pub placement: Option<(NodeIncarnation, EndpointPin)>,
    pub now: TimestampMillis,
}

pub(crate) type Candidates = Vec<Queue>;
struct Waiter {
    stamp: [u8; 12],
    address: ExecutionAddress,
    generation: u64,
}
pub(crate) struct Queue {
    limiter: Option<Bytes>,
    heads: Vec<Waiter>,
    service: Option<ServiceRecord>,
}

impl Release {
    pub(crate) fn held(
        record: &ExecutionRecord,
        namespace: crate::namespace::NamespaceId,
        placement: Option<(NodeIncarnation, EndpointPin)>,
        now: TimestampMillis,
    ) -> Option<Self> {
        if record.held == 0 {
            return None;
        }
        let mut keys: Vec<_> = record
            .target
            .limits(namespace)
            .take(usize::from(record.held))
            .map(|(key, _)| key)
            .collect();
        keys.reverse();
        Some(Self {
            keys,
            placement,
            now,
        })
    }

    pub fn reads(&self) -> Vec<ExecutionRead> {
        let mut reads = vec![];
        for key in &self.keys {
            reads.push(ExecutionRead::Record(
                ExecutionKey::Limiter(key.clone()),
                Conflict,
            ));
            reads.push(ExecutionRead::WaitingHead(key.clone()));
            if let LimitKey::Object(object) = key
                && self.placement.is_some()
            {
                reads.push(ExecutionRead::Record(
                    ExecutionKey::Service(object.namespace, object.service.clone()),
                    Conflict,
                ));
            }
        }
        reads
    }

    pub fn prepare(
        &self,
        rows: WaveObservation,
    ) -> Result<(Candidates, Vec<ExecutionRead>), ExecutionError> {
        let mut rows = rows.0.into_iter();
        let mut queues = Vec::new();
        let mut reads = Vec::new();
        for key in &self.keys {
            let limiter = point(rows.next().ok_or(CodecError::Invalid)?)?;
            let mut heads = Vec::new();
            for row in rows.next().ok_or(CodecError::Invalid)? {
                let stamp = row
                    .get(..12)
                    .ok_or(CodecError::Invalid)?
                    .try_into()
                    .map_err(|_| CodecError::Invalid)?;
                let entry = ReadyEntry::decode(&row.slice(12..))?;
                heads.push(Waiter {
                    stamp,
                    address: ExecutionAddress {
                        namespace: key.namespace(),
                        id: entry.execution_id(stamp),
                    },
                    generation: entry.generation,
                });
            }
            let service = if matches!(key, LimitKey::Object(_)) && self.placement.is_some() {
                point(rows.next().ok_or(CodecError::Invalid)?)?
                    .map(|bytes| ServiceRecord::decode(&bytes))
                    .transpose()?
            } else {
                None
            };
            reads.extend(heads.iter().map(|waiter| {
                ExecutionRead::Record(waiter.address.key(ExecutionPart::Record), Conflict)
            }));
            queues.push(Queue {
                limiter,
                heads,
                service,
            });
        }
        Ok((queues, reads))
    }

    pub fn finish(
        &self,
        candidates: Candidates,
        rows: WaveObservation,
        writes: &mut ExecutionWrites,
    ) -> Result<Option<Takeover>, ExecutionError> {
        let mut rows = rows.0.into_iter();
        let mut takeover = None;
        for (key, queue) in self.keys.iter().zip(candidates) {
            let records = WaveObservation(rows.by_ref().take(queue.heads.len()).collect());
            if let Some(next) = self.release_one(key, queue, records, writes)? {
                takeover = Some(next);
            }
        }
        Ok(takeover)
    }

    pub fn admit_waiters(
        &self,
        candidates: Candidates,
        rows: WaveObservation,
        continuation: &super::DueTimer,
        writes: &mut ExecutionWrites,
    ) -> Result<(), ExecutionError> {
        let key = self.keys.first().ok_or(CodecError::Invalid)?;
        let queue = candidates.into_iter().next().ok_or(CodecError::Invalid)?;
        if rows.0.len() != queue.heads.len() {
            return Err(CodecError::Invalid.into());
        }
        let Some(value) = queue.limiter else {
            return Ok(());
        };
        let mut limit = crate::limiter::LimiterRecord::decode(&value)?;
        if !limit.admitting_waiters {
            return Ok(());
        }
        let mut consumed = 0;
        for (Waiter { stamp, address, .. }, row) in queue.heads.iter().zip(rows.0) {
            if limit.held >= limit.capacity {
                break;
            }
            let record = point(row)?
                .map(|value| ExecutionRecord::decode(&value))
                .transpose()?;
            consumed += 1;
            writes.push(ExecutionWrite::Delete(ExecutionKey::Waiting(
                key.clone(),
                Some(*stamp),
            )));
            writes.push(ExecutionWrite::Delete(
                address.key(ExecutionPart::WaitingStamp),
            ));
            if let Some(mut record) = record
                && record.phase == crate::execution_record::ExecutionPhase::Queued
                && record.waiting_key(key.namespace()).as_ref() == Some(key)
            {
                record.held += 1;
                limit.held += 1;
                let mut transition = Transition::create(
                    address.namespace,
                    PendingId::Known(address.id),
                    record.random_seed,
                );
                transition.become_ready(&mut record, ReadyReason::Start);
                transition.put(ExecutionPart::Record, record.encode());
                writes.extend(transition.writes);
            }
        }
        let has_more =
            consumed == crate::constants::HANDOVER_SCAN as usize && limit.held < limit.capacity;
        limit.admitting_waiters = has_more;
        if has_more {
            // Reuse the acknowledged key: replacement is atomic with this page.
            let mut transition = Transition::create(
                continuation.address.namespace,
                PendingId::Known(continuation.address.id),
                continuation.generation,
            );
            transition.put_timer_value(
                storage_types::TimestampMillis::from_timestamp(continuation.due_ms as i64),
                TimerKind::LimitAdmission,
                continuation.index,
                self.now,
                key.encode(),
            );
            writes.extend(transition.writes);
        }
        writes.push(if limit.held == 0 && !has_more {
            ExecutionWrite::Delete(ExecutionKey::Limiter(key.clone()))
        } else {
            ExecutionWrite::Put(ExecutionKey::Limiter(key.clone()), limit.encode())
        });
        Ok(())
    }

    fn release_one(
        &self,
        key: &LimitKey,
        candidates: Queue,
        rows: WaveObservation,
        writes: &mut ExecutionWrites,
    ) -> Result<Option<Takeover>, ExecutionError> {
        let mut records = rows
            .0
            .into_iter()
            .map(|row| {
                point(row)?
                    .map(|bytes| ExecutionRecord::decode(&bytes))
                    .transpose()
            })
            .collect::<Result<Vec<_>, _>>()?;
        if records.len() != candidates.heads.len() {
            return Err(CodecError::Invalid.into());
        }
        let decision = decide_release(key, candidates.limiter, &records)?;
        let consumed = match decision {
            ReleaseDecision::HandOver(index) => index + 1,
            ReleaseDecision::Drain(index, _) => index,
            _ => candidates.heads.len(),
        };
        for Waiter { stamp, address, .. } in candidates.heads.iter().take(consumed) {
            writes.push(ExecutionWrite::Delete(
                address.key(ExecutionPart::WaitingStamp),
            ));
            writes.push(ExecutionWrite::Delete(ExecutionKey::Waiting(
                key.clone(),
                Some(*stamp),
            )));
        }
        match decision {
            ReleaseDecision::Drain(_, value) => {
                writes.push(ExecutionWrite::Put(
                    ExecutionKey::Limiter(key.clone()),
                    value,
                ));
                Ok(None)
            }
            ReleaseDecision::HandOver(index) => {
                let address = candidates.heads[index].address;
                let mut record = records[index].take().ok_or(CodecError::Invalid)?;
                let mut transition = Transition::create(
                    address.namespace,
                    PendingId::Known(address.id),
                    record.random_seed,
                );
                record.held += 1;
                let route = candidates
                    .service
                    .as_ref()
                    .filter(|_| usize::from(record.held) == record.target.limit_count())
                    .filter(|service| {
                        self.placement
                            .is_some_and(|(_, pin)| service.endpoint == pin.endpoint)
                    })
                    .and_then(|service| {
                        service
                            .definition
                            .handlers
                            .iter()
                            .find(|h| h.name == record.target.handler)
                            .map(|handler| (&service.definition.options, &handler.options))
                    });
                let takeover = if let Some((node, pin)) = self.placement.filter(|_| route.is_some())
                {
                    let marker = transition.become_running(&mut record, node, pin, self.now);
                    Some(ExecutionFence {
                        generation: record.random_seed,
                        address,
                        node,
                        marker,
                        version: None,
                    })
                } else {
                    transition.become_ready(&mut record, ReadyReason::Start);
                    None
                };
                transition.put(ExecutionPart::Record, record.encode());
                writes.extend(transition.writes);
                Ok(takeover
                    .zip(route)
                    .map(|(fence, (service, handler))| Takeover {
                        record: record.into(),
                        fence,
                        journal: vec![],
                        inbound: None,
                        retry: (handler.retry.clone(), service.retry.clone()),
                        inactivity: handler.inactivity_timeout.or(service.inactivity_timeout),
                        abort: handler
                            .abort_timeout
                            .or(service.abort_timeout)
                            .unwrap_or(std::time::Duration::from_secs(600)),
                    }))
            }
            ReleaseDecision::Continue => {
                let last = candidates.heads.last().ok_or(CodecError::Invalid)?;
                let mut transition = Transition::create(
                    last.address.namespace,
                    PendingId::Known(last.address.id),
                    last.generation,
                );
                transition.put_timer(self.now, TimerKind::LimitHandover, 0, self.now);
                if let Some(ExecutionWrite::Put(_, value)) = transition.writes.first_mut() {
                    *value = key.encode();
                }
                writes.extend(transition.writes);
                Ok(None)
            }
            ReleaseDecision::Free(value) => {
                let key = ExecutionKey::Limiter(key.clone());
                writes.push(match value {
                    Some(value) => ExecutionWrite::Put(key, value),
                    None => ExecutionWrite::Delete(key),
                });
                Ok(None)
            }
        }
    }
}
