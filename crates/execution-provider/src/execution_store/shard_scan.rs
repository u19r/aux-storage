use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use storage_types::{
    AttemptPlan, AttemptTry,
    ReadProtection::{Conflict, Snapshot},
    ReadVersion, ReadVersionPolicy, TimestampMillis,
};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
};
use crate::{
    codec::Record,
    constants::{CLAIM_CONCURRENCY, HINT_PAGE, OWNER_WRITE, TIMER_HORIZON_MS, TIMER_SCAN_LIMIT},
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, Shard},
    execution_port::{ExecutionKey, ExecutionPort, ExecutionRead, ExecutionWrite, WaveObservation},
    namespace::NamespaceId,
    shard_rows::ReadyEntry,
};

pub struct ShardScan {
    pub ready: Vec<(ExecutionAddress, [u8; 12], crate::shard_rows::ReadyRoute)>,
    pub timers: Vec<super::DueTimer>,
    pub after: Option<NamespaceId>,
    pub version: Option<ReadVersion>,
    pub idle: Option<NamespaceId>,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn scan_shard(
        &self,
        shard: Shard,
        after: Option<NamespaceId>,
        capacity: usize,
        now: TimestampMillis,
    ) -> Result<ShardScan, ExecutionError> {
        let (hints, commit) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                vec![ExecutionRead::Hints { shard, after }],
            )
            .await?;
        let [hints] = hints.groups()?;
        let namespaces: Vec<_> = hints
            .into_iter()
            .map(|row| {
                Ok(NamespaceId(u32::from_be_bytes(
                    row.as_ref().try_into().map_err(|_| CodecError::Invalid)?,
                )))
            })
            .collect::<Result<_, CodecError>>()?;
        // Visit one namespace at a time so a busy namespace cannot consume the
        // capacity of every later namespace or cause their rows to be
        // discarded.
        let after = if namespaces.len() > 1 || namespaces.len() == HINT_PAGE as usize {
            namespaces.first().copied()
        } else {
            None
        };
        let capacity = capacity.min(CLAIM_CONCURRENCY);
        let mut result = ShardScan {
            ready: vec![],
            timers: vec![],
            after,
            version: commit.read_version,
            idle: None,
        };
        let policy = commit
            .read_version
            .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned);
        let limit = u32::try_from(capacity).unwrap_or(u32::MAX);
        let through_ms = (now + TIMER_HORIZON_MS).timestamp_millis().max(0) as u64;
        let Some(namespace) = namespaces.first().copied() else {
            return Ok(result);
        };
        let mut wave = vec![ExecutionRead::Record(
            ExecutionKey::Namespace(namespace),
            Snapshot,
        )];
        if limit > 0 {
            wave.push(ExecutionRead::Ready {
                namespace,
                shard,
                limit,
                protection: Snapshot,
            });
        }
        // Even at saturation one due timer can move a sleeper to Ready.
        let timer_limit = limit.clamp(1, TIMER_SCAN_LIMIT);
        wave.push(ExecutionRead::Timers {
            namespace,
            shard,
            through_ms,
            limit: timer_limit,
            protection: Snapshot,
        });
        let (observed, _) = self.read_at(policy, wave).await?;
        if observed.0.len() != 2 + usize::from(limit > 0) {
            return Err(CodecError::Invalid.into());
        }
        let mut groups = observed.0.into_iter();
        match super::namespaces::active(groups.next().ok_or(CodecError::Invalid)?) {
            Ok(_) => {}
            Err(ExecutionError::NamespaceNotFound) => return Ok(result),
            Err(error) => return Err(error),
        }
        let ready = if limit == 0 {
            Vec::new()
        } else {
            groups.next().ok_or(CodecError::Invalid)?
        };
        let timers = groups.next().ok_or(CodecError::Invalid)?;
        if ready.is_empty() && timers.is_empty() && capacity > 0 {
            result.idle = Some(namespace);
        }
        for row in ready {
            if result.ready.len() >= capacity {
                break;
            }
            let stamp = row
                .get(..12)
                .ok_or(CodecError::Invalid)?
                .try_into()
                .map_err(|_| CodecError::Invalid)?;
            let entry = ReadyEntry::decode(&row[12..])?;
            let id = entry.execution_id(stamp);
            result.ready.push((
                ExecutionAddress { namespace, id },
                stamp,
                entry.route.ok_or(CodecError::Invalid)?,
            ));
        }
        for row in timers {
            if result.timers.len() >= TIMER_SCAN_LIMIT as usize {
                break;
            }
            let header = row.get(..45).ok_or(CodecError::Invalid)?;
            let due_ms =
                u64::from_be_bytes(header[..8].try_into().map_err(|_| CodecError::Invalid)?);
            let id =
                ExecutionId::from_bytes(header[8..32].try_into().map_err(|_| CodecError::Invalid)?);
            let index =
                u32::from_be_bytes(header[33..37].try_into().map_err(|_| CodecError::Invalid)?);
            let generation =
                u64::from_be_bytes(header[37..45].try_into().map_err(|_| CodecError::Invalid)?);
            result.timers.push(super::DueTimer {
                address: ExecutionAddress { namespace, id },
                due_ms,
                kind: crate::execution_transition::TimerKind::try_from(header[32])?,
                index,
                generation,
                value: row.slice(45..),
            });
        }
        Ok(result)
    }

    pub async fn retire_idle_hint(
        &self,
        shard: Shard,
        idle: Option<NamespaceId>,
    ) -> Result<(), ExecutionError> {
        let Some(namespace) = idle else { return Ok(()) };
        self.commit_plan(Arc::new(Retire { shard, namespace }))
            .await?;
        Ok(())
    }

    pub async fn acquire_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<bool, ExecutionError> {
        self.commit_plan(Arc::new(Lease {
            shard,
            node,
            now: Some(now),
        }))
        .await
        .map(|(value, _)| value)
    }

    pub async fn release_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
    ) -> Result<(), ExecutionError> {
        self.commit_plan(Arc::new(Lease {
            shard,
            node,
            now: None,
        }))
        .await
        .map(|_| ())
    }
}

struct Retire {
    shard: Shard,
    namespace: NamespaceId,
}
impl DecisionPlan for Retire {
    type Output = ();
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;
    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(ExecutionKey::WorkHint(self.namespace, self.shard), Conflict),
            ExecutionRead::Ready {
                namespace: self.namespace,
                shard: self.shard,
                limit: 1,
                protection: Conflict,
            },
            ExecutionRead::Timers {
                namespace: self.namespace,
                shard: self.shard,
                through_ms: u64::MAX,
                limit: 1,
                protection: Conflict,
            },
        ]
    }
    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<(), Infallible>, ExecutionError> {
        let [_, ready, timers] = observed.groups()?;
        let writes = if ready.is_empty() && timers.is_empty() {
            vec![ExecutionWrite::Delete(ExecutionKey::WorkHint(
                self.namespace,
                self.shard,
            ))]
        } else {
            vec![]
        };
        Ok(DecisionStep::Done(Decision { value: (), writes }))
    }
}

struct Lease {
    shard: Shard,
    node: NodeIncarnation,
    now: Option<TimestampMillis>,
}
impl DecisionPlan for Lease {
    type Output = bool;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;
    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![ExecutionRead::Record(
            ExecutionKey::ShardLease(self.shard),
            Conflict,
        )]
    }
    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<bool, Infallible>, ExecutionError> {
        let [rows] = observed.groups()?;
        let current = point(rows)?;
        let mut epoch = 0u64;
        let mut own = false;
        let mut expiry = i64::MIN;
        if let Some(row) = current {
            if row.len() != 26 {
                return Err(CodecError::Invalid.into());
            }
            own = row[..10] == self.node.0;
            epoch = u64::from_be_bytes(row[10..18].try_into().map_err(|_| CodecError::Invalid)?);
            expiry = i64::from_be_bytes(row[18..26].try_into().map_err(|_| CodecError::Invalid)?);
        }
        let key = ExecutionKey::ShardLease(self.shard);
        let mut writes = vec![];
        let acquired = if let Some(now) = self.now {
            if own || expiry <= now.timestamp_millis() {
                if !own || expiry <= now.timestamp_millis() {
                    epoch = epoch.checked_add(1).ok_or(CodecError::Invalid)?;
                }
                let mut row = Vec::with_capacity(26);
                row.extend_from_slice(&self.node.0);
                row.extend_from_slice(&epoch.to_be_bytes());
                row.extend_from_slice(
                    &(now + crate::constants::SHARD_LEASE_TTL_MS)
                        .timestamp_millis()
                        .to_be_bytes(),
                );
                writes.push(ExecutionWrite::Put(key, Bytes::from(row)));
                true
            } else {
                false
            }
        } else {
            if own {
                let mut row = self.node.0.to_vec();
                row.extend_from_slice(&epoch.to_be_bytes());
                row.extend_from_slice(&i64::MIN.to_be_bytes());
                writes.push(ExecutionWrite::Put(key, Bytes::from(row)));
            }
            false
        };
        Ok(DecisionStep::Done(Decision {
            value: acquired,
            writes,
        }))
    }
}
