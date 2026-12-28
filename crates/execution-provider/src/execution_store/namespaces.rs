use std::sync::Arc;

use bytes::Bytes;
use storage_types::{
    AttemptPlan, AttemptTry,
    ReadProtection::{Conflict, Snapshot},
    TimestampMillis,
};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
};
use crate::{
    codec::Record,
    constants::{CATALOG_READ, CATALOG_WRITE},
    errors::{CodecError, ExecutionError, InvalidRequest},
    execution_port::{
        ExecutionKey as Key, ExecutionPort, ExecutionRead, ExecutionWrite::Put, WaveObservation,
    },
    namespace::{NamespaceId, NamespaceName, NamespaceRecord},
};

struct Create(NamespaceName);
struct Lookup(NamespaceName);
struct Delete(NamespaceName, TimestampMillis, i64);

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    fn namespace_delete_grace(&self) -> i64 {
        let deadlines = self.port.attempt_deadlines();
        let longest = storage_types::DeadlineClass::ALL
            .into_iter()
            .map(|class| deadlines.budget(class))
            .max()
            .unwrap_or_default();
        i64::try_from(longest.saturating_add(deadlines.commit_grace()).as_millis())
            .unwrap_or(i64::MAX)
            .saturating_add(10_000)
    }

    pub async fn reap_namespaces(&self, now: TimestampMillis) -> Result<(), ExecutionError> {
        let due = u64::try_from(now.timestamp_millis()).unwrap_or(0);
        self.commit_plan(Arc::new(Reap(due))).await.map(|_| ())
    }

    pub async fn create_namespace(
        &self,
        name: NamespaceName,
    ) -> Result<NamespaceId, ExecutionError> {
        self.commit_idempotent(Arc::new(Create(name))).await
    }

    pub async fn lookup_namespace_access(
        &self,
        name: NamespaceName,
    ) -> Result<crate::namespace::NamespaceAccess, ExecutionError> {
        let checked_at = std::time::Instant::now();
        let id = self.lookup_namespace(name).await?;
        Ok(crate::namespace::NamespaceAccess { id, checked_at })
    }

    pub async fn lookup_namespace(
        &self,
        name: NamespaceName,
    ) -> Result<NamespaceId, ExecutionError> {
        self.commit_plan(Arc::new(Lookup(name)))
            .await
            .map(|(id, _)| id)
    }

    pub async fn delete_namespace(&self, name: NamespaceName) -> Result<(), ExecutionError> {
        self.commit_idempotent(Arc::new(Delete(
            name,
            self.port.now(),
            self.namespace_delete_grace(),
        )))
        .await
    }

    /// Repeating a landed plan observes its own result and writes nothing.
    async fn commit_idempotent<D: DecisionPlan>(
        &self,
        plan: Arc<D>,
    ) -> Result<D::Output, ExecutionError> {
        let result = match self.commit_plan(Arc::clone(&plan)).await {
            Err(ExecutionError::UnknownOutcome) => self.commit_plan(plan).await,
            result => result,
        };
        result.map(|(value, _)| value)
    }
}

fn read_id(values: Vec<Bytes>) -> Result<Option<NamespaceId>, CodecError> {
    point(values)?
        .map(|bytes| {
            let id =
                u32::from_be_bytes(bytes.as_ref().try_into().map_err(|_| CodecError::Invalid)?);
            Ok(NamespaceId(id))
        })
        .transpose()
}

pub(super) fn active(values: Vec<Bytes>) -> Result<NamespaceRecord, ExecutionError> {
    let bytes = point(values)?.ok_or(ExecutionError::NamespaceNotFound)?;
    let record = NamespaceRecord::decode(&bytes)?;
    if record.deleting_since.is_some() {
        return Err(ExecutionError::NamespaceNotFound);
    }
    Ok(record)
}

impl DecisionPlan for Create {
    type Output = NamespaceId;
    type Pending = NamespaceId;
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(Key::NamespaceLookup(self.0.clone()), Conflict),
            ExecutionRead::Record(Key::Allocator, Conflict),
        ]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<NamespaceId, NamespaceId>, ExecutionError> {
        let [lookup, allocator] = observed.groups()?;
        if let Some(id) = read_id(lookup)? {
            return Ok(DecisionStep::ReadMore {
                pending: id,
                wave: vec![ExecutionRead::Record(Key::Namespace(id), Conflict)],
            });
        }
        let previous = read_id(allocator)?.map_or(0, |id| id.0);
        let id = NamespaceId(
            previous
                .checked_add(1)
                .ok_or(InvalidRequest::CatalogLimit)?,
        );
        let record = NamespaceRecord {
            name: self.0.clone(),
            deleting_since: None,
            endpoints: 0,
            services: 0,
        };
        let bytes = Bytes::copy_from_slice(&id.0.to_be_bytes());
        Ok(DecisionStep::Done(Decision {
            value: id,
            writes: vec![
                Put(Key::Allocator, bytes.clone()),
                Put(Key::NamespaceLookup(self.0.clone()), bytes),
                Put(Key::Namespace(id), record.encode()),
            ],
        }))
    }

    fn decide_after(
        &self,
        id: NamespaceId,
        observed: WaveObservation,
    ) -> Result<Decision<NamespaceId>, ExecutionError> {
        let [row] = observed.groups()?;
        let record = NamespaceRecord::decode(&point(row)?.ok_or(CodecError::Invalid)?)?;
        if record.deleting_since.is_some() {
            return Err(InvalidRequest::Deleting.into());
        }
        Ok(Decision {
            value: id,
            writes: vec![],
        })
    }
}

impl DecisionPlan for Lookup {
    type Output = NamespaceId;
    type Pending = NamespaceId;
    const ATTEMPT: AttemptPlan = CATALOG_READ;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![ExecutionRead::Record(
            Key::NamespaceLookup(self.0.clone()),
            Snapshot,
        )]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<NamespaceId, NamespaceId>, ExecutionError> {
        let [lookup] = observed.groups()?;
        let id = read_id(lookup)?.ok_or(ExecutionError::NamespaceNotFound)?;
        Ok(DecisionStep::ReadMore {
            pending: id,
            wave: vec![ExecutionRead::Record(Key::Namespace(id), Snapshot)],
        })
    }

    fn decide_after(
        &self,
        id: NamespaceId,
        observed: WaveObservation,
    ) -> Result<Decision<NamespaceId>, ExecutionError> {
        let [row] = observed.groups()?;
        active(row)?;
        Ok(Decision {
            value: id,
            writes: vec![],
        })
    }
}

impl DecisionPlan for Delete {
    type Output = ();
    type Pending = NamespaceId;
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![ExecutionRead::Record(
            Key::NamespaceLookup(self.0.clone()),
            Conflict,
        )]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<(), NamespaceId>, ExecutionError> {
        let [lookup] = observed.groups()?;
        let id = read_id(lookup)?.ok_or(ExecutionError::NamespaceNotFound)?;
        Ok(DecisionStep::ReadMore {
            pending: id,
            wave: vec![ExecutionRead::Record(Key::Namespace(id), Conflict)],
        })
    }

    fn decide_after(
        &self,
        id: NamespaceId,
        observed: WaveObservation,
    ) -> Result<Decision<()>, ExecutionError> {
        let [row] = observed.groups()?;
        let mut record = NamespaceRecord::decode(&point(row)?.ok_or(CodecError::Invalid)?)?;
        let mut writes = vec![];
        if record.deleting_since.is_none() {
            record.deleting_since = Some(self.1);
            writes.push(Put(Key::Namespace(id), record.encode()));
            let due =
                u64::try_from(self.1.timestamp_millis().saturating_add(self.2)).unwrap_or(u64::MAX);
            let value = [&due.to_be_bytes()[..], &id.0.to_be_bytes()].concat();
            writes.push(Put(Key::NamespaceDeletion(due, id), Bytes::from(value)));
        }
        Ok(Decision { value: (), writes })
    }
}

struct Reap(u64);

impl DecisionPlan for Reap {
    type Output = ();
    type Pending = Vec<(u64, NamespaceId)>;
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![ExecutionRead::NamespaceDeletions(self.0)]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<(), Self::Pending>, ExecutionError> {
        let [rows] = observed.groups()?;
        let mut pending = Vec::with_capacity(rows.len());
        for row in rows {
            if row.len() != 12 {
                return Err(CodecError::Invalid.into());
            }
            let due = u64::from_be_bytes(row[..8].try_into().map_err(|_| CodecError::Invalid)?);
            let id = NamespaceId(u32::from_be_bytes(
                row[8..].try_into().map_err(|_| CodecError::Invalid)?,
            ));
            if due > self.0 {
                return Err(CodecError::Invalid.into());
            }
            pending.push((due, id));
        }
        let wave = pending
            .iter()
            .map(|(_, id)| ExecutionRead::Record(Key::Namespace(*id), Conflict))
            .collect();
        Ok(DecisionStep::ReadMore { pending, wave })
    }

    fn decide_after(
        &self,
        pending: Self::Pending,
        observed: WaveObservation,
    ) -> Result<Decision<()>, ExecutionError> {
        if pending.len() != observed.0.len() {
            return Err(CodecError::Invalid.into());
        }
        let mut writes = Vec::new();
        for ((due, id), rows) in pending.into_iter().zip(observed.0) {
            if let Some(value) = point(rows)? {
                let record = NamespaceRecord::decode(&value)?;
                if record.deleting_since.is_none() {
                    return Err(CodecError::Invalid.into());
                }
                writes.push(crate::execution_port::ExecutionWrite::ClearNamespace(id));
                writes.push(crate::execution_port::ExecutionWrite::Delete(
                    Key::NamespaceLookup(record.name),
                ));
                writes.push(crate::execution_port::ExecutionWrite::Delete(
                    Key::Namespace(id),
                ));
            }
            writes.push(crate::execution_port::ExecutionWrite::Delete(
                Key::NamespaceDeletion(due, id),
            ));
        }
        Ok(Decision { value: (), writes })
    }
}
