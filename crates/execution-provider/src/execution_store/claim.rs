use std::{sync::Arc, time::Duration};

use storage_types::{
    AttemptPlan, AttemptTry, ReadProtection::Conflict, ReadVersion, ReadVersionPolicy,
    TimestampMillis,
};

use super::{
    ExecutionStore, Takeover,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
};
use crate::{
    codec::Record,
    constants::OWNER_WRITE,
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{NodeIncarnation, PendingId, Shard},
    execution_port::{
        ExecutionKey, ExecutionPart, ExecutionPort, ExecutionRead, ExecutionWrite, WaveObservation,
    },
    execution_record::{EndpointPin, ExecutionFence, ExecutionPhase, ExecutionRecord},
    execution_transition::Transition,
    namespace::NamespaceId,
    shard_rows::ReadyEntry,
    wire::Frame,
};

struct PendingClaim {
    record: ExecutionRecord,
    input: Vec<bytes::Bytes>,
    inbound: Vec<bytes::Bytes>,
    decision: Decision<Option<Takeover>>,
}

struct ClaimPlan {
    address: ExecutionAddress,
    stamp: [u8; 12],
    node: NodeIncarnation,
    pin: EndpointPin,
    now: TimestampMillis,
    version: Option<ReadVersion>,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn ready_head(
        &self,
        namespace: NamespaceId,
        shard: Shard,
    ) -> Result<Option<(ExecutionAddress, [u8; 12])>, ExecutionError> {
        let (rows, _) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                vec![ExecutionRead::ReadyHead(namespace, shard)],
            )
            .await?;
        let [heads] = rows.groups()?;
        let Some(row) = point(heads)? else {
            return Ok(None);
        };
        let stamp = row
            .get(..12)
            .ok_or(CodecError::Invalid)?
            .try_into()
            .map_err(|_| CodecError::Invalid)?;
        let id = ReadyEntry::decode(&row[12..])?.execution_id(stamp);
        Ok(Some((ExecutionAddress { namespace, id }, stamp)))
    }

    pub async fn commit_claim(
        &self,
        address: ExecutionAddress,
        stamp: [u8; 12],
        node: NodeIncarnation,
        pin: EndpointPin,
        now: TimestampMillis,
    ) -> Result<Option<Takeover>, ExecutionError> {
        self.commit_claim_at(address, stamp, node, pin, now, None)
            .await
    }

    pub async fn commit_claim_at(
        &self,
        address: ExecutionAddress,
        stamp: [u8; 12],
        node: NodeIncarnation,
        pin: EndpointPin,
        now: TimestampMillis,
        version: Option<ReadVersion>,
    ) -> Result<Option<Takeover>, ExecutionError> {
        let plan = ClaimPlan {
            address,
            stamp,
            node,
            pin,
            now,
            version,
        };
        match self.commit_plan(Arc::new(plan)).await {
            Ok((Some(mut takeover), commit)) => {
                takeover.fence.version = commit.version;
                Ok(Some(takeover))
            }
            Ok((None, _)) | Err(ExecutionError::UnknownOutcome) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl ClaimPlan {
    fn key(&self) -> ExecutionKey {
        ExecutionKey::Ready(
            self.address.namespace,
            self.address.id.routing.shard(),
            Some(self.stamp),
        )
    }
}

impl DecisionPlan for ClaimPlan {
    type Output = Option<Takeover>;
    type Pending = PendingClaim;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;

    fn first_read_version(&self) -> ReadVersionPolicy {
        self.version
            .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned)
    }

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        let address = self.address;
        vec![
            ExecutionRead::Record(ExecutionKey::Namespace(address.namespace), Conflict),
            ExecutionRead::Record(self.key(), Conflict),
            ExecutionRead::Record(address.key(ExecutionPart::Record), Conflict),
            ExecutionRead::JournalPage {
                namespace: address.namespace,
                id: address.id,
                from: 0,
                limit: crate::constants::CLAIM_JOURNAL_ENTRIES,
            },
            ExecutionRead::Inbound(address.namespace, address.id, Conflict),
        ]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Self::Output, Self::Pending>, ExecutionError> {
        let [namespace, ready, record, input, inbound] = observed.groups()?;
        let mut decision = Decision {
            value: None,
            writes: Vec::new(),
        };
        match super::namespaces::active(namespace) {
            Ok(_) => {}
            Err(ExecutionError::NamespaceNotFound) => return Ok(DecisionStep::Done(decision)),
            Err(error) => return Err(error),
        }
        let Some(row) = point(ready)? else {
            return Ok(DecisionStep::Done(decision));
        };
        let entry = ReadyEntry::decode(&row)?;
        if entry.execution_id(self.stamp) != self.address.id {
            return Err(CodecError::Invalid.into());
        }
        decision.writes.push(ExecutionWrite::Delete(self.key()));
        let Some(record) = point(record)?
            .map(|row| ExecutionRecord::decode(&row))
            .transpose()?
            .filter(|record| {
                record.phase == ExecutionPhase::Ready && record.random_seed == entry.generation
            })
        else {
            return Ok(DecisionStep::Done(decision));
        };
        let wave = record.missing_limits(self.address.namespace);
        let pending = PendingClaim {
            record,
            input,
            inbound,
            decision,
        };
        if !wave.is_empty() {
            return Ok(DecisionStep::ReadMore { pending, wave });
        }
        self.decide_after(pending, WaveObservation(vec![]))
            .map(DecisionStep::Done)
    }

    fn decide_after(
        &self,
        pending: PendingClaim,
        observed: WaveObservation,
    ) -> Result<Decision<Self::Output>, ExecutionError> {
        let PendingClaim {
            mut record,
            input,
            inbound,
            mut decision,
        } = pending;
        let address = self.address;
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            record.random_seed,
        );
        if !observed.0.is_empty() {
            transition.admit(&mut record, &mut observed.0.into_iter())?;
            if record.phase == ExecutionPhase::Queued {
                transition.put(ExecutionPart::Record, record.encode());
                decision.writes.extend(transition.writes);
                return Ok(decision);
            }
        }
        let marker = transition.become_running(&mut record, self.node, self.pin, self.now);
        transition.put(ExecutionPart::Record, record.encode());
        decision.writes.extend(transition.writes);
        decision.value = Some(Takeover {
            fence: ExecutionFence {
                generation: record.random_seed,
                address,
                node: self.node,
                marker,
                version: None,
            },
            record: record.into(),
            journal: input
                .into_iter()
                .map(Frame::from_bytes)
                .collect::<Result<_, _>>()?,
            inbound: Some(inbound),
            retry: (None, None),
            inactivity: None,
            abort: Duration::from_secs(600),
        });
        Ok(decision)
    }
}
