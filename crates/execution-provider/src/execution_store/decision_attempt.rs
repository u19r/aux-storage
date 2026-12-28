//! Observe and decide again on each known-aborted attempt. Rejected decisions
//! never reach stage_writes. Unknown outcomes stay with the operation owner.
use std::sync::Arc;

use bytes::Bytes;
use storage_types::{AttemptPlan, AttemptTry, NativeCommit, ReadVersionPolicy};

use super::ExecutionStore;
use crate::{
    constants::MAX_WAVE_REQUESTS,
    errors::{CodecError, ExecutionError, InvalidRequest},
    execution_port::{
        ExecutionAttempt, ExecutionPort, ExecutionRead, ExecutionWrites, WaveObservation,
    },
};

pub(super) struct Decision<D> {
    pub value: D,
    pub writes: ExecutionWrites,
}

pub(super) enum DecisionStep<D, P> {
    Done(Decision<D>),
    ReadMore {
        pending: P,
        wave: Vec<ExecutionRead>,
    },
}

pub(super) trait DecisionPlan: Send + Sync + 'static {
    type Output: Send + 'static;
    type Pending: Send;
    const ATTEMPT: AttemptPlan;

    fn first_read_version(&self) -> ReadVersionPolicy {
        ReadVersionPolicy::Fresh
    }
    fn stage_fence(
        &self,
        _: &mut impl ExecutionAttempt,
        _: AttemptTry,
    ) -> storage_types::StorageResult<()> {
        Ok(())
    }
    fn namespace_to_check(&self) -> Option<crate::namespace::NamespaceId> {
        None
    }
    fn reads(&self, attempt: AttemptTry) -> Vec<ExecutionRead>;
    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Self::Output, Self::Pending>, ExecutionError>;
    fn decide_after(
        &self,
        _: Self::Pending,
        _: WaveObservation,
    ) -> Result<Decision<Self::Output>, ExecutionError> {
        Err(ExecutionError::SecondWaveUnplanned)
    }
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub(super) async fn commit_plan<D: DecisionPlan>(
        &self,
        plan: Arc<D>,
    ) -> Result<(D::Output, NativeCommit), ExecutionError> {
        let version = match plan.first_read_version() {
            ReadVersionPolicy::Cached => self.port.ordinary_write_read_version_policy(),
            policy => policy,
        };
        let attempt_plan = D::ATTEMPT.with_first_read_version(version);
        let notify = self.local_wake.is_some();
        let (result, commit) = self
            .port
            .run_committed(attempt_plan, plan, move |attempt, plan, attempt_try| {
                Box::pin(async move {
                    plan.stage_fence(attempt, attempt_try)?;
                    let mut wave = plan.reads(attempt_try);
                    let namespace = plan.namespace_to_check();
                    if let Some(id) = namespace {
                        wave.push(ExecutionRead::Record(
                            crate::execution_port::ExecutionKey::Namespace(id),
                            storage_types::ReadProtection::Conflict,
                        ));
                    }
                    if wave.len() > MAX_WAVE_REQUESTS {
                        return Ok(Err(InvalidRequest::CatalogLimit.into()));
                    }
                    let mut first = if wave.is_empty() {
                        WaveObservation(Vec::new())
                    } else {
                        attempt.load_wave(&wave).await?
                    };
                    if namespace.is_some() {
                        let Some(row) = first.0.pop() else {
                            return Ok(Err(CodecError::Invalid.into()));
                        };
                        if let Err(error) = super::namespaces::active(row) {
                            return Ok(Err(error));
                        }
                    }
                    let decision = match plan.decide(first) {
                        Ok(DecisionStep::Done(decision)) => decision,
                        Ok(DecisionStep::ReadMore { pending, wave }) => {
                            if wave.len() > MAX_WAVE_REQUESTS {
                                return Ok(Err(InvalidRequest::CatalogLimit.into()));
                            }
                            let second = attempt.load_wave(&wave).await?;
                            match plan.decide_after(pending, second) {
                                Ok(decision) => decision,
                                Err(error) => return Ok(Err(error)),
                            }
                        }
                        Err(error) => return Ok(Err(error)),
                    };
                    // A child reply normally wakes one parent. Subscriber
                    // fanout can spill.
                    let mut signals = smallvec::SmallVec::<
                        [crate::execution_address::ExecutionAddress; 1],
                    >::new();
                    if notify {
                        for write in &decision.writes {
                            use crate::execution_port::{ExecutionKey, ExecutionWrite};
                            if let ExecutionWrite::Put(
                                ExecutionKey::Inbound(namespace, id, None),
                                _,
                            ) = write
                            {
                                signals.push(crate::execution_address::ExecutionAddress {
                                    namespace: *namespace,
                                    id: *id,
                                });
                            }
                        }
                    }
                    if !decision.writes.is_empty() {
                        attempt.stage_writes(decision.writes)?;
                    }
                    Ok(Ok((decision.value, signals)))
                })
            })
            .await?;
        let (value, signals) = result?;
        if let Some(wake) = &self.local_wake {
            for address in signals {
                wake(address, commit.version);
            }
        }
        Ok((value, commit))
    }
}

impl WaveObservation {
    pub(super) fn groups<const N: usize>(self) -> Result<[Vec<Bytes>; N], CodecError> {
        self.0.try_into().map_err(|_| CodecError::Invalid)
    }
}

pub(super) fn point(mut values: Vec<Bytes>) -> Result<Option<Bytes>, CodecError> {
    if values.len() > 1 {
        return Err(CodecError::Invalid);
    }
    Ok(values.pop())
}
