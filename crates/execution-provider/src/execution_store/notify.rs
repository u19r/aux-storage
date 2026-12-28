use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use storage_types::{AttemptPlan, AttemptTry, ReadProtection, ReadVersionPolicy};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
};
use crate::{
    codec::Record,
    constants::OWNER_WRITE,
    errors::ExecutionError,
    execution_address::ExecutionAddress,
    execution_id::CallbackId,
    execution_port::{ExecutionPart, ExecutionPort, ExecutionRead, WaveObservation},
    execution_record::ExecutionRecord,
    namespace::NamespaceId,
    notification_effects::notify_local,
    wire::{Failure, Frame, NotificationId},
};

struct NotifyPlan {
    address: ExecutionAddress,
    frame: Frame,
    local: Option<(
        crate::execution_id::NodeIncarnation,
        storage_types::TimestampMillis,
    )>,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn complete_callback(
        &self,
        namespace: NamespaceId,
        id: CallbackId,
        result: Result<Bytes, Failure>,
        local: Option<(
            crate::execution_id::NodeIncarnation,
            storage_types::TimestampMillis,
        )>,
    ) -> Result<Option<super::Takeover>, ExecutionError> {
        let plan = Arc::new(NotifyPlan {
            address: ExecutionAddress {
                namespace,
                id: id.execution(),
            },
            local,
            frame: Frame::signal(NotificationId::Signal(id.signal().get()), result)?,
        });
        // Absorption keeps the first row for each signal, including after a
        // lost commit reply.
        match self.commit_plan(plan.clone()).await {
            Err(ExecutionError::UnknownOutcome) => {
                self.commit_plan(Arc::new(NotifyPlan {
                    address: plan.address,
                    frame: plan.frame.clone(),
                    local: None,
                }))
                .await
            }
            other => other,
        }
        .map(|(value, _)| value)
    }
}

impl DecisionPlan for NotifyPlan {
    type Output = Option<super::Takeover>;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;

    fn first_read_version(&self) -> ReadVersionPolicy {
        ReadVersionPolicy::Cached
    }

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![ExecutionRead::Record(
            self.address.key(ExecutionPart::Record),
            ReadProtection::Conflict,
        )]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Self::Output, Infallible>, ExecutionError> {
        let [rows] = observed.groups()?;
        let record = point(rows)?
            .map(|row| ExecutionRecord::decode(&row))
            .transpose()?;
        let mut writes = vec![];
        let value = notify_local(
            self.address,
            record,
            self.frame.clone(),
            self.local,
            &mut writes,
        )?;
        Ok(DecisionStep::Done(Decision { value, writes }))
    }
}
