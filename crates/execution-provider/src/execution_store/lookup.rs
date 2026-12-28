use std::sync::Arc;

use storage_types::{AttemptPlan, AttemptTry, ReadProtection::Snapshot};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    namespaces::active,
};
use crate::{
    codec::Record,
    constants::CATALOG_READ,
    endpoint::EndpointRecord,
    errors::ExecutionError,
    execution_port::{ExecutionKey as Key, ExecutionPort, ExecutionRead, WaveObservation},
    namespace::NamespaceId,
    service_definition::{ServiceName, ServiceRecord},
};

struct LookupService(NamespaceId, ServiceName);

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    // Retirement blocks new starts. Already pinned runs retain their endpoint.
    pub async fn lookup_pinned(
        &self,
        namespace: NamespaceId,
        id: crate::execution_id::EndpointId,
    ) -> Result<EndpointRecord, ExecutionError> {
        let (rows, _) = self
            .read_at(
                storage_types::ReadVersionPolicy::Fresh,
                vec![
                    ExecutionRead::Record(Key::Namespace(namespace), Snapshot),
                    ExecutionRead::Record(Key::Endpoint(namespace, id), Snapshot),
                ],
            )
            .await?;
        let [namespace, endpoint] = rows.groups()?;
        active(namespace)?;
        Ok(EndpointRecord::decode(
            &point(endpoint)?.ok_or(ExecutionError::EndpointNotFound)?,
        )?)
    }

    pub async fn lookup_service(
        &self,
        namespace: NamespaceId,
        name: ServiceName,
    ) -> Result<(ServiceRecord, EndpointRecord), ExecutionError> {
        self.commit_plan(Arc::new(LookupService(namespace, name)))
            .await
            .map(|(value, _)| value)
    }
}

impl DecisionPlan for LookupService {
    type Output = (ServiceRecord, EndpointRecord);
    type Pending = ServiceRecord;
    const ATTEMPT: AttemptPlan = CATALOG_READ;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(Key::Namespace(self.0), Snapshot),
            ExecutionRead::Record(Key::Service(self.0, self.1.clone()), Snapshot),
        ]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<Self::Output, ServiceRecord>, ExecutionError> {
        let [namespace, service] = observed.groups()?;
        active(namespace)?;
        let service =
            ServiceRecord::decode(&point(service)?.ok_or(ExecutionError::ServiceNotFound)?)?;
        let wave = vec![ExecutionRead::Record(
            Key::Endpoint(self.0, service.endpoint),
            Snapshot,
        )];
        Ok(DecisionStep::ReadMore {
            pending: service,
            wave,
        })
    }

    fn decide_after(
        &self,
        service: ServiceRecord,
        observed: WaveObservation,
    ) -> Result<Decision<Self::Output>, ExecutionError> {
        let [endpoint] = observed.groups()?;
        let endpoint =
            EndpointRecord::decode(&point(endpoint)?.ok_or(ExecutionError::EndpointNotFound)?)?;
        if endpoint.retired {
            return Err(ExecutionError::EndpointNotFound);
        }
        Ok(Decision {
            value: (service, endpoint),
            writes: vec![],
        })
    }
}
