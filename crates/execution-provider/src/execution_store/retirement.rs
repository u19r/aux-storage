use std::sync::Arc;

use storage_types::{AttemptPlan, AttemptTry, ReadProtection::Conflict};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
    namespaces::active,
};
use crate::{
    codec::Record,
    constants::CATALOG_WRITE,
    endpoint::{EndpointRecord, RegistrationReceipt},
    errors::{CodecError, ExecutionError},
    execution_id::EndpointId,
    execution_port::{
        ExecutionKey as Key, ExecutionPort, ExecutionRead,
        ExecutionWrite::{Delete, Put},
        WaveObservation,
    },
    namespace::{NamespaceId, NamespaceRecord},
    service_definition::ServiceRecord,
};

struct Retire(NamespaceId, EndpointId);

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn retire_endpoint(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<(), ExecutionError> {
        self.commit_plan(Arc::new(Retire(namespace, id)))
            .await
            .map(|_| ())
    }
}

impl DecisionPlan for Retire {
    type Output = ();
    type Pending = (NamespaceRecord, EndpointRecord);
    const ATTEMPT: AttemptPlan = CATALOG_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        vec![
            ExecutionRead::Record(Key::Namespace(self.0), Conflict),
            ExecutionRead::Record(Key::Endpoint(self.0, self.1), Conflict),
        ]
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<(), Self::Pending>, ExecutionError> {
        let [namespace, endpoint] = observed.groups()?;
        let namespace = active(namespace)?;
        let endpoint =
            EndpointRecord::decode(&point(endpoint)?.ok_or(ExecutionError::EndpointNotFound)?)?;
        if endpoint.retired {
            return Err(ExecutionError::EndpointNotFound);
        }
        let address = Key::Address(self.0, endpoint.connection.address.as_str().to_owned());
        let mut wave = vec![ExecutionRead::Record(address, Conflict)];
        wave.extend(endpoint.services.iter().map(|service| {
            ExecutionRead::Record(
                Key::Service(self.0, service.definition.name.clone()),
                Conflict,
            )
        }));
        Ok(DecisionStep::ReadMore {
            pending: (namespace, endpoint),
            wave,
        })
    }

    fn decide_after(
        &self,
        (mut namespace, mut endpoint): Self::Pending,
        observed: WaveObservation,
    ) -> Result<Decision<()>, ExecutionError> {
        let mut rows = observed.0.into_iter();
        let address = point(rows.next().ok_or(CodecError::Invalid)?)?.ok_or(CodecError::Invalid)?;
        let receipt = RegistrationReceipt::decode(&address)?;
        if receipt.id != self.1 || rows.len() != endpoint.services.len() {
            return Err(CodecError::Invalid.into());
        }
        endpoint.retired = true;
        let mut writes = vec![
            Put(Key::Endpoint(self.0, self.1), endpoint.encode()),
            Delete(Key::Address(
                self.0,
                endpoint.connection.address.as_str().to_owned(),
            )),
        ];
        for (service, row) in endpoint.services.into_iter().zip(rows) {
            if let Some(bytes) = point(row)?
                && ServiceRecord::decode(&bytes)?.endpoint == self.1
            {
                writes.push(Delete(Key::Service(self.0, service.definition.name)));
                namespace.services = namespace
                    .services
                    .checked_sub(1)
                    .ok_or(CodecError::Invalid)?;
            }
        }
        // Retired endpoints still consume space in the bounded endpoint range.
        writes.push(Put(Key::Namespace(self.0), namespace.encode()));
        Ok(Decision { value: (), writes })
    }
}
