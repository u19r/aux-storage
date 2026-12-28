use execution_provider::{
    errors::{ExecutionError, InvalidRequest},
    execution_address::ExecutionAddress,
    execution_id::ExecutionId,
    execution_record::EndpointPin,
    execution_store::{Control, ControlOutcome},
    namespace::NamespaceName,
};
use storage_types::TimestampMillis;

use crate::{ExecutionService, ResumeOn, StartRequest, Started};

impl ExecutionService {
    pub async fn control_execution(
        &self,
        name: NamespaceName,
        id: ExecutionId,
        action: Control,
    ) -> Result<ControlOutcome, ExecutionError> {
        let address = ExecutionAddress {
            namespace: self.namespace_id(name).await?,
            id,
        };
        let local = if matches!(action, Control::Cancel) {
            self.invoker.slots.clone().try_acquire_owned().ok()
        } else {
            None
        };
        let (result, takeover) = self
            .store
            .control(
                address,
                action,
                TimestampMillis::now(),
                local.as_ref().map(|_| self.invoker.node),
            )
            .await?;
        self.invoker.signal(address);
        if let Some((next, permit)) = takeover.zip(local) {
            self.invoker.follow_up(next, permit).await;
        }
        self.start_workers();
        Ok(result)
    }

    pub async fn resume_execution(
        &self,
        name: NamespaceName,
        id: ExecutionId,
        on: ResumeOn,
    ) -> Result<ControlOutcome, ExecutionError> {
        let namespace = self.namespace_id(name.clone()).await?;
        let address = ExecutionAddress { namespace, id };
        let pin = if on != ResumeOn::Pinned {
            let record = self.store.find_record(address).await?;
            if record.pin.is_none()
                || !matches!(
                    record.phase,
                    execution_provider::execution_record::ExecutionPhase::Paused
                        | execution_provider::execution_record::ExecutionPhase::Suspended
                )
            {
                return Ok(ControlOutcome::Conflict);
            }
            let endpoint = if let ResumeOn::Endpoint(id) = on {
                self.store.lookup_pinned(namespace, id).await?
            } else {
                self.store
                    .lookup_service(namespace, record.target.service.clone())
                    .await?
                    .1
            };
            let version = record.pin.map_or(endpoint.version, |pin| pin.version);
            if endpoint.retired
                || !(endpoint.min_protocol_version..=endpoint.max_protocol_version)
                    .contains(&(version as u32))
                || !endpoint.services.iter().any(|service| {
                    service.definition.name == record.target.service
                        && service
                            .definition
                            .find_handler(&record.target.handler)
                            .is_some()
                })
            {
                return Err(InvalidRequest::Body.into());
            }
            Some(EndpointPin {
                endpoint: endpoint.id,
                version,
            })
        } else {
            None
        };
        self.control_execution(name, id, Control::Resume(pin)).await
    }

    pub async fn restart_execution(
        &self,
        name: NamespaceName,
        id: ExecutionId,
    ) -> Result<Started, ExecutionError> {
        let address = ExecutionAddress {
            namespace: self.namespace_id(name.clone()).await?,
            id,
        };
        let (record, input) = self.store.restart_input(address).await?;
        let (headers, body) = input.input_parts()?;
        self.start(StartRequest {
            namespace: name,
            service: record.target.service,
            handler: record.target.handler,
            key: record.target.key,
            scope: record.target.scope,
            limit_key: record.target.limit_key,
            idempotency_key: None,
            headers,
            body,
            delay: None,
        })
        .await
    }
}
