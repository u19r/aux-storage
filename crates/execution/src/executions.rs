//! The library surface of the embedded engine.
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use execution_provider::{
    endpoint::{EndpointConnection, EndpointDefinition, EndpointRecord},
    errors::ExecutionError,
    execution_id::{CallbackId, EndpointId, ExecutionId},
    execution_store::{CompletedResult, Control, ControlOutcome, RegisterFlags, Registered},
    namespace::NamespaceName,
    rules::ConcurrencyRule,
    service_definition::ServiceRecord,
    wire::Failure,
};
use execution_sdk::{
    EndpointSummary, Executions, HandlerEndpoint, RegisteredEndpoint, ResumeOn, ServiceSummary,
    StartRequest, Started,
};

use crate::ExecutionService;

#[async_trait]
impl Executions for ExecutionService {
    async fn create_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError> {
        self.create_namespace(name.clone()).await.map(|_| ())
    }

    async fn delete_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError> {
        self.delete_namespace(name.clone()).await
    }

    async fn start(&self, request: StartRequest) -> Result<Started, ExecutionError> {
        self.start(request).await
    }

    async fn call(
        &self,
        request: StartRequest,
    ) -> Result<(ExecutionId, CompletedResult), ExecutionError> {
        self.call(request).await
    }

    async fn restart(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Started, ExecutionError> {
        self.restart_execution(namespace.clone(), id).await
    }

    async fn await_result(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<CompletedResult, ExecutionError> {
        self.await_result(self.namespace_id(namespace.clone()).await?, id)
            .await
    }

    async fn find_output(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Option<CompletedResult>, ExecutionError> {
        self.find_output(self.namespace_id(namespace.clone()).await?, id)
            .await
    }

    async fn complete_callback(
        &self,
        namespace: &NamespaceName,
        id: CallbackId,
        result: Result<Bytes, Failure>,
    ) -> Result<(), ExecutionError> {
        self.complete_callback(namespace.clone(), id, result).await
    }

    async fn control(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        action: Control,
    ) -> Result<ControlOutcome, ExecutionError> {
        self.control_execution(namespace.clone(), id, action).await
    }

    async fn resume(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        on: ResumeOn,
    ) -> Result<ControlOutcome, ExecutionError> {
        self.resume_execution(namespace.clone(), id, on).await
    }

    async fn serve(
        &self,
        namespace: &NamespaceName,
        endpoint: Arc<HandlerEndpoint>,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError> {
        let definition =
            EndpointDefinition::hosted(endpoint.name(), endpoint.definitions().to_vec())?;
        let namespace = self.catalog.get_namespace(namespace).await?;
        // A start can use the registration as soon as it commits.
        if !flags.dry_run {
            self.invoker.pools.hosted.host(&endpoint)?;
        }
        let registered = self
            .store
            .register_endpoint(namespace, definition, flags)
            .await?;
        if !flags.dry_run {
            self.catalog.invalidate_namespace(namespace);
            self.start_workers();
            // Executions from an earlier process can already be ready.
            for shard in &self.invoker.shard_wakes {
                shard.send_replace(());
            }
        }
        Ok(summarize_registered(registered))
    }

    async fn register_endpoint(
        &self,
        namespace: &NamespaceName,
        connection: EndpointConnection,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError> {
        let registered = self
            .register_endpoint(namespace.clone(), connection, flags)
            .await?;
        self.start_workers();
        Ok(summarize_registered(registered))
    }

    async fn list_endpoints(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<EndpointSummary>, ExecutionError> {
        let records = self.list_endpoints(namespace.clone()).await?;
        Ok(records.into_iter().map(summarize_endpoint).collect())
    }

    async fn list_services(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<ServiceSummary>, ExecutionError> {
        let records = self.list_services(namespace.clone()).await?;
        Ok(records.into_iter().map(summarize_service).collect())
    }

    async fn retire_endpoint(
        &self,
        namespace: &NamespaceName,
        id: EndpointId,
    ) -> Result<(), ExecutionError> {
        self.retire_endpoint(namespace.clone(), id).await
    }

    async fn put_rule(
        &self,
        namespace: &NamespaceName,
        rule: ConcurrencyRule,
    ) -> Result<(), ExecutionError> {
        self.put_rule(namespace.clone(), rule).await
    }

    async fn delete_rule(
        &self,
        namespace: &NamespaceName,
        pattern: String,
    ) -> Result<(), ExecutionError> {
        self.delete_rule(namespace.clone(), pattern).await
    }

    async fn shutdown(&self) {
        self.shutdown().await;
    }
}

fn summarize_registered(registered: Registered) -> RegisteredEndpoint {
    RegisteredEndpoint {
        id: registered.id,
        created: registered.created,
        services: registered
            .services
            .into_iter()
            .map(summarize_service)
            .collect(),
    }
}

fn summarize_endpoint(record: EndpointRecord) -> EndpointSummary {
    EndpointSummary {
        id: record.id,
        address: record.connection.address,
        transport: record.connection.transport,
        created_at: record.created_at,
        services: record
            .services
            .into_iter()
            .map(|service| (service.definition.name, service.revision))
            .collect(),
    }
}

fn summarize_service(record: ServiceRecord) -> ServiceSummary {
    let definition = record.definition;
    ServiceSummary {
        name: definition.name,
        kind: definition.kind,
        endpoint: record.endpoint,
        revision: record.revision,
        handlers: definition
            .handlers
            .into_iter()
            .map(|handler| handler.name)
            .collect(),
        ingress_private: definition.ingress_private,
    }
}
