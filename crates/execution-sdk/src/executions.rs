use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, TransportKind},
    errors::{ExecutionError, InvalidName},
    execution_id::{CallbackId, EndpointId, ExecutionId},
    execution_store::{CompletedResult, Control, ControlOutcome, RegisterFlags},
    namespace::NamespaceName,
    rules::ConcurrencyRule,
    service_definition::{HandlerName, ServiceKind, ServiceName},
    wire::Failure,
};
use storage_types::TimestampMillis;

use crate::HandlerEndpoint;

/// Names one handler, and how its execution is identified and limited.
#[derive(Clone)]
pub struct HandlerTarget {
    pub service: ServiceName,
    pub handler: HandlerName,
    /// The object or workflow key. Stateless services have none.
    pub key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    /// Starts with the same key share one execution.
    pub idempotency_key: Option<String>,
    pub headers: Vec<(String, Bytes)>,
}

impl HandlerTarget {
    pub fn parse(service: &str, handler: &str) -> Result<Self, InvalidName> {
        Ok(Self {
            service: ServiceName::parse(service.to_owned())?,
            handler: HandlerName::parse(handler.to_owned())?,
            key: None,
            scope: None,
            limit_key: None,
            idempotency_key: None,
            headers: Vec::new(),
        })
    }

    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// Counts the execution against the concurrency rules of the scope.
    pub fn with_scope(mut self, scope: impl Into<String>, limit_key: Option<String>) -> Self {
        self.scope = Some(scope.into());
        self.limit_key = limit_key;
        self
    }

    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

pub struct StartRequest {
    pub namespace: NamespaceName,
    pub service: ServiceName,
    pub handler: HandlerName,
    pub key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    pub idempotency_key: Option<String>,
    pub headers: Vec<(String, Bytes)>,
    pub body: Bytes,
    pub delay: Option<Duration>,
}

impl StartRequest {
    pub fn new(namespace: NamespaceName, target: HandlerTarget, body: Bytes) -> Self {
        Self {
            namespace,
            service: target.service,
            handler: target.handler,
            key: target.key,
            scope: target.scope,
            limit_key: target.limit_key,
            idempotency_key: target.idempotency_key,
            headers: target.headers,
            body,
            delay: None,
        }
    }

    pub fn delayed(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }
}

pub struct Started {
    pub id: ExecutionId,
    /// An earlier start with the same identity owns the execution.
    pub existing: bool,
    pub scheduled_at: Option<TimestampMillis>,
}

/// The service revisions that an endpoint now provides.
pub struct RegisteredEndpoint {
    pub id: EndpointId,
    /// False if the namespace already had this endpoint.
    pub created: bool,
    pub services: Vec<ServiceSummary>,
}

pub struct EndpointSummary {
    pub id: EndpointId,
    pub address: EndpointAddress,
    pub transport: TransportKind,
    pub created_at: TimestampMillis,
    /// Each service at the revision that this endpoint registered.
    pub services: Vec<(ServiceName, u32)>,
}

pub struct ServiceSummary {
    pub name: ServiceName,
    pub kind: ServiceKind,
    pub endpoint: EndpointId,
    pub revision: u32,
    pub handlers: Vec<HandlerName>,
    pub ingress_private: bool,
}

/// The endpoint that continues a paused execution.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResumeOn {
    Pinned,
    Latest,
    Endpoint(EndpointId),
}

/// Durable execution, embedded or remote.
#[async_trait]
pub trait Executions: Send + Sync {
    /// Succeeds if the namespace exists.
    async fn create_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError>;
    async fn delete_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError>;

    /// Returns when the execution is durable.
    async fn start(&self, request: StartRequest) -> Result<Started, ExecutionError>;

    /// Starts an execution and waits for its result.
    ///
    /// An error can follow an accepted start, for example when the engine shuts
    /// down. A caller that must not start twice sets an idempotency key and
    /// calls again, or uses `start` and `await_result`.
    async fn call(
        &self,
        request: StartRequest,
    ) -> Result<(ExecutionId, CompletedResult), ExecutionError>;
    /// Starts a new execution with the input of a completed one.
    async fn restart(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Started, ExecutionError>;

    async fn await_result(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<CompletedResult, ExecutionError>;
    /// Returns nothing while the execution is running.
    async fn find_output(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Option<CompletedResult>, ExecutionError>;
    async fn complete_callback(
        &self,
        namespace: &NamespaceName,
        id: CallbackId,
        result: Result<Bytes, Failure>,
    ) -> Result<(), ExecutionError>;

    /// Cancels, kills, pauses or purges. Use `resume` to resume.
    async fn control(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        action: Control,
    ) -> Result<ControlOutcome, ExecutionError>;
    async fn resume(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        on: ResumeOn,
    ) -> Result<ControlOutcome, ExecutionError>;

    /// Hosts handlers in this process until shutdown.
    ///
    /// Serve the same endpoint again to add a namespace. A process cannot host
    /// two endpoints with one name.
    async fn serve(
        &self,
        namespace: &NamespaceName,
        endpoint: Arc<HandlerEndpoint>,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError>;
    /// Registers handlers that another process serves over HTTP.
    async fn register_endpoint(
        &self,
        namespace: &NamespaceName,
        connection: EndpointConnection,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError>;
    async fn list_endpoints(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<EndpointSummary>, ExecutionError>;
    async fn list_services(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<ServiceSummary>, ExecutionError>;
    async fn retire_endpoint(
        &self,
        namespace: &NamespaceName,
        id: EndpointId,
    ) -> Result<(), ExecutionError>;

    async fn put_rule(
        &self,
        namespace: &NamespaceName,
        rule: ConcurrencyRule,
    ) -> Result<(), ExecutionError>;
    async fn delete_rule(
        &self,
        namespace: &NamespaceName,
        pattern: String,
    ) -> Result<(), ExecutionError>;

    /// Stops new work and releases running executions to other nodes.
    async fn shutdown(&self);
}
