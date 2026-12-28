use async_trait::async_trait;
use storage_common::telemetry::{ExecutionOperation, ExecutionOutcome, record_execution_operation};
use storage_types::{ReadVersion, TimestampMillis};
use tracing::Instrument;

use super::{DueTimer, ShardScan, Takeover};
use crate::{
    execution_id::{NodeIncarnation, Shard},
    execution_record::{EndpointPin, ExecutionFence, ExecutionRecord},
};

async fn measure<T>(
    operation: ExecutionOperation,
    future: impl Future<Output = Result<T, ExecutionError>>,
) -> Result<T, ExecutionError> {
    measure_outcome(operation, ExecutionOutcome::Ok, future).await
}

async fn measure_outcome<T>(
    operation: ExecutionOperation,
    success: ExecutionOutcome,
    future: impl Future<Output = Result<T, ExecutionError>>,
) -> Result<T, ExecutionError> {
    let started = std::time::Instant::now();
    let span = tracing::info_span!(
        "execution.operation",
        operation = operation.as_str(),
        outcome = tracing::field::Empty
    );
    let result = future.instrument(span.clone()).await;
    let outcome = match &result {
        Ok(_) => success,
        Err(ExecutionError::Fenced) => ExecutionOutcome::Fenced,
        Err(ExecutionError::UnknownOutcome) => ExecutionOutcome::UnknownCommit,
        Err(ExecutionError::EndpointUnavailable(_)) => ExecutionOutcome::EndpointError,
        Err(_) => ExecutionOutcome::ProtocolError,
    };
    span.record("outcome", outcome.as_str());
    record_execution_operation(operation, outcome, started.elapsed());
    result
}

use super::{ExecutionStore, OutputState, RegisterFlags, Registered, StartCommitted, StartPlan};
use crate::{
    endpoint::{EndpointDefinition, EndpointRecord},
    errors::ExecutionError,
    execution_address::ExecutionAddress,
    execution_id::EndpointId,
    execution_port::ExecutionPort,
    flush::{FlushPlan, FlushReceipt},
    namespace::{NamespaceId, NamespaceName},
    service_definition::{ServiceName, ServiceRecord},
};

#[async_trait]
pub trait ExecutionOperations: Send + Sync {
    fn with_local_wake(&self, wake: super::LocalWake) -> std::sync::Arc<dyn ExecutionOperations>;
    async fn probe_inbound(
        &self,
        addresses: &[ExecutionAddress],
    ) -> Result<super::InboundProbe, ExecutionError>;
    async fn control(
        &self,
        address: ExecutionAddress,
        action: super::Control,
        now: TimestampMillis,
        local: Option<NodeIncarnation>,
    ) -> Result<(super::ControlOutcome, Option<super::Takeover>), ExecutionError>;
    async fn restart_input(
        &self,
        address: ExecutionAddress,
    ) -> Result<(ExecutionRecord, crate::wire::Frame), ExecutionError>;
    async fn owner_record(&self, fence: ExecutionFence) -> Result<ExecutionRecord, ExecutionError>;
    async fn find_record(
        &self,
        address: ExecutionAddress,
    ) -> Result<ExecutionRecord, ExecutionError>;
    async fn scan_shard(
        &self,
        shard: Shard,
        after: Option<NamespaceId>,
        capacity: usize,
        now: TimestampMillis,
    ) -> Result<ShardScan, ExecutionError>;
    async fn retire_idle_hint(
        &self,
        shard: Shard,
        idle: Option<NamespaceId>,
    ) -> Result<(), ExecutionError>;
    async fn register_node(&self, now: TimestampMillis) -> Result<NodeIncarnation, ExecutionError>;
    async fn heartbeat(
        &self,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<super::MembershipView, ExecutionError>;
    async fn acquire_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<bool, ExecutionError>;
    async fn release_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
    ) -> Result<(), ExecutionError>;
    async fn fire_timer(
        &self,
        timer: DueTimer,
        now: TimestampMillis,
        version: Option<ReadVersion>,
        local: Option<NodeIncarnation>,
    ) -> Result<Option<Takeover>, ExecutionError>;
    async fn commit_claim_at(
        &self,
        address: ExecutionAddress,
        stamp: [u8; 12],
        node: NodeIncarnation,
        pin: EndpointPin,
        now: TimestampMillis,
        version: Option<ReadVersion>,
    ) -> Result<Option<Takeover>, ExecutionError>;
    fn wake_board(&self) -> Option<std::sync::Arc<storage_common::wake::WakeBoard>>;
    async fn lookup_pinned(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<EndpointRecord, ExecutionError>;
    async fn lookup_service(
        &self,
        namespace: NamespaceId,
        name: ServiceName,
    ) -> Result<(ServiceRecord, EndpointRecord), ExecutionError>;
    async fn commit_start(&self, plan: StartPlan) -> Result<StartCommitted, ExecutionError>;
    async fn commit_flush(&self, plan: FlushPlan) -> Result<FlushReceipt, ExecutionError>;
    async fn load_owned(
        &self,
        takeover: super::Takeover,
    ) -> Result<super::OwnedExecution, ExecutionError>;
    async fn complete_callback(
        &self,
        namespace: NamespaceId,
        id: crate::execution_id::CallbackId,
        result: Result<bytes::Bytes, crate::wire::Failure>,
        local: Option<(NodeIncarnation, TimestampMillis)>,
    ) -> Result<Option<Takeover>, ExecutionError>;
    async fn find_output(&self, address: ExecutionAddress) -> Result<OutputState, ExecutionError>;
    async fn create_namespace(&self, name: NamespaceName) -> Result<NamespaceId, ExecutionError>;
    async fn lookup_namespace_access(
        &self,
        name: NamespaceName,
    ) -> Result<crate::namespace::NamespaceAccess, ExecutionError>;
    async fn lookup_namespace(&self, name: NamespaceName) -> Result<NamespaceId, ExecutionError>;
    async fn reap_namespaces(&self, now: TimestampMillis) -> Result<(), ExecutionError>;
    async fn delete_namespace(&self, name: NamespaceName) -> Result<(), ExecutionError>;
    async fn register_endpoint(
        &self,
        namespace: NamespaceId,
        definition: EndpointDefinition,
        flags: RegisterFlags,
    ) -> Result<Registered, ExecutionError>;
    async fn list_rules(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<crate::rules::ConcurrencyRule>, ExecutionError>;
    async fn put_rule(
        &self,
        namespace: NamespaceId,
        rule: crate::rules::ConcurrencyRule,
    ) -> Result<(), ExecutionError>;
    async fn delete_rule(
        &self,
        namespace: NamespaceId,
        pattern: String,
    ) -> Result<(), ExecutionError>;
    async fn list_services(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<ServiceRecord>, ExecutionError>;
    async fn list_endpoints(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<EndpointRecord>, ExecutionError>;
    async fn retire_endpoint(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<(), ExecutionError>;
}

#[async_trait]
impl<P: ExecutionPort + 'static> ExecutionOperations for ExecutionStore<P> {
    fn with_local_wake(&self, wake: super::LocalWake) -> std::sync::Arc<dyn ExecutionOperations> {
        std::sync::Arc::new(Self {
            port: self.port.clone(),
            local_wake: Some(wake),
        })
    }

    async fn probe_inbound(
        &self,
        addresses: &[ExecutionAddress],
    ) -> Result<super::InboundProbe, ExecutionError> {
        self.probe_inbound(addresses).await
    }
    async fn control(
        &self,
        address: ExecutionAddress,
        action: super::Control,
        now: TimestampMillis,
        local: Option<NodeIncarnation>,
    ) -> Result<(super::ControlOutcome, Option<super::Takeover>), ExecutionError> {
        measure(
            ExecutionOperation::Control,
            self.control_local(address, action, now, None, local),
        )
        .await
    }
    async fn restart_input(
        &self,
        address: ExecutionAddress,
    ) -> Result<(ExecutionRecord, crate::wire::Frame), ExecutionError> {
        self.restart_input(address).await
    }
    async fn owner_record(&self, fence: ExecutionFence) -> Result<ExecutionRecord, ExecutionError> {
        self.owner_record(fence).await
    }
    async fn find_record(
        &self,
        address: ExecutionAddress,
    ) -> Result<ExecutionRecord, ExecutionError> {
        self.find_record(address).await
    }
    async fn scan_shard(
        &self,
        shard: Shard,
        after: Option<NamespaceId>,
        capacity: usize,
        now: TimestampMillis,
    ) -> Result<ShardScan, ExecutionError> {
        self.scan_shard(shard, after, capacity, now).await
    }
    async fn retire_idle_hint(
        &self,
        shard: Shard,
        idle: Option<NamespaceId>,
    ) -> Result<(), ExecutionError> {
        self.retire_idle_hint(shard, idle).await
    }
    async fn register_node(&self, now: TimestampMillis) -> Result<NodeIncarnation, ExecutionError> {
        measure(ExecutionOperation::Register, self.register_node(now)).await
    }
    async fn heartbeat(
        &self,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<super::MembershipView, ExecutionError> {
        measure(ExecutionOperation::Lease, self.heartbeat(node, now)).await
    }
    async fn acquire_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<bool, ExecutionError> {
        measure(
            ExecutionOperation::Lease,
            self.acquire_shard(shard, node, now),
        )
        .await
    }
    async fn release_shard(
        &self,
        shard: Shard,
        node: NodeIncarnation,
    ) -> Result<(), ExecutionError> {
        measure(ExecutionOperation::Lease, self.release_shard(shard, node)).await
    }
    async fn fire_timer(
        &self,
        timer: DueTimer,
        now: TimestampMillis,
        version: Option<ReadVersion>,
        local: Option<NodeIncarnation>,
    ) -> Result<Option<Takeover>, ExecutionError> {
        let operation = if timer.kind == crate::execution_transition::TimerKind::OwnerLease {
            ExecutionOperation::LeaseExpire
        } else {
            ExecutionOperation::TimerFire
        };
        measure(operation, self.fire_timer(timer, now, version, local)).await
    }
    async fn commit_claim_at(
        &self,
        address: ExecutionAddress,
        stamp: [u8; 12],
        node: NodeIncarnation,
        pin: EndpointPin,
        now: TimestampMillis,
        version: Option<ReadVersion>,
    ) -> Result<Option<Takeover>, ExecutionError> {
        measure(
            ExecutionOperation::Claim,
            self.commit_claim_at(address, stamp, node, pin, now, version),
        )
        .await
    }
    fn wake_board(&self) -> Option<std::sync::Arc<storage_common::wake::WakeBoard>> {
        self.port.wake_board()
    }
    async fn lookup_pinned(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<EndpointRecord, ExecutionError> {
        self.lookup_pinned(namespace, id).await
    }
    async fn lookup_service(
        &self,
        namespace: NamespaceId,
        name: ServiceName,
    ) -> Result<(ServiceRecord, EndpointRecord), ExecutionError> {
        self.lookup_service(namespace, name).await
    }
    async fn commit_start(&self, plan: StartPlan) -> Result<StartCommitted, ExecutionError> {
        measure(ExecutionOperation::Start, self.commit_start(plan)).await
    }
    async fn commit_flush(&self, plan: FlushPlan) -> Result<FlushReceipt, ExecutionError> {
        let operation = if plan.inbox.is_some() && plan.operation == ExecutionOperation::Flush {
            ExecutionOperation::Absorb
        } else {
            plan.operation
        };
        let success = match plan.phase {
            crate::execution_record::ExecutionPhase::Paused
            | crate::execution_record::ExecutionPhase::PausedAdmission => ExecutionOutcome::Paused,
            crate::execution_record::ExecutionPhase::BackingOff(_) => ExecutionOutcome::Backoff,
            _ => ExecutionOutcome::Ok,
        };
        measure_outcome(operation, success, self.commit_flush(plan)).await
    }
    async fn load_owned(
        &self,
        takeover: super::Takeover,
    ) -> Result<super::OwnedExecution, ExecutionError> {
        self.load_owned(takeover).await
    }
    async fn complete_callback(
        &self,
        namespace: NamespaceId,
        id: crate::execution_id::CallbackId,
        result: Result<bytes::Bytes, crate::wire::Failure>,
        local: Option<(NodeIncarnation, TimestampMillis)>,
    ) -> Result<Option<Takeover>, ExecutionError> {
        measure(
            ExecutionOperation::Notify,
            self.complete_callback(namespace, id, result, local),
        )
        .await
    }
    async fn find_output(&self, address: ExecutionAddress) -> Result<OutputState, ExecutionError> {
        self.find_output(address).await
    }
    async fn create_namespace(&self, name: NamespaceName) -> Result<NamespaceId, ExecutionError> {
        self.create_namespace(name).await
    }
    async fn lookup_namespace_access(
        &self,
        name: NamespaceName,
    ) -> Result<crate::namespace::NamespaceAccess, ExecutionError> {
        self.lookup_namespace_access(name).await
    }
    async fn lookup_namespace(&self, name: NamespaceName) -> Result<NamespaceId, ExecutionError> {
        self.lookup_namespace(name).await
    }
    async fn reap_namespaces(&self, now: TimestampMillis) -> Result<(), ExecutionError> {
        self.reap_namespaces(now).await
    }
    async fn delete_namespace(&self, name: NamespaceName) -> Result<(), ExecutionError> {
        self.delete_namespace(name).await
    }
    async fn register_endpoint(
        &self,
        namespace: NamespaceId,
        definition: EndpointDefinition,
        flags: RegisterFlags,
    ) -> Result<Registered, ExecutionError> {
        self.register_endpoint(namespace, definition, flags).await
    }
    async fn list_rules(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<crate::rules::ConcurrencyRule>, ExecutionError> {
        self.list_rules(namespace).await
    }
    async fn put_rule(
        &self,
        namespace: NamespaceId,
        rule: crate::rules::ConcurrencyRule,
    ) -> Result<(), ExecutionError> {
        self.put_rule(namespace, rule).await
    }
    async fn delete_rule(
        &self,
        namespace: NamespaceId,
        pattern: String,
    ) -> Result<(), ExecutionError> {
        self.delete_rule(namespace, pattern).await
    }
    async fn list_services(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<ServiceRecord>, ExecutionError> {
        self.list_services(namespace).await
    }
    async fn list_endpoints(
        &self,
        namespace: NamespaceId,
    ) -> Result<Vec<EndpointRecord>, ExecutionError> {
        self.list_endpoints(namespace).await
    }
    async fn retire_endpoint(
        &self,
        namespace: NamespaceId,
        id: EndpointId,
    ) -> Result<(), ExecutionError> {
        self.retire_endpoint(namespace, id).await
    }
}
