use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use execution_provider::{
    endpoint::{EndpointConnection, EndpointDefinition, EndpointRecord},
    errors::{EndpointFault, ExecutionError},
    execution_id::EndpointId,
    execution_store::{ExecutionOperations, RegisterFlags, Registered},
    namespace::{NamespaceId, NamespaceName},
    service_definition::ServiceRecord,
};
use storage_common::telemetry::{ExecutionOperation, ExecutionOutcome, record_execution_operation};

use crate::{
    catalog_cache::CatalogCache, constants::SHUTDOWN_GRACE, discovery_client::DiscoveryClient,
    request_signer::RequestSigner,
};

pub struct ExecutionSettings {
    pub permits: std::num::NonZeroU32,
    pub endpoint_http2_connections: std::num::NonZeroU8,
    pub endpoint_in_flight: std::num::NonZeroU32,
    pub retry: execution_provider::retry_policy::ResolvedRetryPolicy,
    pub inactivity: Duration,
    pub disable_eager_state: bool,
}

impl Default for ExecutionSettings {
    fn default() -> Self {
        use std::num::NonZeroU32;

        use execution_provider::retry_policy::ResolvedRetryPolicy;
        Self {
            permits: NonZeroU32::new(10_000).unwrap_or(NonZeroU32::MIN),
            endpoint_http2_connections: std::num::NonZeroU8::MIN,
            endpoint_in_flight: NonZeroU32::new(1_000).unwrap_or(NonZeroU32::MIN),
            retry: ResolvedRetryPolicy::resolve(None, None),
            inactivity: Duration::from_secs(60),
            disable_eager_state: false,
        }
    }
}

pub struct ExecutionService {
    pub(crate) store: Arc<dyn ExecutionOperations>,
    pub(crate) catalog: Arc<CatalogCache>,
    pub(crate) invoker: Arc<crate::invoker::Invoker>,
    pub(crate) runner: std::sync::OnceLock<crate::shard_runner::Runner>,
    discovery: DiscoveryClient,
    signer: Arc<RequestSigner>,
    default_namespace: Option<NamespaceName>,
}

impl ExecutionService {
    pub async fn try_new(
        store: Arc<dyn ExecutionOperations>,
        signer: RequestSigner,
        default_namespace: Option<NamespaceName>,
        settings: ExecutionSettings,
    ) -> Result<Self, ExecutionError> {
        let dispatch = Arc::new(crate::wake_dispatch::WakeDispatch::default());
        let store = store.with_local_wake(dispatch.local_wake());
        let node = store
            .register_node(storage_types::TimestampMillis::now())
            .await?;
        let signer = Arc::new(signer);
        let catalog = Arc::new(CatalogCache::new(Arc::clone(&store)));
        Ok(Self {
            runner: Default::default(),
            invoker: Arc::new(crate::invoker::Invoker::new(
                store.clone(),
                signer.clone(),
                catalog.clone(),
                node,
                settings,
                dispatch,
            )),
            catalog,
            store,
            signer,
            default_namespace,
            discovery: DiscoveryClient::try_new()?,
        })
    }

    pub async fn resolve_limits(
        &self,
        namespace: NamespaceId,
        scope: Option<&str>,
        limit_key: Option<&str>,
    ) -> Result<Vec<execution_provider::rules::RuleLimit>, ExecutionError> {
        let Some(scope) = scope else {
            return Ok(Vec::new());
        };
        let rules = self.catalog.get_rules(namespace).await?;
        execution_provider::rules::resolve(scope, limit_key, &rules)
    }

    pub async fn put_rule(
        &self,
        name: NamespaceName,
        rule: execution_provider::rules::ConcurrencyRule,
    ) -> Result<(), ExecutionError> {
        let namespace = self.namespace_id(name).await?;
        let result = self.store.put_rule(namespace, rule).await;
        self.catalog.invalidate_rules(namespace);
        result
    }

    pub async fn delete_rule(
        &self,
        name: NamespaceName,
        pattern: String,
    ) -> Result<(), ExecutionError> {
        let namespace = self.namespace_id(name).await?;
        let result = self.store.delete_rule(namespace, pattern).await;
        self.catalog.invalidate_rules(namespace);
        result
    }

    pub async fn complete_callback(
        &self,
        namespace: NamespaceName,
        id: execution_provider::execution_id::CallbackId,
        result: Result<bytes::Bytes, execution_provider::wire::Failure>,
    ) -> Result<(), ExecutionError> {
        let namespace = self.namespace_id(namespace).await?;
        let local = self.invoker.slots.clone().try_acquire_owned().ok();
        let takeover = self
            .store
            .complete_callback(
                namespace,
                id,
                result,
                local
                    .as_ref()
                    .map(|_| (self.invoker.node, storage_types::TimestampMillis::now())),
            )
            .await?;
        self.invoker
            .signal(execution_provider::execution_address::ExecutionAddress {
                namespace,
                id: id.execution(),
            });
        if let Some((next, permit)) = takeover.zip(local) {
            self.invoker.follow_up(next, permit).await;
        }
        Ok(())
    }

    pub fn start_workers(&self) {
        self.invoker.unless_stopping(|| {
            self.runner
                .get_or_init(|| crate::shard_runner::start(Arc::downgrade(&self.invoker)));
        });
    }

    pub fn default_namespace(&self) -> Option<NamespaceName> {
        self.default_namespace.clone()
    }

    pub async fn create_namespace(
        &self,
        name: NamespaceName,
    ) -> Result<NamespaceId, ExecutionError> {
        self.store.create_namespace(name).await
    }

    pub async fn delete_namespace(&self, name: NamespaceName) -> Result<(), ExecutionError> {
        self.store.delete_namespace(name.clone()).await?;
        self.catalog.invalidate(&name);
        Ok(())
    }

    pub async fn register_endpoint(
        &self,
        name: NamespaceName,
        connection: EndpointConnection,
        flags: RegisterFlags,
    ) -> Result<Registered, ExecutionError> {
        let started = Instant::now();
        let result = async {
            let namespace = self.catalog.get_namespace(&name).await?;
            let manifest = tokio::time::timeout(
                Duration::from_secs(60),
                self.discovery.fetch(&connection, &self.signer),
            )
            .await
            .map_err(|_| EndpointFault::Transport)??;
            let definition = EndpointDefinition::try_from_manifest(manifest, connection)?;
            let registered = self
                .store
                .register_endpoint(namespace, definition, flags)
                .await?;
            if !flags.dry_run {
                self.catalog.invalidate_namespace(namespace);
            }
            Ok(registered)
        }
        .await;
        let outcome = match &result {
            Ok(_) => ExecutionOutcome::Ok,
            Err(ExecutionError::UnknownOutcome) => ExecutionOutcome::UnknownCommit,
            Err(ExecutionError::EndpointUnavailable(_)) => ExecutionOutcome::EndpointError,
            Err(_) => ExecutionOutcome::ProtocolError,
        };
        record_execution_operation(ExecutionOperation::Register, outcome, started.elapsed());
        result
    }

    pub async fn list_endpoints(
        &self,
        name: NamespaceName,
    ) -> Result<Vec<EndpointRecord>, ExecutionError> {
        self.store
            .list_endpoints(self.catalog.get_namespace(&name).await?)
            .await
    }

    pub async fn list_services(
        &self,
        name: NamespaceName,
    ) -> Result<Vec<ServiceRecord>, ExecutionError> {
        self.store
            .list_services(self.catalog.get_namespace(&name).await?)
            .await
    }

    pub async fn retire_endpoint(
        &self,
        name: NamespaceName,
        id: EndpointId,
    ) -> Result<(), ExecutionError> {
        let namespace = self.catalog.get_namespace(&name).await?;
        self.store.retire_endpoint(namespace, id).await?;
        self.catalog.invalidate_namespace(namespace);
        Ok(())
    }
}

impl ExecutionService {
    pub async fn shutdown(&self) {
        let runs = self.invoker.stop();
        let _ = tokio::time::timeout(SHUTDOWN_GRACE, async {
            let release = async {
                if let Some(runner) = self.runner.get() {
                    runner.shutdown().await;
                }
            };
            tokio::join!(release, drain(runs));
        })
        .await;
    }
}

async fn drain(mut runs: tokio::task::JoinSet<()>) {
    while runs.join_next().await.is_some() {}
}
