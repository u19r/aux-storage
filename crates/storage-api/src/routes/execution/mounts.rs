use std::{path::Path, sync::Arc, time::Duration};

use config::{ExecutionConfig, RouteMount};
use execution::{ExecutionService, request_signer::RequestSigner};
use execution_provider::namespace::NamespaceName;
use storage::DatabaseManager;
use storage_types::{StorageError, StorageResult};
use tower_http::cors::CorsLayer;

use crate::service_host::{ListenerSpec, ListenerTransport};

pub(crate) async fn mount(
    specs: &mut Vec<ListenerSpec>,
    database: &DatabaseManager,
    config: &ExecutionConfig,
    cors: CorsLayer,
) -> StorageResult<Option<Arc<ExecutionService>>> {
    if !config.enabled {
        return Ok(None);
    }
    let store = database
        .execution_store()
        .ok_or_else(|| StorageError::validation("execution requires a native store"))?;
    let signer = RequestSigner::load(config.request_identity_key_file.as_deref().map(Path::new))
        .await
        .map_err(|_| StorageError::validation("failed to load execution signing key"))?;
    let default = config
        .default_namespace
        .clone()
        .map(NamespaceName::try_new)
        .transpose()
        .map_err(|_| StorageError::validation("invalid execution default namespace"))?;
    let service = Arc::new(
        ExecutionService::try_new(store, signer, default.clone(), settings(config))
            .await
            .map_err(|_| StorageError::internal("failed to construct execution client"))?,
    );
    if let Some(name) = default {
        service
            .create_namespace(name)
            .await
            .map_err(|_| StorageError::internal("default execution namespace unavailable"))?;
    }
    let ingress = super::ingress::router(Arc::clone(&service));
    for (mount, router) in [
        (&config.admin, super::admin::router(service.clone())),
        (&config.ingress, ingress),
    ] {
        let router = router.layer(cors.clone());
        match mount {
            RouteMount::Path { path } => {
                let primary = &mut specs[0].router;
                *primary = std::mem::take(primary).nest(path, router);
            }
            RouteMount::Listener {
                bind_addr,
                transport: config::ListenerTransport::Tcp,
            } => {
                let address = bind_addr
                    .parse()
                    .map_err(|_| StorageError::validation("invalid execution bind address"))?;
                specs.push(ListenerSpec {
                    router,
                    address,
                    transport: ListenerTransport::Tcp,
                });
            }
            RouteMount::Listener {
                bind_addr,
                transport:
                    config::ListenerTransport::Quic {
                        certificate_file,
                        private_key_file,
                    },
            } => {
                let address = bind_addr
                    .parse()
                    .map_err(|_| StorageError::validation("invalid execution bind address"))?;
                specs.push(ListenerSpec {
                    router,
                    address,
                    transport: ListenerTransport::Quic {
                        certificate_file: certificate_file.clone(),
                        private_key_file: private_key_file.clone(),
                    },
                });
            }
        }
    }
    Ok(Some(service))
}

pub(super) fn settings(config: &config::ExecutionConfig) -> execution::ExecutionSettings {
    use execution_provider::{
        retry_policy::ResolvedRetryPolicy, service_definition::RetryLimitAction,
    };
    let default = execution::ExecutionSettings::default();
    let millis = |value: Option<u64>, default| value.map_or(default, Duration::from_millis);
    execution::ExecutionSettings {
        permits: config.invoker_permits,
        endpoint_http2_connections: config.endpoint_http2_connections,
        endpoint_in_flight: config.endpoint_in_flight,
        disable_eager_state: config.disable_eager_state,
        inactivity: millis(config.default_inactivity_timeout_ms, default.inactivity),
        retry: ResolvedRetryPolicy {
            initial: millis(
                config.default_retry_initial_interval_ms,
                default.retry.initial,
            ),
            maximum: millis(config.default_retry_max_interval_ms, default.retry.maximum),
            factor: config.default_retry_factor.unwrap_or(default.retry.factor),
            attempts: config
                .default_retry_max_attempts
                .map_or(default.retry.attempts, |value| value.get()),
            on_limit: match config.default_retry_on_max_attempts {
                Some(config::RetryLimitAction::Kill) => RetryLimitAction::Kill,
                Some(config::RetryLimitAction::Pause) => RetryLimitAction::Pause,
                None => default.retry.on_limit,
            },
        },
    }
}
