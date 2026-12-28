//! Durable execution over the configured storage backend.
//!
//! A native backend runs the engine in this process and calls the handlers
//! directly. A remote backend uses the execution routes of the Aux Storage
//! service that owns the data. The caller's code is the same for both.
use std::{path::Path, sync::Arc};

pub use ::execution::ExecutionSettings;
use ::execution::{ExecutionService, request_signer::RequestSigner};
use execution_remote::RemoteExecutions;
pub use execution_remote::{HandlerListenerSettings, RemoteExecutionSettings};
pub use execution_sdk::*;
use storage_types::{StorageError, StorageResult};

use crate::DatabaseManager;

/// Settings for both kinds of backend. [`open`] uses the part that applies.
#[derive(Default)]
pub struct ExecutionConfig {
    pub engine: ExecutionSettings,
    /// Signs requests from the engine to HTTP endpoints.
    pub request_identity_key_file: Option<String>,
    /// Required when the storage backend is remote.
    pub remote: Option<RemoteExecutionSettings>,
}

/// Opens durable execution on the default connection of `database`.
///
/// Call [`Executions::shutdown`] before the background services of `database`
/// stop. Every process that opens one native database can run any of its
/// executions, so each must serve the same endpoint names.
pub async fn open(
    database: &DatabaseManager,
    config: ExecutionConfig,
) -> StorageResult<Arc<dyn Executions>> {
    let Some(store) = database.execution_store() else {
        let settings = config.remote.ok_or_else(|| {
            StorageError::validation("execution on a remote store requires remote settings")
        })?;
        let executions = RemoteExecutions::connect(settings).await.map_err(|_| {
            StorageError::validation("invalid remote execution address or handler listener")
        })?;
        return Ok(Arc::new(executions));
    };
    let signer = RequestSigner::load(config.request_identity_key_file.as_deref().map(Path::new))
        .await
        .map_err(|_| StorageError::validation("failed to load execution signing key"))?;
    let service = ExecutionService::try_new(store, signer, None, config.engine)
        .await
        .map_err(|_| StorageError::internal("failed to open the execution engine"))?;
    service.start_workers();
    Ok(Arc::new(service))
}
