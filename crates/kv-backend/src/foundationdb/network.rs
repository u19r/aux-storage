use std::sync::{Arc, Mutex, OnceLock};

use foundationdb::{Database, api::FdbApiBuilder, options::NetworkOption};
use storage_types::{StorageError, StorageResult, context::ErrorContext as _};

use super::error::map_operation_error;

static NETWORK_POLICY: OnceLock<NetworkPolicy> = OnceLock::new();
static NETWORK_INIT: Mutex<()> = Mutex::new(());

/// Stop and join the process network after all application runtimes and native
/// handles have dropped, before C++ exit handlers destroy client monitor state.
/// This is terminal once the network has started; repeated shutdown is safe.
pub fn shutdown_foundationdb_network() -> StorageResult<()> {
    let observation = super::shutdown_observation::complete_observation();
    let shutdown = foundationdb::api::stop_network().map_err(map_operation_error);
    observation.and(shutdown)
}

/// Process network options. FoundationDB applies them once, before the
/// network starts, for every database of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct NetworkPolicy {
    pub(super) cache_read_version_ms: u16,
    /// Client `reply_byte_limit` knob: the most bytes of one range reply.
    pub(super) reply_byte_limit: u32,
}

pub(super) fn ensure_network(policy: NetworkPolicy) -> StorageResult<()> {
    let limits = storage_types::FOUNDATIONDB_MIN_REPLY_BYTE_LIMIT
        ..=storage_types::FOUNDATIONDB_MAX_REPLY_BYTE_LIMIT;
    if !limits.contains(&policy.reply_byte_limit) {
        return Err(StorageError::validation(format!(
            "FoundationDB reply_byte_limit must be between {} and {}",
            limits.start(),
            limits.end()
        )));
    }
    if let Some(existing) = NETWORK_POLICY.get() {
        return validate_policy(*existing, policy);
    }
    let _initializing = NETWORK_INIT
        .lock()
        .map_err(|_| StorageError::internal("FoundationDB network initialization lock poisoned"))?;
    if let Some(existing) = NETWORK_POLICY.get() {
        return validate_policy(*existing, policy);
    }
    let builder = FdbApiBuilder::default()
        .build()
        .map_err(map_operation_error)?
        .set_option(NetworkOption::Knob(format!(
            "reply_byte_limit={}",
            policy.reply_byte_limit
        )))
        .map_err(map_operation_error)?;
    let builder = if policy.cache_read_version_ms == 0 {
        builder
    } else {
        let seconds = format!(
            "{}.{:03}",
            policy.cache_read_version_ms / 1000,
            policy.cache_read_version_ms % 1000
        );
        builder
            .set_option(NetworkOption::DisableClientBypass)
            .map_err(map_operation_error)?
            .set_option(NetworkOption::Knob(format!(
                "max_version_cache_lag={seconds}"
            )))
            .map_err(map_operation_error)?
    };
    builder.boot().map_err(map_operation_error)?;
    NETWORK_POLICY
        .set(policy)
        .map_err(|_| StorageError::internal("FoundationDB network already initialized"))
}

/// The first backend of the process sets the knobs. A later reply limit that
/// differs keeps the first one and logs a warning; a later read-version cache
/// age that differs is an error, because it changes write validation.
fn validate_policy(existing: NetworkPolicy, requested: NetworkPolicy) -> StorageResult<()> {
    if requested.reply_byte_limit != existing.reply_byte_limit {
        tracing::warn!(
            requested = requested.reply_byte_limit,
            applied = existing.reply_byte_limit,
            "FoundationDB reply_byte_limit differs from the process network; the first value \
             applies"
        );
    }
    if requested.cache_read_version_ms == 0
        || requested.cache_read_version_ms == existing.cache_read_version_ms
    {
        return Ok(());
    }
    Err(StorageError::validation(
        "FoundationDB cache_read_version_ms differs from the process network policy",
    ))
}

/// The multiversion client assigns consecutive opens to different workers.
/// Keep each backend's opens together even when two backends start
/// concurrently.
pub(super) fn open_databases(
    cluster_file: Option<&str>,
) -> StorageResult<(Arc<Database>, Vec<Arc<Database>>)> {
    let count = match std::env::var("FDB_NETWORK_OPTION_CLIENT_THREADS_PER_VERSION") {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=1024).contains(n)),
        Err(std::env::VarError::NotPresent) => Some(1),
        Err(std::env::VarError::NotUnicode(_)) => None,
    }
    .ok_or_else(|| StorageError::validation("invalid FoundationDB client thread count"))?;
    let _opening = NETWORK_INIT
        .lock()
        .map_err(|_| StorageError::internal("FoundationDB network initialization lock poisoned"))?;
    let open = || {
        let database = match cluster_file {
            Some(path) => Database::from_path(path),
            None => Database::default(),
        }
        .map_err(map_operation_error)
        .context("open FoundationDB database")?;
        let database = Arc::new(database);
        super::shutdown_observation::register_database(&database)?;
        Ok::<_, StorageError>(database)
    };
    Ok((
        open()?,
        (1..count).map(|_| open()).collect::<StorageResult<_>>()?,
    ))
}

/// Verify the active protocol's thread without exposing the connection record.
pub(super) async fn client_thread(database: &Database) -> StorageResult<u64> {
    let status = database
        .get_client_status()
        .await
        .map_err(map_operation_error)?;
    let status: serde_json::Value = serde_json::from_slice(&status)
        .map_err(|_| StorageError::internal("invalid FoundationDB client status"))?;
    status["AvailableClients"]
        .as_array()
        .and_then(|clients| {
            clients
                .iter()
                .find(|c| c["ProtocolVersion"] == status["ProtocolVersion"])
        })
        .and_then(|client| client["ThreadIndex"].as_u64())
        .ok_or_else(|| {
            StorageError::internal("FoundationDB did not report an active client thread")
        })
}
