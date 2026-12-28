//! Checked inspection destination and private, exclusively held result record.

use std::{
    fs,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

use kv_backend::foundationdb::{FoundationDbBackend, FoundationDbOptions, InspectionProof};
use serde::{Deserialize, Serialize};

use super::{Result, digest, recovery_error};

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Phase {
    Bootstrap,
    CreatingTable,
    Copying,
    Verifying,
    Complete,
    Discarded,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Progress {
    pub schema_version: u32,
    pub inspection: InspectionProof,
    pub destination_config: PathBuf,
    pub isolation_evidence: String,
    pub source_ttl: storage_types::TimeToLiveDescription,
    pub phase: Phase,
    pub completed_pages: u64,
    pub destination_database_id: Option<uuid::Uuid>,
}

pub(super) fn load_destination(path: &Path) -> Result<(Arc<config::Config>, String)> {
    let checksum = digest(
        &fs::read(path)
            .map_err(|_| recovery_error("destination configuration could not be read"))?,
    );
    let config = config::load(path).map_err(|_| {
        recovery_error("destination configuration could not be loaded or is invalid")
    })?;
    if checksum
        != digest(
            &fs::read(path)
                .map_err(|_| recovery_error("destination configuration could not be read"))?,
        )
    {
        return Err(recovery_error(
            "destination configuration changed while loading",
        ));
    }
    if config.root.features.storage_connections.is_some()
        || !config.root.features.regional_connections.is_empty()
    {
        return Err(recovery_error(
            "inspection requires a single unpaired FoundationDB connection",
        ));
    }
    let backends = &config.root.features.backends;
    if backends.sqlite.is_some()
        || backends.postgres.is_some()
        || backends.turso.is_some()
        || backends.rocksdb.is_some()
        || backends.remote.is_some()
    {
        return Err(recovery_error(
            "inspection requires only a FoundationDB backend",
        ));
    }
    let settings = backends
        .foundationdb
        .as_ref()
        .ok_or_else(|| recovery_error("FoundationDB backend is required"))?;
    if settings.cache_read_version_ms != 0 {
        return Err(recovery_error("recovery requires cache_read_version_ms=0"));
    }
    if settings
        .subspace_prefix
        .as_deref()
        .is_none_or(str::is_empty)
    {
        return Err(recovery_error(
            "inspection requires an explicit dedicated subspace_prefix",
        ));
    }
    Ok((config, checksum))
}

pub(super) async fn open_backend(
    settings: &config::FoundationdbBackendConfig,
) -> Result<FoundationDbBackend> {
    FoundationDbBackend::initialize(FoundationDbOptions {
        cluster_file: settings.cluster_file.as_deref(),
        subspace_prefix: settings.subspace_prefix.as_deref().map(str::as_bytes),
        tenant_name: settings.tenant_name.as_deref().map(str::as_bytes),
        cache_read_version_ms: 0,
        reply_byte_limit: settings.reply_byte_limit,
        transaction_byte_limit: settings.transaction_byte_limit,
        report_conflicting_keys: false,
        attempt_deadlines: Default::default(),
    })
    .await
    .map_err(|_| recovery_error("destination FoundationDB connection failed"))
}

pub(super) fn create_result(directory: &Path) -> Result<fs::File> {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(directory)
        .map_err(|_| recovery_error("result directory could not be created"))?;
    let file = fs::OpenOptions::new()
        .write(true)
        .read(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join("restore.lock"))
        .map_err(|_| recovery_error("result lock could not be created"))?;
    lock_result(file)
}

pub(super) fn open_result(directory: &Path) -> Result<fs::File> {
    let file = fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(directory.join("restore.lock"))
        .map_err(|_| recovery_error("result lock is missing or inaccessible"))?;
    lock_result(file)
}

fn lock_result(file: fs::File) -> Result<fs::File> {
    file.try_lock()
        .map_err(|_| recovery_error("result is in use; stop the restore before discarding"))?;
    Ok(file)
}

pub(super) fn read_progress(directory: &Path) -> Result<Progress> {
    let path = directory.join("progress.json");
    let metadata =
        fs::symlink_metadata(&path).map_err(|_| recovery_error("result record is missing"))?;
    if !metadata.file_type().is_file() || metadata.len() > 64 * 1024 {
        return Err(recovery_error("result record type or size is invalid"));
    }
    let progress: Progress = serde_json::from_slice(
        &fs::read(path).map_err(|_| recovery_error("result record could not be read"))?,
    )
    .map_err(|_| recovery_error("result record is invalid"))?;
    if progress.schema_version != 2
        || progress.isolation_evidence.trim().is_empty()
        || progress.inspection.inspection_id.is_nil()
    {
        return Err(recovery_error(
            "result record does not identify an isolated inspection",
        ));
    }
    Ok(progress)
}

pub(super) fn write_progress(directory: &Path, progress: &Progress) -> Result<()> {
    let temporary = directory.join("progress.pending");
    let bytes = serde_json::to_vec_pretty(progress)
        .map_err(|_| recovery_error("result record encoding failed"))?;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| recovery_error("result record could not be opened"))?;
    std::io::Write::write_all(&mut file, &bytes)
        .map_err(|_| recovery_error("result record could not be written"))?;
    file.sync_all()
        .map_err(|_| recovery_error("result record could not be synchronized"))?;
    fs::rename(temporary, directory.join("progress.json"))
        .map_err(|_| recovery_error("result record could not be published"))?;
    fs::File::open(directory)
        .and_then(|file| file.sync_all())
        .map_err(|_| recovery_error("result directory could not be synchronized"))?;
    Ok(())
}
