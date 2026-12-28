//! Discard only an offline, incomplete inspection owned by this result.

use std::path::Path;

use super::{
    Result,
    inspection::{self, Phase},
    recovery_error,
};

pub(super) async fn run(result: &Path, execute: bool) -> Result<()> {
    let _lock = inspection::open_result(result)?;
    let mut progress = inspection::read_progress(result)?;
    if std::fs::canonicalize(result)
        .map_err(|_| recovery_error("result directory could not be resolved"))?
        != progress.inspection.result_directory
    {
        return Err(recovery_error(
            "result directory differs from the inspection reservation",
        ));
    }
    if matches!(progress.phase, Phase::Complete | Phase::Discarded) {
        return Err(recovery_error(
            "completed or discarded results cannot authorize discard",
        ));
    }
    let (config, checksum) = inspection::load_destination(&progress.destination_config)?;
    if checksum != progress.inspection.destination_config_sha256 {
        return Err(recovery_error(
            "destination configuration checksum differs from result",
        ));
    }
    let settings = config
        .root
        .features
        .backends
        .foundationdb
        .as_ref()
        .ok_or_else(|| recovery_error("FoundationDB backend is required"))?;
    let backend = inspection::open_backend(settings).await?;
    let expected_database_id = progress.destination_database_id.map(uuid::Uuid::into_bytes);
    if !execute {
        let observed = backend
            .observe_inspection()
            .await
            .map_err(|_| recovery_error("inspection reservation observation failed"))?;
        observed
            .require_incomplete(&progress.inspection, expected_database_id)
            .map_err(|_| {
                recovery_error(
                    "inspection reservation is missing, complete, unrelated, or has uncertain \
                     bootstrap state; nothing was removed",
                )
            })?;
        println!(
            "incomplete inspection ownership validated; no destination keys removed; use \
             --execute to discard"
        );
        return Ok(());
    }
    backend
        .discard_inspection(&progress.inspection, expected_database_id)
        .await
        .map_err(|error| {
            if error.is_commit_unknown() {
                recovery_error(
                    "discard commit outcome is unknown; preserve the result and inspect the \
                     namespace before another action",
                )
            } else {
                recovery_error(
                    "inspection state changed or discard failed; preserve the result and recheck",
                )
            }
        })?;
    progress.phase = Phase::Discarded;
    inspection::write_progress(result, &progress).map_err(|_| {
        recovery_error(
            "inspection namespace was discarded, but local result progress could not be \
             published; preserve the result",
        )
    })?;
    println!("incomplete inspection namespace discarded; source and routing were not changed");
    Ok(())
}
