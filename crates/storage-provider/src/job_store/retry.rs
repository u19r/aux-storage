use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use scheduled_bg_jobs::store::{CommitOutcome, StoreCapabilities, StoreTransaction};
use storage_common::native_admission::NativeAdmission;
use storage_types::{StorageError, StorageResult};

use super::{ContractErrorSlot, run_native_job_attempt};
use crate::RawOrderedJobStoreError;

/// Give each replay a fresh admitted native attempt with the original command.
pub async fn commit_native_job<B, F, Fut>(
    backend: &Arc<B>,
    capabilities: &StoreCapabilities,
    admission: &OnceLock<Arc<dyn NativeAdmission>>,
    transaction: StoreTransaction,
    commit: F,
) -> Result<CommitOutcome, RawOrderedJobStoreError>
where
    B: Send + Sync + 'static,
    F: Fn(Arc<B>, StoreTransaction, ContractErrorSlot, NonZeroUsize) -> Fut + Copy + Send + 'static,
    Fut: Future<Output = StorageResult<CommitOutcome>> + Send + 'static,
{
    let max_value_bytes = capabilities.max_value_bytes();
    settle_native_commit(capabilities.max_transaction_duration(), move |remaining| {
        let transaction = transaction.clone();
        let backend = Arc::clone(backend);
        run_native_job_attempt(remaining, admission.get().cloned(), move |slot| {
            commit(backend, transaction, slot, max_value_bytes)
        })
    })
    .await
}

/// Retry only native attempts known to have aborted. An ambiguous settlement
/// stays unknown so the caller can resolve it through the common command
/// journal.
pub async fn settle_native_commit<F, Fut>(
    duration: Duration,
    mut attempt: F,
) -> Result<CommitOutcome, RawOrderedJobStoreError>
where
    F: FnMut(Duration) -> Fut,
    Fut: Future<Output = Result<CommitOutcome, RawOrderedJobStoreError>>,
{
    let deadline = Instant::now()
        .checked_add(duration)
        .ok_or_else(|| StorageError::validation("scheduled-job duration cannot form a deadline"))?;
    for _ in 0..8 {
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Err(RawOrderedJobStoreError::Timeout);
        };
        match attempt(remaining).await {
            Err(RawOrderedJobStoreError::Backend(error))
                if error.attempt_kind() == Some(storage_types::AttemptKind::Conflict) => {}
            Err(RawOrderedJobStoreError::Backend(error)) if error.is_commit_unknown() => {
                return Ok(CommitOutcome::Unknown);
            }
            result => return result,
        }
    }
    Err(StorageError::service_unavailable(1).into())
}
