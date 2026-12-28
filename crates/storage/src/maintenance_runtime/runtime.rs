use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bg_jobs_tokio::{JobRuntime, WaitOutcome};
use scheduled_bg_jobs::{
    DriveBudget, DriveBudgetInput, Namespace, OwnerId, QueueSelection, Timestamp,
};
use storage_common::DatabaseJobIntervals;
use storage_types::{StorageError, StorageResult};

use super::catalog::MaintenanceJobCatalog;
use crate::{
    ScheduledJobStore, ScheduledJobStoreError,
    constants::{
        MAINTENANCE_DRIVER_CLAIMS, MAINTENANCE_DRIVER_CONCURRENCY,
        MAINTENANCE_DRIVER_ERROR_WAKE_MS, MAINTENANCE_DRIVER_FINISH_WINDOW_MS,
        MAINTENANCE_DRIVER_MAX_STORE_OPERATIONS, MAINTENANCE_DRIVER_STOP_WINDOW_MS,
        MAINTENANCE_NAMESPACE_PREFIX,
    },
    provider_bundle::MaintenanceRepositories,
    regional::{PairJobs, RegionalPairHandler},
};

pub(crate) struct MaintenanceRuntime {
    runtime: Arc<JobRuntime<ScheduledJobStore>>,
    seed_retries: usize,
    /// Present exactly when the catalog registered the regional pair job.
    pair_jobs: Option<PairJobs>,
}

pub(crate) struct SeededMaintenanceRuntime {
    runtime: Arc<JobRuntime<ScheduledJobStore>>,
}

pub(crate) struct MaintenanceDriver {
    runtime: Arc<JobRuntime<ScheduledJobStore>>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for MaintenanceDriver {
    fn drop(&mut self) {
        self.request_shutdown();
    }
}

impl MaintenanceDriver {
    pub(crate) fn request_shutdown(&self) {
        self.runtime.request_shutdown();
    }

    pub(crate) fn is_running(&self) -> bool {
        self.handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }

    pub(crate) async fn shutdown(mut self) -> StorageResult<()> {
        self.request_shutdown();
        if let Some(handle) = self.handle.take() {
            handle
                .await
                .map_err(|_| StorageError::internal("maintenance driver failed during shutdown"))?;
        }
        Ok(())
    }
}

impl MaintenanceRuntime {
    pub(crate) fn try_new_table_lifecycle(
        destination_namespace: &str,
        job_store: ScheduledJobStore,
        operations: Arc<dyn storage_provider::MaintenanceOperations>,
        intervals: DatabaseJobIntervals,
    ) -> StorageResult<Self> {
        let namespace = Self::namespace(&format!("table-lifecycle:{destination_namespace}"))?;
        let catalog = MaintenanceJobCatalog::try_new_table_lifecycle(
            operations,
            intervals,
            Self::wall_now(),
        )?;
        Self::build_runtime(namespace, job_store, catalog, None, Duration::ZERO)
    }

    pub(crate) fn try_new(
        destination_namespace: &str,
        job_store: ScheduledJobStore,
        repositories: MaintenanceRepositories,
        intervals: DatabaseJobIntervals,
        regional: Option<RegionalPairHandler>,
    ) -> StorageResult<Self> {
        let namespace = Self::namespace(destination_namespace)?;
        let regional_lease = regional
            .as_ref()
            .map_or(Duration::ZERO, RegionalPairHandler::lease);
        let (catalog, pair_job_handle) =
            MaintenanceJobCatalog::try_new(repositories, intervals, Self::wall_now(), regional)?;
        Self::build_runtime(
            namespace,
            job_store,
            catalog,
            pair_job_handle,
            regional_lease,
        )
    }

    fn build_runtime(
        namespace: Namespace,
        job_store: ScheduledJobStore,
        catalog: scheduled_bg_jobs::JobCatalog,
        pair_job_handle: Option<scheduled_bg_jobs::JobHandle<crate::regional::PairJobPayload>>,
        regional_lease: Duration,
    ) -> StorageResult<Self> {
        let seed_retries = catalog
            .manifest()
            .map_or(0, |manifest| manifest.seed_ids().len());
        let owner = OwnerId::generate()
            .map_err(|_| StorageError::internal("maintenance owner generation failed"))?;
        let budget = Self::drive_profile(
            job_store.capabilities().max_transaction_duration(),
            regional_lease,
        )?;
        let runtime = Arc::new(
            if job_store.capabilities().is_distributed() {
                JobRuntime::distributed(job_store, catalog, budget, namespace, owner)
            } else {
                JobRuntime::local(job_store, catalog, budget, namespace, owner)
            }
            .map_err(|_| StorageError::validation("invalid maintenance runtime"))?,
        );
        Ok(Self {
            pair_jobs: pair_job_handle.map(|handle| PairJobs::new(handle, Arc::clone(&runtime))),
            runtime,
            seed_retries,
        })
    }

    pub(crate) async fn initialize_seeds(mut self) -> StorageResult<SeededMaintenanceRuntime> {
        loop {
            match self.runtime.ensure_seeds().await {
                Ok(_) => {
                    return Ok(SeededMaintenanceRuntime {
                        runtime: self.runtime,
                    });
                }
                Err(
                    scheduled_bg_jobs::JobSystemError::UnknownCommit
                    | scheduled_bg_jobs::JobSystemError::CatalogConflict
                    // A node that starts at the same time settled this node's
                    // journal command first.
                    | scheduled_bg_jobs::JobSystemError::StoreContract(
                        scheduled_bg_jobs::store::StoreContractError::RetiredCommit
                        | scheduled_bg_jobs::store::StoreContractError::CommitOwnershipLost,
                    ),
                ) if self.seed_retries > 0 => {
                    // Stable seed identities let the scheduler resolve the
                    // prior result from fresh observations without taking over
                    // a peer's live journal command or repeating its handler.
                    self.seed_retries -= 1;
                }
                Err(error) => return Err(Self::map_seed_error(error)),
            }
        }
    }

    /// The regional pair-job capability of this connection, when regional
    /// replication is on.
    pub(crate) fn pair_jobs(&self) -> Option<PairJobs> {
        self.pair_jobs.clone()
    }

    async fn drive(runtime: &JobRuntime<ScheduledJobStore>) {
        loop {
            let Err(error) = runtime.run_until_shutdown().await else {
                break;
            };
            tracing::warn!(error = ?error, "storage maintenance drive failed");
            let wait = runtime
                .wait_after_error(Duration::from_millis(MAINTENANCE_DRIVER_ERROR_WAKE_MS))
                .await;
            if !matches!(wait, Ok(WaitOutcome::Woken)) {
                break;
            }
        }
    }

    fn namespace(destination: &str) -> StorageResult<Namespace> {
        Namespace::try_new(format!("{MAINTENANCE_NAMESPACE_PREFIX}:{destination}:v1"))
            .map_err(|_| StorageError::validation("invalid maintenance namespace"))
    }

    fn drive_profile(
        store_duration: Duration,
        regional_lease: Duration,
    ) -> StorageResult<DriveBudget> {
        let stop_claiming_after = Duration::from_millis(MAINTENANCE_DRIVER_STOP_WINDOW_MS)
            .max(store_duration.saturating_mul(2));
        DriveBudget::try_from(DriveBudgetInput {
            queues: QueueSelection::all(),
            max_claims: MAINTENANCE_DRIVER_CLAIMS,
            max_concurrency: MAINTENANCE_DRIVER_CONCURRENCY,
            max_store_operations: MAINTENANCE_DRIVER_MAX_STORE_OPERATIONS,
            stop_claiming_after,
            finish_after: Duration::from_millis(MAINTENANCE_DRIVER_FINISH_WINDOW_MS)
                .max(store_duration.saturating_mul(4))
                // Late claims need the full regional turn lease.
                .max(stop_claiming_after.saturating_add(regional_lease)),
        })
        .map_err(|_| StorageError::validation("invalid maintenance drive profile"))
    }

    fn map_seed_error(
        error: scheduled_bg_jobs::JobSystemError<ScheduledJobStoreError>,
    ) -> StorageError {
        let message = "maintenance seed initialization failed";
        let detail = match error {
            scheduled_bg_jobs::JobSystemError::Store(error) => format!("Store({error})"),
            error => format!("{error:?}"),
        };
        StorageError::internal(message).with_context(format!("{message}: {detail}"))
    }

    fn wall_now() -> Timestamp {
        let milliseconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_millis());
        Timestamp::from_millis(i64::try_from(milliseconds).unwrap_or(i64::MAX))
    }
}

impl SeededMaintenanceRuntime {
    pub(crate) fn start(self) -> MaintenanceDriver {
        let runtime = Arc::clone(&self.runtime);
        let handle = tokio::spawn(async move { MaintenanceRuntime::drive(&runtime).await });
        MaintenanceDriver {
            runtime: self.runtime,
            handle: Some(handle),
        }
    }
}
