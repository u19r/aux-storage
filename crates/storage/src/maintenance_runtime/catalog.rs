use std::{
    num::{NonZeroU16, NonZeroU32},
    sync::Arc,
    time::Duration,
};

use pubsub_provider::{STALE_SUBSCRIPTION_PAGE, StaleSubscriptionSweepHandler};
use queue_provider::QueueMessageCleanupHandler;
use scheduled_bg_jobs::{
    EffectMode, EnqueueOptions, FairnessClass, FairnessPolicy, JobCatalog, JobHandler, JobSpec,
    RetryPreset, RetrySelection, Timestamp,
};
use storage_backfill::GsiPageLimit;
use storage_common::{DatabaseJobIntervals, StorageJob};
use storage_provider::{
    StreamDurationTrimConfig, TableReclaimHandler,
    maintenance::{
        ExpirationHandler, GsiBuildHandler, RetentionHandler, TransactReceiptTrimHandler,
        UserStreamCleanupHandler,
    },
};
use storage_types::{StorageError, StorageResult};

use crate::{
    constants::{MAINTENANCE_JOB_SCHEMA_VERSION, QUEUE_MESSAGE_CLEANUP_PAGE_LIMIT},
    provider_bundle::MaintenanceRepositories,
};

pub(super) struct MaintenanceJobCatalog;

impl MaintenanceJobCatalog {
    pub(super) fn try_new_table_lifecycle(
        operations: Arc<dyn storage_provider::MaintenanceOperations>,
        intervals: DatabaseJobIntervals,
        seed_now: Timestamp,
    ) -> StorageResult<JobCatalog> {
        let mut catalog = JobCatalog::new();
        let registration = MaintenanceJobRegistration {
            intervals,
            schema_version: NonZeroU16::new(MAINTENANCE_JOB_SCHEMA_VERSION)
                .ok_or_else(|| StorageError::validation("maintenance job schema version"))?,
            seed_now,
        };
        registration.register_job(&mut catalog, StorageJob::TableLifecycle, |interval| {
            Ok(storage_provider::table_lifecycle::LifecycleHandler(
                operations, interval,
            ))
        })?;
        let manifest = scheduled_bg_jobs::CatalogManifest::try_new(
            scheduled_bg_jobs::CatalogRevision::from(std::num::NonZeroU64::MIN),
            vec![StorageJob::TableLifecycle.job_id()],
            Vec::new(),
        )
        .map_err(|_| StorageError::validation("invalid table lifecycle manifest"))?;
        Ok(catalog.with_manifest(manifest))
    }

    pub(super) fn try_new(
        repositories: MaintenanceRepositories,
        intervals: DatabaseJobIntervals,
        seed_now: Timestamp,
        regional: Option<crate::regional::RegionalPairHandler>,
    ) -> StorageResult<(
        JobCatalog,
        Option<scheduled_bg_jobs::JobHandle<crate::regional::PairJobPayload>>,
    )> {
        let mut catalog = repositories.job_catalog;
        let schema_version = NonZeroU16::new(MAINTENANCE_JOB_SCHEMA_VERSION)
            .ok_or_else(|| StorageError::validation("maintenance job schema version"))?;
        let registration = MaintenanceJobRegistration {
            intervals,
            schema_version,
            seed_now,
        };
        registration.register_job(&mut catalog, StorageJob::TableStatistics, |interval| {
            Ok(storage_provider::table_statistics::StatisticsHandler(
                Arc::clone(&repositories.operations),
                interval,
            ))
        })?;
        registration.register_job(&mut catalog, StorageJob::TransactReceiptTrim, |interval| {
            TransactReceiptTrimHandler::try_new(Arc::clone(&repositories.operations), interval)
        })?;
        registration.register_job(&mut catalog, StorageJob::TtlSweep, |interval| {
            ExpirationHandler::try_new(Arc::clone(&repositories.operations), interval)
        })?;
        let page_limit = GsiPageLimit::try_from(256usize)
            .map_err(|_| StorageError::validation("invalid GSI maintenance page limit"))?;
        registration.register_job(&mut catalog, StorageJob::GsiBackfill, |interval| {
            GsiBuildHandler::try_new(Arc::clone(&repositories.operations), interval, page_limit)
        })?;
        registration.register_job(&mut catalog, StorageJob::UserStreamCleanup, |interval| {
            UserStreamCleanupHandler::try_new(repositories.user_streams, interval)
        })?;
        if let Some(repository) = repositories.queue_message_cleanup_repository {
            let page_limit = NonZeroU32::new(QUEUE_MESSAGE_CLEANUP_PAGE_LIMIT)
                .ok_or_else(|| StorageError::internal("queue cleanup page limit is zero"))?;
            registration.register_job(
                &mut catalog,
                StorageJob::QueueMessageCleanup,
                |interval| QueueMessageCleanupHandler::try_new(repository, interval, page_limit),
            )?;
        }
        if let Some(provider) = repositories.pubsub_stale_subscriptions {
            registration.register_job(
                &mut catalog,
                StorageJob::PubsubStaleSubscriptionSweep,
                |interval| {
                    StaleSubscriptionSweepHandler::try_new(
                        provider,
                        interval,
                        STALE_SUBSCRIPTION_PAGE,
                    )
                },
            )?;
        }
        registration.register_job(&mut catalog, StorageJob::StreamTrim, |interval| {
            RetentionHandler::try_new(
                Arc::clone(&repositories.operations),
                interval,
                StreamDurationTrimConfig::default(),
            )
        })?;
        registration.register_job(&mut catalog, StorageJob::TableReclaim, |interval| {
            TableReclaimHandler::try_new(repositories.operations, interval)
        })?;
        let regional = regional
            .map(|handler| {
                let kind =
                    scheduled_bg_jobs::JobKind::try_new(crate::regional::REGIONAL_PAIR_JOB_KIND)
                        .map_err(|_| StorageError::validation("regional job kind"))?;
                let queue = scheduled_bg_jobs::QueueName::try_new(crate::regional::REGIONAL_QUEUE)
                    .map_err(|_| StorageError::validation("regional queue"))?;
                let lease = handler.lease();
                catalog
                    .register(
                        JobSpec::new(
                            kind,
                            schema_version,
                            queue,
                            handler,
                            crate::regional::encode_pair_job_payload,
                        )
                        .policy(
                            EffectMode::Fenced,
                            FairnessPolicy::low_volume(),
                            RetrySelection::Preset(RetryPreset::Maintenance),
                            lease,
                        ),
                    )
                    .map_err(|_| StorageError::validation("invalid regional job registration"))
            })
            .transpose()?;
        let mut seed_ids = StorageJob::ALL
            .into_iter()
            .filter(|job| *job != StorageJob::TableLifecycle)
            .map(StorageJob::job_id)
            .collect::<Vec<_>>();
        let (revision, schedules) = if let Some(contribution) = catalog.manifest() {
            seed_ids.extend_from_slice(contribution.seed_ids());
            (
                contribution.revision(),
                contribution.schedule_ids().to_vec(),
            )
        } else {
            (
                scheduled_bg_jobs::CatalogRevision::from(std::num::NonZeroU64::MIN),
                Vec::new(),
            )
        };
        let manifest =
            scheduled_bg_jobs::CatalogManifest::try_new(revision, seed_ids, schedules)
                .map_err(|_| StorageError::validation("invalid maintenance namespace manifest"))?;
        Ok((catalog.with_manifest(manifest), regional))
    }
}

struct MaintenanceJobRegistration {
    intervals: DatabaseJobIntervals,
    schema_version: NonZeroU16,
    seed_now: Timestamp,
}

impl MaintenanceJobRegistration {
    fn register_job<H, F>(
        &self,
        catalog: &mut JobCatalog,
        job: StorageJob,
        build: F,
    ) -> StorageResult<()>
    where
        H: JobHandler,
        F: FnOnce(Duration) -> StorageResult<H>,
    {
        let interval = job.interval(self.intervals);
        let job_id = job.job_id();
        let handler = build(interval)?;
        catalog
            .register_seeded(
                JobSpec::unit(job.kind(), self.schema_version, job.queue(), handler).policy(
                    EffectMode::Fenced,
                    FairnessPolicy::low_volume(),
                    RetrySelection::Preset(RetryPreset::Maintenance),
                    interval.max(Duration::from_secs(1)),
                ),
                (),
                EnqueueOptions::new(FairnessClass::low_volume())
                    .job_id(job_id)
                    .scheduled_at(self.seed_now),
                self.seed_now,
            )
            .map(|_| ())
            .map_err(|_| StorageError::validation("invalid maintenance catalog"))
    }
}
