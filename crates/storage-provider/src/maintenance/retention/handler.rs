use std::{sync::Arc, time::Duration};

use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome, Timestamp};
use storage_types::{StorageError, StorageResult, TimestampMillis};

use super::{StreamDurationTrimConfig, StreamDurationTrimWorker};
use crate::maintenance::MaintenanceOperations;

pub struct RetentionHandler {
    repository: Arc<dyn MaintenanceOperations>,
    interval: Duration,
    page_config: StreamDurationTrimConfig,
}

impl RetentionHandler {
    pub fn try_new(
        repository: Arc<dyn MaintenanceOperations>,
        interval: Duration,
        page_config: StreamDurationTrimConfig,
    ) -> StorageResult<Self> {
        if interval.is_zero() {
            return Err(StorageError::validation(
                "stream retention interval must not be zero",
            ));
        }
        Ok(Self {
            repository,
            interval,
            page_config,
        })
    }

    fn outcome(
        &self,
        did_work: bool,
        page_full: bool,
        wall_now: Timestamp,
    ) -> StorageResult<JobOutcome> {
        let delay = if did_work || page_full {
            // Pending tables yield until the next millisecond. An earlier
            // empty turn would replace their continuation with the idle hour.
            Duration::from_millis(u64::from(crate::constants::TABLE_CLEANUP_YIELD_MILLIS))
        } else {
            self.interval
        };
        let not_before = wall_now
            .checked_add(delay)
            .map_err(|_| StorageError::internal("stream retention cadence overflow"))?;
        Ok(JobOutcome::Continue {
            not_before,
            checkpoint: Vec::<u8>::new().into(),
        })
    }
}

impl JobHandler for RetentionHandler {
    fn execute<'a>(
        &'a self,
        context: ExecutionContext<'a>,
        _payload: &'a [u8],
    ) -> HandlerFuture<'a> {
        storage_common::maintenance_continuation::run_maintenance_turn(
            context,
            self.interval,
            move |context| async move {
                let wall_now = TimestampMillis::from_timestamp(context.wall_now().as_millis());
                let stats =
                    StreamDurationTrimWorker::new(self.repository.as_ref(), self.page_config)
                        .run_due_page(wall_now, wall_now)
                        .await?;
                Ok(self.outcome(stats.did_work(), stats.marker_page_full, context.wall_now())?)
            },
        )
    }
}
