use std::{sync::Arc, time::Duration};

use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome, Timestamp};
use storage_backfill::GsiPageLimit;
use storage_types::{StorageError, StorageResult, TimestampMillis, maintenance::StepResult};

use super::GsiBuildRequest;
use crate::maintenance::MaintenanceOperations;

pub struct GsiBuildHandler {
    repository: Arc<dyn MaintenanceOperations>,
    interval: Duration,
    page_limit: GsiPageLimit,
}

impl GsiBuildHandler {
    pub fn try_new(
        repository: Arc<dyn MaintenanceOperations>,
        interval: Duration,
        page_limit: GsiPageLimit,
    ) -> StorageResult<Self> {
        if interval.is_zero() {
            return Err(StorageError::validation(
                "GSI build maintenance interval must not be zero",
            ));
        }
        Ok(Self {
            repository,
            interval,
            page_limit,
        })
    }

    fn outcome(&self, result: StepResult<()>, wall_now: Timestamp) -> StorageResult<JobOutcome> {
        let delay = match result {
            StepResult::Complete => self.interval,
            _ => Duration::ZERO,
        };
        let not_before = wall_now
            .checked_add(delay)
            .map_err(|_| StorageError::internal("GSI maintenance cadence overflow"))?;
        Ok(JobOutcome::Continue {
            not_before,
            checkpoint: Vec::<u8>::new().into(),
        })
    }
}

impl JobHandler for GsiBuildHandler {
    fn execute<'a>(
        &'a self,
        context: ExecutionContext<'a>,
        _payload: &'a [u8],
    ) -> HandlerFuture<'a> {
        storage_common::maintenance_continuation::run_maintenance_turn(
            context,
            self.interval,
            move |context| async move {
                let result = self
                    .repository
                    .advance_gsi_build(GsiBuildRequest {
                        destination: context.namespace().clone(),
                        job: context.job_id(),
                        fence: context.fence(),
                        page_limit: self.page_limit,
                        captured_at: TimestampMillis::from_timestamp(
                            context.wall_now().as_millis(),
                        ),
                    })
                    .await?;
                Ok(self.outcome(result, context.wall_now())?)
            },
        )
    }
}
