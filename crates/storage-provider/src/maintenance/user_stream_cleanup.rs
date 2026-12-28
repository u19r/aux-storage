//! Scheduled bounded deletion of expired user-stream rows.

use std::{sync::Arc, time::Duration};

use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome};
use storage_types::{StorageError, StorageResult, StreamName, TimestampMillis};
use stream_provider::{StreamOperations, UserStreamCleanupPage, UserStreamCleanupRequest};

pub struct UserStreamCleanupHandler {
    repository: Arc<dyn StreamOperations>,
    interval: Duration,
}

impl UserStreamCleanupHandler {
    pub fn try_new(
        repository: Arc<dyn StreamOperations>,
        interval: Duration,
    ) -> StorageResult<Self> {
        if interval.is_zero() {
            return Err(StorageError::validation(
                "user stream cleanup interval must not be zero",
            ));
        }
        Ok(Self {
            repository,
            interval,
        })
    }
}

impl JobHandler for UserStreamCleanupHandler {
    fn execute<'a>(
        &'a self,
        context: ExecutionContext<'a>,
        _payload: &'a [u8],
    ) -> HandlerFuture<'a> {
        storage_common::maintenance_continuation::run_maintenance_turn(
            context,
            self.interval,
            move |context| async move {
                let after = context
                    .checkpoint()
                    .filter(|bytes| !bytes.is_empty())
                    .map(StreamName::new);
                let page = self
                    .repository
                    .cleanup_user_streams(UserStreamCleanupRequest {
                        now: TimestampMillis::from_timestamp(context.wall_now().as_millis()),
                        after,
                    })
                    .await?;
                let (delay, checkpoint) = match page {
                    UserStreamCleanupPage::Complete => (self.interval, Vec::new()),
                    UserStreamCleanupPage::Continue(after) => {
                        (Duration::ZERO, after.map(Vec::from).unwrap_or_default())
                    }
                };
                Ok(JobOutcome::Continue {
                    not_before: context.wall_now().checked_add(delay)?,
                    checkpoint: checkpoint.into(),
                })
            },
        )
    }
}
