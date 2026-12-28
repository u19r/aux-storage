//! Temporary storage unavailability defers recurring work without exhausting
//! retry budgets.
use std::{error::Error, future::Future, time::Duration};

use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobOutcome, Timestamp};
use storage_types::{StorageEnum, StorageError};

/// Run one claimed turn, retaining its incoming checkpoint on temporary
/// unavailability and skipping native work for a cancelled claim.
pub fn run_maintenance_turn<'a, Turn>(
    context: ExecutionContext<'a>,
    interval: Duration,
    turn: impl FnOnce(ExecutionContext<'a>) -> Turn + Send + 'a,
) -> HandlerFuture<'a>
where
    Turn: Future<Output = Result<JobOutcome, Box<dyn Error + Send + Sync>>> + Send + 'a,
{
    let now = context.wall_now();
    let checkpoint = context.checkpoint().unwrap_or_default().to_vec();
    Box::pin(async move {
        if context.is_cancelled() {
            return Ok(JobOutcome::Cancelled);
        }
        settle_maintenance_turn(turn(context).await, now, interval, checkpoint)
    })
}

pub fn defer_unavailable_turn<'a>(
    turn: impl Future<Output = Result<JobOutcome, Box<dyn Error + Send + Sync>>> + Send + 'a,
    now: Timestamp,
    delay: Duration,
    checkpoint: Vec<u8>,
) -> HandlerFuture<'a> {
    Box::pin(async move { settle_maintenance_turn(turn.await, now, delay, checkpoint) })
}

fn settle_maintenance_turn(
    result: Result<JobOutcome, Box<dyn Error + Send + Sync>>,
    now: Timestamp,
    delay: Duration,
    checkpoint: Vec<u8>,
) -> Result<JobOutcome, Box<dyn Error + Send + Sync>> {
    match result {
        Err(error)
            if error.downcast_ref::<StorageError>().is_some_and(|error| {
                matches!(error.as_ref(), StorageEnum::ServiceUnavailable { .. })
            }) =>
        {
            Ok(JobOutcome::Continue {
                not_before: now.checked_add(delay)?,
                checkpoint: checkpoint.into(),
            })
        }
        result => result,
    }
}
