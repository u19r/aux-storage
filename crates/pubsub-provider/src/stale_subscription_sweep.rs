//! Deletion of subscriptions still pending confirmation 48 hours after
//! `Subscribe` (AWS behaviour), then expired HTTP rate windows and old delivery
//! settings. One bounded page runs per scheduled turn.

use std::{error::Error, num::NonZeroU32, sync::Arc, time::Duration};

use scheduled_bg_jobs::{ExecutionContext, HandlerFuture, JobHandler, JobOutcome};
use serde::{Deserialize, Serialize};
use storage_types::{StorageError, StorageResult, TimestampMillis, storage_serde};

use crate::{
    PendingSubscriptionCursor, PendingSubscriptionPage, PubsubAttempt, PubsubError, PubsubPort,
    PubsubProvider, SubscriptionArn, after,
    constants::{
        PENDING_SUBSCRIPTION_LIFETIME, PENDING_SUBSCRIPTION_SCAN, PUBSUB_PAGE_LIMIT,
        STALE_SUBSCRIPTION_DELETE,
    },
};

/// What one sweep turn did.
pub struct StaleSubscriptionSweep {
    /// The cursor of the next page; `None` after the last page.
    pub next: Option<PendingSubscriptionCursor>,
    /// Subscriptions that this turn deleted.
    pub deleted: usize,
}

/// One bounded runtime-window cleanup page.
pub struct HttpDeliveryWindowSweep {
    pub next: Option<SubscriptionArn>,
    pub deleted: usize,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum SweepCheckpoint {
    Pending(PendingSubscriptionCursor),
    Windows(Option<SubscriptionArn>),
    Audiences(Option<crate::Audience>),
}

struct WindowScanInput {
    after: Option<SubscriptionArn>,
    limit: NonZeroU32,
    now: TimestampMillis,
}

/// Rate windows belong to accepted deliveries, including after catalog
/// deletion. Scan at snapshot isolation, then protect and recheck only expired
/// candidates.
pub(crate) async fn sweep_http_delivery_windows<P: PubsubPort>(
    port: &P,
    cursor: Option<SubscriptionArn>,
    limit: NonZeroU32,
) -> StorageResult<HttpDeliveryWindowSweep> {
    let input = Arc::new(WindowScanInput {
        after: cursor,
        limit,
        now: storage_types::Clock::now(port),
    });
    port.run(STALE_SUBSCRIPTION_DELETE, input, |attempt, input, _| {
        Box::pin(async move {
            let page = attempt
                .read_http_delivery_window_page(input.after.as_ref(), input.limit)
                .await?;
            if page.rows.len() > input.limit.get() as usize || page.more && page.rows.is_empty() {
                return Err(StorageError::internal(
                    "HTTP window page has invalid bounds",
                ));
            }
            let next = page
                .rows
                .last()
                .filter(|_| page.more)
                .map(|row| row.0.clone());
            let arns = page
                .rows
                .into_iter()
                .filter(|(_, window)| window.is_expired(input.now))
                .map(|(arn, _)| arn)
                .collect::<Vec<_>>();
            let mut expired = Vec::new();
            if !arns.is_empty() {
                let observed = attempt.load_http_delivery_rows(&arns).await?;
                for (arn, window) in observed.zip(arns) {
                    if let Some(window) = window.filter(|window| window.is_expired(input.now)) {
                        expired.push((arn, window));
                    }
                }
            }
            let deleted = expired.len();
            if deleted > 0 {
                attempt.delete_http_delivery_windows(expired).await?;
            }
            Ok(HttpDeliveryWindowSweep { next, deleted })
        })
    })
    .await
}

// A retired version cannot acquire new readers. Every publish protects the
// topic revision, so only previously committed intents can still reference it.
pub(crate) async fn sweep_retired_audiences<P: PubsubPort>(
    port: &P,
    after: Option<crate::Audience>,
    limit: NonZeroU32,
) -> StorageResult<Option<crate::Audience>> {
    port.run(
        STALE_SUBSCRIPTION_DELETE,
        Arc::new((after, limit)),
        |attempt, input, _| {
            Box::pin(async move {
                let page = attempt.read_retired_audiences(input.0, input.1).await?;
                if page.rows.len() > input.1.get() as usize || page.more && page.rows.is_empty() {
                    return Err(StorageError::internal(
                        "retired subscription page has invalid bounds",
                    ));
                }
                let next = page.rows.last().filter(|_| page.more).map(|row| row.key);
                let unused = page
                    .rows
                    .into_iter()
                    .filter(|row| !row.referenced)
                    .map(|row| row.key)
                    .collect::<Vec<_>>();
                if !unused.is_empty() {
                    attempt.delete_audience_members(unused).await?;
                }
                Ok(next)
            })
        },
    )
    .await
}

struct ScanInput {
    after: Option<PendingSubscriptionCursor>,
    limit: NonZeroU32,
}

struct DeleteInput {
    arn: SubscriptionArn,
    now: TimestampMillis,
}

/// A subscription created at `created_at` is stale at `now` when the pending
/// lifetime has passed.
pub(crate) fn is_stale(created_at: TimestampMillis, now: TimestampMillis) -> bool {
    after(created_at, PENDING_SUBSCRIPTION_LIFETIME) <= now
}

pub(crate) async fn sweep_stale_subscriptions<P: PubsubPort>(
    port: &P,
    cursor: Option<PendingSubscriptionCursor>,
    limit: NonZeroU32,
) -> StorageResult<StaleSubscriptionSweep> {
    let now = storage_types::Clock::now(port);
    let page = port
        .run(
            PENDING_SUBSCRIPTION_SCAN,
            Arc::new(ScanInput {
                after: cursor,
                limit,
            }),
            |attempt, input, _| {
                Box::pin(attempt.read_pending_subscription_page(input.after.as_ref(), input.limit))
            },
        )
        .await?;
    validate_pending_page(&page, limit)?;
    let next = if page.more {
        page.rows.last().map(|row| row.cursor.clone())
    } else {
        None
    };
    let mut deleted = 0;
    for row in page.rows {
        if !is_stale(row.created_at, now) {
            continue;
        }
        let input = Arc::new(DeleteInput {
            arn: row.subscription_arn,
            now,
        });
        let removed = port
            .run(STALE_SUBSCRIPTION_DELETE, input, |attempt, input, _| {
                Box::pin(delete_stale_subscription_in_attempt(
                    attempt, &input.arn, input.now,
                ))
            })
            .await?;
        if removed {
            deleted += 1;
        }
    }
    storage_common::telemetry::record_provider_count(
        "pubsub",
        "stale_subscriptions_deleted",
        deleted,
    );
    Ok(StaleSubscriptionSweep { next, deleted })
}

pub(crate) fn validate_pending_page(
    page: &PendingSubscriptionPage,
    limit: NonZeroU32,
) -> StorageResult<()> {
    if page.rows.len() > limit.get() as usize || page.more && page.rows.is_empty() {
        return Err(StorageError::internal(
            "pending subscription page has invalid bounds",
        ));
    }
    Ok(())
}

/// Delete `arn` when it is still pending and stale at `now`. `true` when this
/// attempt deleted it; a confirmed, missing or younger subscription stays.
pub async fn delete_stale_subscription_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &SubscriptionArn,
    now: TimestampMillis,
) -> StorageResult<bool> {
    let Some(record) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    else {
        return Ok(false);
    };
    if !record.subscription.confirmation.pending_confirmation()
        || !is_stale(record.subscription.created_at, now)
    {
        return Ok(false);
    }
    crate::topic_membership::delete_subscription_record(attempt, record, now).await?;
    Ok(true)
}

/// The existing subscription maintenance job scans pending subscriptions, then
/// HTTP rate windows. Each page continues immediately; the complete scan
/// repeats after `interval`.
pub struct StaleSubscriptionSweepHandler {
    provider: Arc<dyn PubsubProvider>,
    interval: Duration,
    page_limit: NonZeroU32,
}

impl StaleSubscriptionSweepHandler {
    pub fn try_new(
        provider: Arc<dyn PubsubProvider>,
        interval: Duration,
        page_limit: NonZeroU32,
    ) -> StorageResult<Self> {
        if interval.is_zero() || page_limit > PUBSUB_PAGE_LIMIT {
            return Err(StorageError::validation(
                "stale subscription sweep interval or page limit is invalid",
            ));
        }
        Ok(Self {
            provider,
            interval,
            page_limit,
        })
    }
}

/// The job outcome of one turn: the next page at once while pages remain
/// or when moving to window cleanup, else after `interval`. An empty checkpoint
/// starts again with pending subscriptions.
pub(crate) fn sweep_outcome(
    interval: Duration,
    next: Option<SweepCheckpoint>,
    wall_now: scheduled_bg_jobs::Timestamp,
) -> StorageResult<JobOutcome> {
    let delay = if next.is_some() {
        Duration::ZERO
    } else {
        interval
    };
    let not_before = wall_now
        .checked_add(delay)
        .map_err(|_| StorageError::internal("stale subscription sweep cadence overflow"))?;
    let checkpoint = next
        .map(|cursor| storage_serde::to_bytes(&cursor))
        .transpose()?
        .unwrap_or_default();
    Ok(JobOutcome::Continue {
        not_before,
        checkpoint: checkpoint.into(),
    })
}

impl JobHandler for StaleSubscriptionSweepHandler {
    fn execute<'a>(
        &'a self,
        context: ExecutionContext<'a>,
        _payload: &'a [u8],
    ) -> HandlerFuture<'a> {
        let now = context.wall_now();
        let checkpoint = context.checkpoint().unwrap_or_default().to_vec();
        storage_common::maintenance_continuation::defer_unavailable_turn(
            async move {
                if context.is_cancelled() {
                    return Ok(JobOutcome::Cancelled);
                }
                let cursor = context
                    .checkpoint()
                    .filter(|bytes| !bytes.is_empty())
                    .map(storage_serde::from_bytes)
                    .transpose()
                    .map_err(storage_handler_error)?;
                let next = match cursor {
                    None | Some(SweepCheckpoint::Pending(_)) => {
                        let pending = match cursor {
                            Some(SweepCheckpoint::Pending(cursor)) => Some(cursor),
                            _ => None,
                        };
                        let sweep = self
                            .provider
                            .sweep_stale_subscriptions(pending, self.page_limit)
                            .await
                            .map_err(pubsub_handler_error)?;
                        Some(match sweep.next {
                            Some(next) => SweepCheckpoint::Pending(next),
                            None => SweepCheckpoint::Windows(None),
                        })
                    }
                    Some(SweepCheckpoint::Windows(cursor)) => {
                        let sweep = self
                            .provider
                            .sweep_http_delivery_windows(cursor, self.page_limit)
                            .await
                            .map_err(pubsub_handler_error)?;
                        Some(match sweep.next {
                            Some(next) => SweepCheckpoint::Windows(Some(next)),
                            None => SweepCheckpoint::Audiences(None),
                        })
                    }
                    Some(SweepCheckpoint::Audiences(cursor)) => self
                        .provider
                        .sweep_retired_audiences(cursor, self.page_limit)
                        .await
                        .map_err(pubsub_handler_error)?
                        .map(|next| SweepCheckpoint::Audiences(Some(next))),
                };
                sweep_outcome(self.interval, next, context.wall_now())
                    .map_err(storage_handler_error)
            },
            now,
            self.interval,
            checkpoint,
        )
    }
}

fn storage_handler_error(error: StorageError) -> Box<dyn Error + Send + Sync> {
    Box::new(error)
}

/// A storage failure stays a `StorageError`, so `defer_unavailable_turn` sees
/// `ServiceUnavailable`.
fn pubsub_handler_error(error: PubsubError) -> Box<dyn Error + Send + Sync> {
    match error {
        PubsubError::Storage(error) => Box::new(error),
        other => Box::new(other),
    }
}
