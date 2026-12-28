//! Shared storage-common constants.

// Item limits of one Query or Scan page; a request without `Limit` uses
// them, and the 1 MB evaluated-bytes budget usually ends the page first.
pub const MAX_QUERY_LIMIT: u32 = 10_000;
pub const MAX_SCAN_LIMIT: u32 = MAX_QUERY_LIMIT;

pub const MAX_TTL_SWEEP_PAGE_LIMIT: usize = 500;

/// Longest extra wait before a sync while other write attempts are between
/// their first write and their commit.
pub(crate) const DURABILITY_BATCH_WINDOW_MS: u64 = 2;

/// Pause before a barrier is tried again after it returned no sync result.
pub(crate) const DURABILITY_BARRIER_RETRY_MS: u64 = 10;

/// Default storage maintenance cadences in milliseconds.
pub(crate) const DEFAULT_JOB_INTERVALS: crate::jobs::DatabaseJobIntervals =
    crate::jobs::DatabaseJobIntervals {
        partition_reconciliation_interval_ms: crate::JobIntervalMillis(1_000),
        gsi_backfill_interval_ms: crate::JobIntervalMillis(30_000),
        ttl_sweep_interval_ms: crate::JobIntervalMillis(300_000),
        stream_trim_interval_ms: crate::JobIntervalMillis(3_600_000),
        table_reclaim_interval_ms: crate::JobIntervalMillis(30_000),
        queue_message_cleanup_interval_ms: crate::JobIntervalMillis(60_000),
        // Pending subscriptions are deleted 48 hours after Subscribe; an
        // hourly turn keeps the overrun under an hour.
        pubsub_stale_subscription_sweep_interval_ms: crate::JobIntervalMillis(3_600_000),
        // Matches the ten-minute transact-write idempotency window.
        transact_receipt_trim_interval_ms: crate::JobIntervalMillis(600_000),
    };
