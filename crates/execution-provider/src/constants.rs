/// A single journal payload, before the eight-byte stream header.
pub const MAX_ENTRY_BYTES: usize = 2 * 1024 * 1024;

pub const REQUEST_IDENTITY_TTL: std::time::Duration = std::time::Duration::from_secs(60);

pub const MAX_WAVE_REQUESTS: usize = 128;
pub const MAX_ENDPOINTS_PER_NAMESPACE: u32 = 1_000;
pub const VALUE_CHUNK_BYTES: usize = 64 * 1024;

use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, WriteRetryPolicy};

const CATALOG_RETRY: WriteRetryPolicy =
    WriteRetryPolicy::new(5, std::time::Duration::from_millis(2));
pub(crate) const CATALOG_WRITE: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction).retrying(CATALOG_RETRY);
pub(crate) const CATALOG_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).retrying(CATALOG_RETRY);

pub const EXECUTION_LEASE_MS: i64 = 20_000;
pub const LEASE_SELF_FENCE_MS: i64 = 3_000;
pub const MAX_UNKNOWN_RESOLUTIONS: usize = 3;
pub const FLUSH_TRIGGER_BYTES: usize = 256 * 1024;
pub const FLUSH_MAX_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_JOURNAL_BYTES: usize = 32 * 1024 * 1024;
pub const MIN_INGRESS_RESULT_RETENTION_MS: i64 = 60_000;
pub const COMMAND_RETRY: WriteRetryPolicy =
    WriteRetryPolicy::new(5, std::time::Duration::from_millis(2));
pub(crate) const OWNER_WRITE: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction).retrying(COMMAND_RETRY);
pub(crate) const OWNER_READ: AttemptPlan =
    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead).retrying(COMMAND_RETRY);
pub const TIMER_HORIZON_MS: i64 = 60_000;
pub const CLAIM_JOURNAL_ENTRIES: u32 = 256;
pub const CLAIM_JOURNAL_BYTES: usize = 1024 * 1024;
pub const EAGER_STATE_BYTES: usize = 64 * 1024;
pub const HANDOVER_SCAN: u32 = 8;
pub const INBOUND_ABSORB_LIMIT: u32 = 256;
pub const TIMER_SCAN_LIMIT: u32 = 512;
pub const HINT_PAGE: u32 = 32;
pub const CLAIM_CONCURRENCY: usize = 32;
pub const SHARD_RESCAN_MS: u64 = 10_000;
pub const NOTIFY_FANOUT_LIMIT: usize = 64;

pub const MAX_HEARTBEATS: usize = 256;
pub const SHARD_COUNT: usize = 256;
pub const NODE_HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(2);
pub const NODE_EXPIRY_MS: i64 = 10_000;
pub const SHARD_LEASE_TTL_MS: i64 = 10_000;

pub const MAX_RULES_PER_NAMESPACE: u32 = 1_000;

/// Lower signals are reserved for the protocol. Signal 1 cancels.
pub const FIRST_CALLBACK_SIGNAL: u32 = 17;

/// Carries [`crate::errors::ExecutionError::code`] in an HTTP response.
pub const ERROR_CODE_HEADER: &str = "x-aux-execution-error";
/// A callback rejection that keeps its code and metadata.
pub const FAILURE_CONTENT_TYPE: &str = "application/vnd.aux.execution-failure+json";
