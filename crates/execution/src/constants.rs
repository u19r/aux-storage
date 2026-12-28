use std::time::Duration;

pub(crate) const SHARD_CONCURRENCY: usize = 16;
pub(crate) const LEASE_CONCURRENCY: usize = 16;
pub(crate) const SHARD_RESCAN: Duration =
    Duration::from_millis(execution_provider::constants::SHARD_RESCAN_MS);
pub(crate) const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
