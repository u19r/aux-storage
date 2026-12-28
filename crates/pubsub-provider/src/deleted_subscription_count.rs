//! Deleted subscriptions remain counted for two days. Hour buckets bound the
//! topic row to 49 entries; expiry is between 48 and 49 hours after deletion.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use storage_types::{StorageError, StorageResult, TimestampMillis};

const HOUR_MILLIS: i64 = 3_600_000;
const RETENTION_HOURS: i64 = 48;

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct DeletedSubscriptionCount(BTreeMap<i64, u64>);

impl DeletedSubscriptionCount {
    pub(crate) fn record_deletion(&mut self, now: TimestampMillis) -> StorageResult<()> {
        let hour = now.timestamp_millis().div_euclid(HOUR_MILLIS);
        self.0
            .retain(|deleted_hour, _| *deleted_hour >= hour.saturating_sub(RETENTION_HOURS));
        let count = self.0.entry(hour).or_default();
        *count = count
            .checked_add(1)
            .ok_or_else(|| StorageError::internal("deleted subscription count overflowed"))?;
        Ok(())
    }

    pub(crate) fn count(&self, now: TimestampMillis) -> StorageResult<u64> {
        let first_hour = now
            .timestamp_millis()
            .div_euclid(HOUR_MILLIS)
            .saturating_sub(RETENTION_HOURS);
        self.0
            .range(first_hour..)
            .try_fold(0_u64, |total, (_, count)| {
                total
                    .checked_add(*count)
                    .ok_or_else(|| StorageError::internal("deleted subscription count overflowed"))
            })
    }
}
