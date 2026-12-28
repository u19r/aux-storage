//! Accumulate counts from the queue states the cleanup job already scans.
use serde::{Deserialize, Serialize};
use storage_types::{StorageResult, TimestampMillis};

use crate::{
    QueueAttempt, QueueCatalogRecord, QueueCleanupCursor, QueueCountFacts, QueueIncarnation,
    QueueMessageCounts, QueueMessageState, queue_retention::QueueRetention,
};

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueCountEstimate {
    pub as_of: TimestampMillis,
    pub counts: QueueMessageCounts,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct QueueCountCheckpoint {
    // Previous scheduled jobs stored these two cursor fields at the top level.
    #[serde(flatten)]
    pub cursor: QueueCleanupCursor,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) partial: Option<PartialQueueCount>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PartialQueueCount {
    pub(crate) name: String,
    pub(crate) incarnation: QueueIncarnation,
    retention_version: u64,
    estimate: QueueCountEstimate,
}

impl PartialQueueCount {
    pub(crate) fn start(queue: &QueueCatalogRecord, now: TimestampMillis) -> Self {
        Self {
            name: queue.queue.queue_name.clone(),
            incarnation: queue.incarnation,
            retention_version: queue.retention_version,
            estimate: QueueCountEstimate {
                as_of: now,
                counts: QueueMessageCounts::default(),
            },
        }
    }

    pub(crate) fn add(&mut self, row: &QueueMessageState, retention: &QueueRetention) {
        let at = self.estimate.as_of;
        if row.delivery.created_at <= at {
            self.estimate.counts.add(
                QueueCountFacts {
                    due: row.delivery.visible_at <= at,
                    leased: row.delivery.lease.is_some(),
                    live: !retention.is_expired(
                        row.delivery.created_at,
                        row.delivery.retention_version,
                        at,
                    ),
                },
                1,
            );
        }
    }

    pub(crate) async fn finish<A: QueueAttempt>(
        self,
        attempt: &mut A,
        queue: Option<&QueueCatalogRecord>,
        threshold: std::num::NonZeroU32,
    ) -> StorageResult<()> {
        let Some(queue) = queue else { return Ok(()) };
        if queue.incarnation != self.incarnation
            || queue.retention_version != self.retention_version
            || queue
                .completed_count
                .as_ref()
                .is_some_and(|old| old.as_of >= self.estimate.as_of)
        {
            return Ok(());
        }
        let counts = &self.estimate.counts;
        let limit = u64::from(threshold.get());
        let large =
            counts.visible >= limit || counts.not_visible.saturating_add(counts.delayed) >= limit;
        if !large && queue.completed_count.is_none() {
            return Ok(());
        }
        let mut record = queue.clone();
        record.completed_count = large.then_some(self.estimate);
        attempt
            .write_queue_record(record, Some(queue.incarnation))
            .await
    }
}
