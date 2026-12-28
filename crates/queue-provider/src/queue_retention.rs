//! Retention changes preserve deadlines crossed during a message's residence.
//!
//! A message records the policy version at enqueue or dead-letter arrival.
//! Each later change contributes the greater send-time cutoff of the old and
//! new settings. Later greater cutoffs supersede earlier smaller ones, so
//! stored versions increase while their cutoffs strictly decrease. The first
//! stored version after arrival therefore holds the greatest applicable cutoff.
//! Native stores keep this ordered summary outside the foreground catalog.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use storage_types::{DurationSeconds, StorageResult, TimestampMillis};

use crate::{QueueAttempt, QueueCatalogRecord, QueueIncarnation};

#[derive(Clone, Serialize, Deserialize)]
pub struct QueueRetentionChange {
    pub incarnation: QueueIncarnation,
    pub version: u64,
    pub changed_at: TimestampMillis,
    pub expired_through: TimestampMillis,
}

/// A covering count row carries age and residence, without message bodies.
pub struct QueueMessageCountRecord {
    pub due: bool,
    pub leased: bool,
    pub created_at: TimestampMillis,
    pub retention_version: u64,
}

/// The absolute send-time bound supplied to a physical due lookup.
#[derive(Clone, Copy)]
pub struct QueueRetentionBounds {
    pub expired_through: TimestampMillis,
    pub version: u64,
}

impl QueueRetentionBounds {
    #[must_use]
    pub fn is_expired(
        &self,
        created_at: TimestampMillis,
        earlier_cutoff: Option<TimestampMillis>,
    ) -> bool {
        created_at <= self.expired_through
            || earlier_cutoff.is_some_and(|cutoff| created_at <= cutoff)
    }
}

pub(crate) struct QueueRetention {
    seconds: DurationSeconds,
    cutoffs: BTreeMap<u64, TimestampMillis>,
}

impl QueueRetention {
    pub(crate) async fn load<A: QueueAttempt>(
        attempt: &mut A,
        queue: &QueueCatalogRecord,
        versions: impl IntoIterator<Item = u64>,
    ) -> StorageResult<Self> {
        let mut versions = versions
            .into_iter()
            .filter(|version| *version < queue.retention_version)
            .collect::<Vec<_>>();
        versions.sort_unstable();
        versions.dedup();
        let mut cutoffs = BTreeMap::new();
        if !versions.is_empty() {
            let changes = attempt
                .read_queue_retention_changes(queue.incarnation, versions.clone())
                .await?;
            for (version, change) in versions.into_iter().zip(changes) {
                if let Some(change) = change {
                    cutoffs.insert(version, change.expired_through);
                }
            }
        }
        Ok(Self {
            seconds: super::queue_send::retention_seconds(&queue.queue)?,
            cutoffs,
        })
    }

    pub(crate) fn is_expired(
        &self,
        created_at: TimestampMillis,
        version: u64,
        now: TimestampMillis,
    ) -> bool {
        QueueRetentionBounds {
            expired_through: now - i64::from(*self.seconds) * 1_000,
            version: 0,
        }
        .is_expired(created_at, self.cutoffs.get(&version).copied())
    }
}
