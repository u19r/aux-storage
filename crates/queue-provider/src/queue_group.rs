//! Standard queues prefer tenants that do not dominate current leases.

use std::collections::BTreeMap;

use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::{MessageGroupId, MessageId, QueueAttempt, QueueDueMark, QueueDueRequest};

/// Inspect a bounded set of live receipts, without maintaining shared counters.
pub const QUEUE_LEASE_SAMPLE: usize = 128;

#[derive(Clone)]
pub struct QueueDueHead {
    /// An immediate send that has never had a lease or a dead-letter move.
    pub fresh: bool,
    pub inline_body: Option<std::sync::Arc<[u8]>>,
    pub message_id: MessageId,
    pub mark: QueueDueMark,
    pub created_at: TimestampMillis,
    pub retention_version: u64,
    pub group: Option<MessageGroupId>,
    pub received_at: Option<TimestampMillis>,
}

impl QueueDueHead {
    #[must_use]
    pub fn is_quiet(&self, noisy: &[MessageGroupId]) -> bool {
        self.group
            .as_ref()
            .is_none_or(|id| noisy.binary_search(id).is_err())
    }
}

impl QueueDueRequest<'_> {
    /// A slow handler can occupy a consumer even with few leases. Estimate
    /// its share of the last five minutes from live receipt start times.
    /// Ungrouped messages each represent their own tenant.
    #[must_use]
    pub fn noisy_groups(
        &self,
        active: impl IntoIterator<Item = (Option<MessageGroupId>, TimestampMillis)>,
    ) -> Vec<MessageGroupId> {
        let mut totals = BTreeMap::new();
        let (mut messages, mut millis) = (0, 0_i64);
        for (id, start) in active {
            let age = self
                .captured_at
                .timestamp_millis()
                .saturating_sub(start.timestamp_millis())
                .clamp(0, 300_000);
            messages += 1;
            millis += age;
            if let Some(id) = id {
                let (count, elapsed) = totals.entry(id).or_insert((0, 0_i64));
                *count += 1;
                *elapsed += age;
            }
        }
        totals
            .into_iter()
            .filter_map(|(id, (count, elapsed))| {
                ((count >= 30 && count * 10 > messages) || elapsed * 10 > millis).then_some(id)
            })
            .collect()
    }
}

/// The first named message enables the grouped access paths atomically with
/// insertion. A protected reread preserves concurrent queue attribute updates.
pub(super) async fn activate_groups<A: QueueAttempt>(
    attempt: &mut A,
    record: &mut crate::QueueCatalogRecord,
) -> StorageResult<()> {
    if record.has_message_groups {
        return Ok(());
    }
    let mut current = attempt
        .read_queue_by_name(
            &record.queue.queue_name,
            storage_types::ReadProtection::Conflict,
        )
        .await?
        .ok_or_else(|| {
            StorageError::logical_conflict("queue disappeared during group activation")
        })?;
    if current.incarnation != record.incarnation {
        return Err(StorageError::logical_conflict(
            "queue incarnation changed during group activation",
        ));
    }
    if !current.has_message_groups {
        current.has_message_groups = true;
        attempt
            .write_queue_record(current.clone(), Some(current.incarnation))
            .await?;
    }
    *record = current;
    Ok(())
}
