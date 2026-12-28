//! Queue delivery decisions shared by the SQL and KV families.

use std::{collections::HashMap, num::NonZeroU32, sync::Arc};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use storage_types::{
    AttemptDurability, DurationSeconds, ReadProtection, StorageError, StorageResult,
    TimestampMillis,
};

use crate::{
    MessageAttributeValue, MessageId, QueueAttempt, QueueError, QueueIncarnation, QueueMessage,
    QueueOperation, QueuePort, QueueReceiptAction, QueueResult, QueueValidationKind, ReceiptHandle,
    constants::{CLEANUP_PAGE, message_request},
    queue_name_of,
};

pub struct QueueMessageRecord {
    pub state: QueueMessageState,
    pub body: QueueMessageBody,
}

impl QueueMessageRecord {
    #[must_use]
    pub fn identity(&self) -> (QueueIncarnation, MessageId) {
        self.state.identity()
    }
}

/// Protected delivery state. A store may keep a small, immutable encoded
/// body in the same row. Lease changes preserve it without re-encoding it.
#[derive(Clone)]
pub struct QueueMessageState {
    pub incarnation: QueueIncarnation,
    pub message_id: MessageId,
    pub delivery: QueueDelivery,
    pub inline_body: Option<Arc<[u8]>>,
}

/// The state key already contains the incarnation and message ID.
#[derive(Clone, Serialize, Deserialize)]
pub struct QueueDelivery {
    #[serde(rename = "g", skip_serializing_if = "Option::is_none")]
    pub message_group_id: Option<crate::MessageGroupId>,
    #[serde(rename = "v")]
    pub retention_version: u64,
    #[serde(rename = "q")]
    pub queue_name: String,
    #[serde(rename = "s")]
    pub created_at: TimestampMillis,
    #[serde(rename = "n")]
    pub receive_count: u32,
    #[serde(rename = "f", skip_serializing_if = "Option::is_none")]
    pub first_received_at: Option<TimestampMillis>,
    #[serde(rename = "l", skip_serializing_if = "Option::is_none")]
    pub lease: Option<QueueLease>,
    #[serde(rename = "d")]
    pub visible_at: TimestampMillis,
    #[serde(rename = "c", skip_serializing_if = "Option::is_none")]
    pub checkpoint_data: Option<String>,
    #[serde(rename = "a", skip_serializing_if = "Option::is_none")]
    pub dead_letter_source_arn: Option<String>,
}

impl QueueDelivery {
    /// A new send has no receipt, checkpoint or delivery history. A covering
    /// ready index uses these same defaults on its first claim.
    #[must_use]
    pub fn new(
        queue_name: &str,
        message_group_id: Option<crate::MessageGroupId>,
        created_at: TimestampMillis,
        visible_at: TimestampMillis,
        retention_version: u64,
    ) -> Self {
        Self {
            queue_name: queue_name.to_owned(),
            message_group_id,
            created_at,
            visible_at,
            retention_version,
            receive_count: 0,
            lease: None,
            first_received_at: None,
            checkpoint_data: None,
            dead_letter_source_arn: None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueLease {
    #[serde(rename = "i")]
    pub id: uuid::Uuid,
    #[serde(rename = "t")]
    pub received_at: TimestampMillis,
}

#[derive(Serialize, Deserialize)]
pub struct QueueMessageBody {
    #[serde(rename = "b")]
    pub body: String,
    #[serde(rename = "a", skip_serializing_if = "Option::is_none")]
    pub message_attributes: Option<HashMap<String, MessageAttributeValue>>,
    #[serde(rename = "t", skip_serializing_if = "Option::is_none")]
    pub trace_header: Option<String>,
}

impl QueueMessageState {
    pub fn decode(
        incarnation: QueueIncarnation,
        message_id: MessageId,
        bytes: &[u8],
    ) -> StorageResult<Self> {
        Ok(Self {
            incarnation,
            message_id,
            delivery: storage_types::storage_serde::from_bytes(bytes)?,
            inline_body: None,
        })
    }

    #[must_use]
    pub fn identity(&self) -> (QueueIncarnation, MessageId) {
        (self.incarnation, self.message_id)
    }

    #[must_use]
    pub fn cleanup_cursor(&self) -> QueueCleanupCursor {
        QueueCleanupCursor {
            incarnation: self.incarnation,
            message_id: self.message_id,
        }
    }
}

/// One claim attempt's selection rule. The provider owns every decision here;
/// a backend only reads the rows or index entries that the rule names.
#[derive(Clone)]
pub struct QueueDueRequest<'a> {
    pub queue_name: &'a str,
    pub backlogged: bool,
    pub has_message_groups: bool,
    pub incarnation: QueueIncarnation,
    pub retention: crate::QueueRetentionBounds,
    /// Fixed for the operation, also across its retries.
    pub captured_at: TimestampMillis,
    /// Largest clock difference between nodes (decision D14). A row with a
    /// receipt is due for a new claim only when its visibility time is at or
    /// before `captured_at - clock_skew_millis`, so a node whose clock is
    /// ahead cannot claim a message inside the holder's lease.
    pub clock_skew_millis: i64,
    pub limit: NonZeroU32,
    /// Due-index entries that an ordered-key store reads with a snapshot read
    /// before it selects (SQL ignores it and claims the head).
    pub window: NonZeroU32,
    /// The caller's random value for the slot choice.
    pub rotation: u32,
    /// The name of a catalog row (the dead-letter target, design D10) that
    /// the claim reads with `Snapshot` in the same read wave as its due rows,
    /// so that a redrive policy adds no round trip.
    pub dead_letter_target: Option<String>,
}

/// The visibility time of one stored message and whether it has a receipt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueDueMark {
    pub due_at: TimestampMillis,
    pub leased: bool,
}

impl QueueDueMark {
    fn eligible_at(self, skew_millis: i64) -> TimestampMillis {
        if self.leased {
            self.due_at + skew_millis
        } else {
            self.due_at
        }
    }
}

/// What one claim attempt read: the selected rows, whether a due message
/// that this attempt did not select remains, and the earliest known due time
/// after the attempt (decisions D15 and D16).
pub struct QueueDueBatch {
    pub expired: Vec<QueueMessageState>,
    pub records: Vec<QueueMessageRecord>,
    pub drained: bool,
    pub next_due: Option<TimestampMillis>,
    /// The row that `QueueDueRequest::dead_letter_target` names, if it exists.
    pub dead_letter_target: Option<crate::QueueCatalogRecord>,
}

/// The due rows to protect and hydrate from a snapshot of queue heads.
pub struct QueueDueSelection {
    pub selected: Vec<crate::QueueDueHead>,
    pub drained: bool,
    pub next_due: Option<TimestampMillis>,
}

impl QueueDueRequest<'_> {
    /// The lease guard: a row with a receipt waits `clock_skew_millis` more.
    #[must_use]
    pub fn is_due(&self, mark: QueueDueMark) -> bool {
        mark.due_at <= self.captured_at
            && (!mark.leased || mark.due_at <= self.captured_at - self.clock_skew_millis)
    }

    /// Visibility time below which no row is due for this claim.
    #[must_use]
    pub fn leased_due_by(&self) -> TimestampMillis {
        self.captured_at - self.clock_skew_millis
    }

    /// Each range supplies at least one more head than the request can
    /// take, unless it is exhausted. A skipped tail cannot hide due work.
    #[must_use]
    pub fn select(
        &self,
        mut heads: Vec<crate::QueueDueHead>,
        noisy: &[crate::MessageGroupId],
    ) -> QueueDueSelection {
        let mut next_due = None;
        heads.retain(|head| {
            let at = head.mark.eligible_at(self.clock_skew_millis);
            if at <= self.captured_at {
                return true;
            }
            next_due = Some(next_due.map_or(at, |next: TimestampMillis| next.min(at)));
            false
        });
        let limit = self.limit.get() as usize;
        if heads.len() < 2 * limit {
            heads.sort_unstable_by_key(|head| (head.mark.due_at, head.message_id));
        }
        let drained = heads.len() <= limit;
        // Choose a random full batch within each class. A quiet tenant
        // should not have to wait for a busy tenant to drain, and spare
        // capacity can still process that tenant's messages.
        let quiet = if noisy.is_empty() {
            heads.len()
        } else {
            heads.sort_by_key(|head| !head.is_quiet(noisy));
            heads.partition_point(|head| head.is_quiet(noisy))
        };
        let mut selected = Vec::with_capacity(limit.min(heads.len()));
        for candidates in [&heads[..quiet], &heads[quiet..]] {
            let Some(remaining) = NonZeroU32::new(self.limit.get() - selected.len() as u32) else {
                break;
            };
            let slot = storage_types::ClaimSlot {
                limit: remaining,
                rotation: self.rotation,
            };
            selected.extend_from_slice(&candidates[slot.positions(candidates.len())]);
        }
        QueueDueSelection {
            selected,
            drained,
            next_due: if drained {
                next_due
            } else {
                Some(self.captured_at)
            },
        }
    }

    /// A head claim (SQL) took `taken` rows while an unlocked count of at most
    /// `limit + 1` due rows saw `due_count`.
    #[must_use]
    pub fn head_outcome(
        &self,
        taken: usize,
        due_count: u64,
        after: &[QueueDueMark],
    ) -> (bool, Option<TimestampMillis>) {
        if due_count > taken as u64 {
            return (false, Some(self.captured_at));
        }
        (true, earliest_due(after.iter(), self.clock_skew_millis))
    }
}

/// The earliest time at which one of `marks` can be claimed.
pub(crate) fn earliest_due<'a>(
    marks: impl Iterator<Item = &'a QueueDueMark>,
    clock_skew_millis: i64,
) -> Option<TimestampMillis> {
    marks.map(|mark| mark.eligible_at(clock_skew_millis)).min()
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QueueCleanupCursor {
    pub incarnation: QueueIncarnation,
    pub message_id: MessageId,
}

pub struct QueueCleanupRequest {
    pub exclusive_start: Option<QueueCleanupCursor>,
    pub limit: NonZeroU32,
}

pub struct QueueCleanupPage {
    pub rows: Vec<QueueMessageState>,
    pub more: bool,
}

impl QueueCleanupPage {
    pub(super) fn finish(
        mut self,
        request: &QueueCleanupRequest,
    ) -> StorageResult<(Vec<QueueMessageState>, Option<QueueCleanupCursor>)> {
        if self.rows.len() > request.limit.get() as usize + 1 || self.more && self.rows.is_empty() {
            return Err(StorageError::internal(
                "queue cleanup page has invalid bounds",
            ));
        }
        let mut previous = request.exclusive_start;
        for record in &self.rows {
            let cursor = record.cleanup_cursor();
            if previous.is_some_and(|previous| cursor <= previous) {
                return Err(StorageError::internal(
                    "queue cleanup page has invalid order",
                ));
            }
            previous = Some(cursor);
        }
        let has_more = self.more || self.rows.len() > request.limit.get() as usize;
        self.rows.truncate(request.limit.get() as usize);
        let next = if has_more {
            self.rows.last().map(QueueMessageState::cleanup_cursor)
        } else {
            None
        };
        Ok((self.rows, next))
    }
}

/// The captured time and page bounds of one cleanup page.
struct CleanupInput {
    cursor: Option<crate::QueueCountCheckpoint>,
    count_threshold: NonZeroU32,
    limit: NonZeroU32,
    captured_at: TimestampMillis,
}

/// Delete at most one bounded page of expired or retired queue messages.
pub async fn cleanup_queue_messages_page<P: QueuePort>(
    port: &P,
    cursor: Option<QueueCleanupCursor>,
    limit: NonZeroU32,
) -> QueueResult<Option<QueueCleanupCursor>> {
    let cursor = cursor.map(|cursor| crate::QueueCountCheckpoint {
        cursor,
        partial: None,
    });
    Ok(
        refresh_queue_page(port, cursor, limit, crate::QUEUE_COUNT_SCAN_ENTRIES)
            .await?
            .map(|checkpoint| checkpoint.cursor),
    )
}

#[cfg(feature = "test-support")]
pub async fn refresh_queue_counts_with_bound<P: QueuePort>(
    port: &P,
    cursor: Option<crate::QueueCountCheckpoint>,
    page: NonZeroU32,
    threshold: NonZeroU32,
) -> QueueResult<Option<crate::QueueCountCheckpoint>> {
    refresh_queue_page(port, cursor, page, threshold).await
}

async fn refresh_queue_page<P: QueuePort>(
    port: &P,
    cursor: Option<crate::QueueCountCheckpoint>,
    limit: NonZeroU32,
    count_threshold: NonZeroU32,
) -> QueueResult<Option<crate::QueueCountCheckpoint>> {
    if limit.get() > 100 {
        return Err(QueueError::validation(
            QueueValidationKind::InvalidParameterValue,
        ));
    }
    let input = Arc::new(CleanupInput {
        count_threshold,
        cursor,
        limit,
        captured_at: port.now(),
    });
    port.run(CLEANUP_PAGE, input, |attempt, input, _| {
        Box::pin(cleanup_in_attempt(attempt, input))
    })
    .await
    .map_err(QueueError::from)
}

async fn cleanup_in_attempt<A: QueueAttempt>(
    attempt: &mut A,
    input: &CleanupInput,
) -> StorageResult<Option<crate::QueueCountCheckpoint>> {
    let changes = attempt
        .read_expired_queue_retention_changes(
            input.captured_at - i64::from(crate::constants::MAX_MESSAGE_RETENTION_SECONDS) * 1_000,
            input.limit,
        )
        .await?;
    attempt.delete_queue_retention_changes(changes).await?;
    let cooldowns = attempt.read_queue_name_cooldown_page(input.limit).await?;
    let expired = cooldowns
        .into_iter()
        .filter(|cooldown| cooldown.reuse_after <= input.captured_at)
        .collect();
    attempt.delete_queue_name_cooldowns(expired).await?;
    let request = QueueCleanupRequest {
        exclusive_start: input.cursor.as_ref().map(|c| c.cursor),
        limit: input.limit,
    };
    let (rows, next) = attempt
        .read_message_cleanup_page(&request, ReadProtection::Snapshot)
        .await?
        .finish(&request)?;
    let mut partial = input.cursor.as_ref().and_then(|c| c.partial.clone());
    let mut previous = input.cursor.as_ref().map(|c| c.cursor.incarnation);
    let mut names: Vec<_> = partial
        .iter()
        .map(|p| p.name.clone())
        .chain(rows.iter().map(|row| row.delivery.queue_name.clone()))
        .collect();
    names.sort_unstable();
    names.dedup();
    // A foreground redrive may hold two catalogs in delivery order. Maintenance
    // skips busy catalogs so it never waits for a consumer while holding
    // another.
    let locked = attempt
        .read_queues_by_name(names.clone(), ReadProtection::Claim)
        .await?;
    let unavailable: Vec<_> = names
        .iter()
        .zip(locked.iter())
        .filter(|(_, record)| record.is_none())
        .map(|(name, _)| name.clone())
        .collect();
    let mut busy = std::collections::HashSet::new();
    if !unavailable.is_empty() {
        let observed = attempt
            .read_queues_by_name(unavailable.clone(), ReadProtection::Snapshot)
            .await?;
        busy.extend(
            unavailable
                .into_iter()
                .zip(observed)
                .filter_map(|(name, record)| record.map(|_| name)),
        );
    }
    let queues = locked.keyed_by(names);
    let mut retentions = std::collections::HashMap::new();
    for (name, queue) in queues.iter() {
        if let Some(queue) = queue {
            let retention = crate::queue_retention::QueueRetention::load(
                attempt,
                queue,
                rows.iter()
                    .filter(|row| row.incarnation == queue.incarnation)
                    .map(|row| row.delivery.retention_version),
            )
            .await?;
            retentions.insert(name.to_owned(), retention);
        }
    }
    let mut candidates = Vec::new();
    for record in rows {
        let name = record.delivery.queue_name.as_str();
        let current = queues.get(name).and_then(Option::as_ref);
        if previous != Some(record.incarnation) {
            if let Some(completed) = partial.take() {
                let owner = queues.get(&completed.name).and_then(Option::as_ref);
                completed
                    .finish(attempt, owner, input.count_threshold)
                    .await?;
            }
            partial = current
                .filter(|q| q.incarnation == record.incarnation)
                .map(|q| {
                    crate::queue_count_refresh::PartialQueueCount::start(q, input.captured_at)
                });
            previous = Some(record.incarnation);
        }
        if busy.contains(name) {
            // Drop the partial so a later page cannot publish an incomplete
            // count.
            partial = None;
            continue;
        }
        if let (Some(count), Some(retention)) = (partial.as_mut(), retentions.get(name)) {
            count.add(&record, retention);
        }
        let is_retired = queues
            .get(name)
            .and_then(Option::as_ref)
            .is_none_or(|queue| queue.incarnation != record.incarnation);
        if is_retired {
            candidates.push((record, true));
        } else if retentions.get(name).is_some_and(|retention| {
            retention.is_expired(
                record.delivery.created_at,
                record.delivery.retention_version,
                input.captured_at,
            )
        }) {
            candidates.push((record, false));
        }
    }
    // Catalog locks protect retention and incarnation. Delete the indexes of
    // the current lease. Revisit locked rows and replacement messages on the
    // next sweep.
    let addresses = candidates
        .iter()
        .map(|(state, _)| QueueCleanupCursor {
            incarnation: state.incarnation,
            message_id: state.message_id,
        })
        .collect();
    let current = attempt
        .read_cleanup_states(addresses, ReadProtection::Claim)
        .await?;
    let mut stale = Vec::new();
    for ((snapshot, is_retired), observed) in candidates.into_iter().zip(current) {
        if let Some(state) = observed
            && (is_retired
                || (state.delivery.created_at == snapshot.delivery.created_at
                    && state.delivery.retention_version == snapshot.delivery.retention_version))
        {
            stale.push(state);
        }
    }
    attempt.delete_messages(stale).await?;
    if next.is_none()
        && let Some(completed) = partial.take()
    {
        let owner = queues.get(&completed.name).and_then(Option::as_ref);
        completed
            .finish(attempt, owner, input.count_threshold)
            .await?;
    }
    Ok(next.map(|cursor| crate::QueueCountCheckpoint { cursor, partial }))
}

/// The scheduler calls the same bounded queue cleanup operation as a concrete
/// SQL or KV store, without holding a provider-specific store type.
#[async_trait]
pub trait QueueMessageCleanupRepository: Send + Sync {
    async fn cleanup_queue_messages_page(
        &self,
        cursor: Option<QueueCleanupCursor>,
        limit: NonZeroU32,
    ) -> QueueResult<Option<QueueCleanupCursor>>;
    async fn refresh_queue_counts_and_cleanup(
        &self,
        checkpoint: Option<crate::QueueCountCheckpoint>,
        limit: NonZeroU32,
    ) -> QueueResult<Option<crate::QueueCountCheckpoint>> {
        let next = self
            .cleanup_queue_messages_page(checkpoint.map(|c| c.cursor), limit)
            .await?;
        Ok(next.map(|cursor| crate::QueueCountCheckpoint {
            cursor,
            partial: None,
        }))
    }
}

#[async_trait]
impl<P: QueuePort> QueueMessageCleanupRepository for P {
    async fn cleanup_queue_messages_page(
        &self,
        cursor: Option<QueueCleanupCursor>,
        limit: NonZeroU32,
    ) -> QueueResult<Option<QueueCleanupCursor>> {
        cleanup_queue_messages_page(self, cursor, limit).await
    }
    async fn refresh_queue_counts_and_cleanup(
        &self,
        checkpoint: Option<crate::QueueCountCheckpoint>,
        limit: NonZeroU32,
    ) -> QueueResult<Option<crate::QueueCountCheckpoint>> {
        refresh_queue_page(self, checkpoint, limit, crate::QUEUE_COUNT_SCAN_ENTRIES).await
    }
}

pub(crate) async fn send_message<P: QueuePort>(
    port: &P,
    message: QueueMessage,
) -> QueueResult<MessageId> {
    send_messages_as(port, vec![message], false)
        .await?
        .pop()
        .ok_or_else(|| {
            QueueError::from(StorageError::internal(
                "queue send returned no message result",
            ))
        })?
}

/// The validated messages of one send; ids are set before the first try.
struct SendInput {
    /// A batch entry reports an oversize message with the batch text.
    batch: bool,
    queue_url: String,
    messages: Vec<QueueMessage>,
}

pub(crate) async fn send_messages_as<P: QueuePort>(
    port: &P,
    mut messages: Vec<QueueMessage>,
    batch: bool,
) -> QueueResult<Vec<QueueResult<MessageId>>> {
    let Some(first) = messages.first() else {
        return Ok(Vec::new());
    };
    let queue_url = first.queue_url.clone();
    if messages
        .iter()
        .any(|message| queue_name_of(&message.queue_url) != queue_name_of(&queue_url))
    {
        return Err(QueueError::validation_with_detail(
            QueueValidationKind::InvalidParameterValue,
            "All messages of one batch must address the same queue.",
        ));
    }
    // An SQS batch fits in the low four bits. The other 118 random
    // UUIDv4 bits identify the batch across nodes and across retries.
    for entries in messages.chunks_mut(16) {
        let single = entries.len() == 1;
        let mut base = None;
        for (index, message) in (0u8..).zip(entries) {
            if message.message_id != MessageId::default() {
                continue;
            }
            message.message_id = if single {
                MessageId::random()
            } else {
                let mut id =
                    *base.get_or_insert_with(|| storage_types::ambient::uuid_v4().into_bytes());
                id[15] = (id[15] & 0xf0) | index;
                MessageId::from_bytes(id)
            };
        }
    }
    let request = message_request(messages.len(), AttemptDurability::Durable);
    let input = Arc::new(SendInput {
        batch,
        queue_url,
        messages,
    });
    port.run(request, Arc::clone(&input), |attempt, input, _| {
        Box::pin(send_in_attempt(attempt, input))
    })
    .await
    .map_err(QueueError::from)?
    // Probe 6: a missing queue fails the whole request, not each entry.
    .ok_or_else(|| queue_not_found(input.queue_url.clone()))
}

/// One try: the queue row without a lock, then the send policy and one batched
/// write.
async fn send_in_attempt<A: QueueAttempt>(
    attempt: &mut A,
    input: &SendInput,
) -> StorageResult<Option<Vec<QueueResult<MessageId>>>> {
    let Some(queue) = QueueOperation::load_for_messages(attempt, &input.queue_url).await? else {
        return Ok(None);
    };
    queue
        .send_messages(
            input.messages.clone(),
            if input.batch {
                crate::QueueSendOrigin::DirectBatch
            } else {
                crate::QueueSendOrigin::DirectSingle
            },
        )
        .await
        .map(Some)
}

pub(crate) async fn delete_message<P: QueuePort>(
    port: &P,
    queue_url: &str,
    receipt: ReceiptHandle,
) -> QueueResult<()> {
    apply_receipt(port, queue_url, receipt, QueueReceiptAction::Delete).await
}

pub(crate) async fn delete_messages<P: QueuePort>(
    port: &P,
    queue_url: &str,
    receipts: Vec<ReceiptHandle>,
) -> QueueResult<Vec<QueueResult<()>>> {
    apply_receipts(
        port,
        queue_url,
        receipts
            .into_iter()
            .map(|receipt| (receipt, QueueReceiptAction::Delete))
            .collect(),
    )
    .await
}

pub(crate) async fn change_message_visibility<P: QueuePort>(
    port: &P,
    queue_url: &str,
    receipt: ReceiptHandle,
    timeout: DurationSeconds,
) -> QueueResult<()> {
    if *timeout > crate::constants::MAX_VISIBILITY_TIMEOUT_SECONDS {
        return Err(QueueError::validation(
            QueueValidationKind::InvalidParameterValue,
        ));
    }
    apply_receipt(
        port,
        queue_url,
        receipt,
        QueueReceiptAction::Visibility(timeout),
    )
    .await
}

pub(crate) async fn change_message_visibilities<P: QueuePort>(
    port: &P,
    queue_url: &str,
    entries: Vec<(ReceiptHandle, DurationSeconds)>,
) -> QueueResult<Vec<QueueResult<()>>> {
    if entries
        .iter()
        .any(|(_, timeout)| **timeout > crate::constants::MAX_VISIBILITY_TIMEOUT_SECONDS)
    {
        return Err(QueueError::validation(
            QueueValidationKind::InvalidParameterValue,
        ));
    }
    apply_receipts(
        port,
        queue_url,
        entries
            .into_iter()
            .map(|(receipt, timeout)| (receipt, QueueReceiptAction::Visibility(timeout)))
            .collect(),
    )
    .await
}

pub(crate) async fn update_message_snapshot_checkpoint<P: QueuePort>(
    port: &P,
    queue_url: &str,
    receipt: ReceiptHandle,
    checkpoint_data: String,
) -> QueueResult<()> {
    crate::request_validation::validate_checkpoint(&checkpoint_data)?;
    apply_receipt(
        port,
        queue_url,
        receipt,
        QueueReceiptAction::Checkpoint(checkpoint_data),
    )
    .await
}

/// The visibility time of a leased message (a receive or a visibility
/// change). A row with a receipt is due only `clock_skew_millis` after its
/// visibility time (decision D14), which protects a lease that the holder
/// keeps. A timeout of zero promises no lease, so it needs no margin: the time
/// is set back by the margin and the message is due again at once, as in SQS.
pub(crate) fn visibility_end(
    captured_at: TimestampMillis,
    timeout: DurationSeconds,
    clock_skew_millis: i64,
) -> TimestampMillis {
    if *timeout == 0 {
        captured_at - clock_skew_millis
    } else {
        captured_at + timeout
    }
}

async fn apply_receipt<P: QueuePort>(
    port: &P,
    queue_url: &str,
    receipt: ReceiptHandle,
    action: QueueReceiptAction,
) -> QueueResult<()> {
    apply_receipts(port, queue_url, vec![(receipt, action)])
        .await?
        .pop()
        .ok_or_else(|| {
            QueueError::from(StorageError::internal("queue receipt returned no result"))
        })?
}

struct ReceiptsInput {
    clock: Arc<dyn storage_types::Clock>,
    clock_skew_millis: i64,
    queue_url: String,
    entries: Vec<(ReceiptHandle, QueueReceiptAction)>,
}

async fn apply_receipts<P: QueuePort>(
    port: &P,
    queue_url: &str,
    entries: Vec<(ReceiptHandle, QueueReceiptAction)>,
) -> QueueResult<Vec<QueueResult<()>>> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let count = entries.len();
    let input = Arc::new(ReceiptsInput {
        clock: port.shared_clock(),
        clock_skew_millis: port.max_clock_skew_millis(),
        queue_url: queue_url.to_owned(),
        entries,
    });
    let outcome = port
        .run(
            message_request(count, AttemptDurability::Relaxed),
            Arc::clone(&input),
            |attempt, input, _| Box::pin(receipts_in_attempt(attempt, input)),
        )
        .await?;
    // Probe 6: a missing queue fails the whole request, not each entry.
    outcome.ok_or_else(|| queue_not_found(input.queue_url.clone()))
}

async fn receipts_in_attempt<A: QueueAttempt>(
    attempt: &mut A,
    input: &ReceiptsInput,
) -> StorageResult<Option<Vec<QueueResult<()>>>> {
    let Some(queue) = QueueOperation::load_for_messages(attempt, &input.queue_url).await? else {
        return Ok(None);
    };
    Ok(Some(
        queue
            .apply_receipts(&input.entries, &*input.clock, input.clock_skew_millis)
            .await?,
    ))
}

pub(super) fn queue_not_found(queue_url: String) -> QueueError {
    QueueError::ResourceNotFound {
        resource_type: "queue",
        resource_id: queue_url,
    }
}
