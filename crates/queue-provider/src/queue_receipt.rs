//! Repeated receipt actions observe earlier actions on the same native attempt.

use serde::{Deserialize, Serialize};
use storage_types::{Clock, DurationSeconds, StorageResult, TimestampMillis};

use crate::{
    QueueAttempt, QueueCatalogRecord, QueueError, QueueMessageState, QueueOperation, QueueResult,
    QueueSlot as _, QueueValidationKind, ReceiptHandle, WakeSlot, newtypes::DecodedReceipt,
};

#[derive(Clone, Serialize, Deserialize)]
pub enum QueueReceiptAction {
    Delete,
    /// The new timeout, from the time of the attempt that applies it.
    Visibility(DurationSeconds),
    Checkpoint(String),
}

/// What one receipt entry found (decision D7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReceiptOutcome {
    Applied,
    VisibilityBudgetExceeded,
    /// A valid handle with no current row: an older receipt, a deleted
    /// message, or a retired incarnation.
    Stale,
    Malformed,
    /// A handle issued by another queue.
    OtherQueue,
    /// A handle issued by an earlier queue of the same name.
    DeletedQueue,
}

impl ReceiptOutcome {
    /// Whether the handle names this queue; only then is a row read.
    fn identify(
        receipt: DecodedReceipt,
        queue: &QueueCatalogRecord,
    ) -> Result<(crate::MessageId, uuid::Uuid), Self> {
        match receipt {
            DecodedReceipt::Unrecognised | DecodedReceipt::NotBase64 => Err(Self::Malformed),
            DecodedReceipt::Minted { queue_name, .. } if queue_name != queue.queue.queue_name => {
                Err(Self::OtherQueue)
            }
            DecodedReceipt::Minted { queue_id, .. } if queue_id != queue.id => {
                Err(Self::DeletedQueue)
            }
            DecodedReceipt::Minted {
                message_id,
                lease_id,
                ..
            } => Ok((message_id, lease_id)),
        }
    }

    /// SQS answers: a stale delete succeeds without an effect; a stale
    /// visibility change is `InvalidParameterValue`; a malformed handle and a
    /// stale checkpoint are `ReceiptHandleIsInvalid`; a handle of another
    /// queue is `ReceiptHandleIsInvalid` with its own text, and a handle of a
    /// deleted queue of this name finds no queue.
    fn result(
        self,
        action: &QueueReceiptAction,
        receipt: &ReceiptHandle,
        queue: &QueueCatalogRecord,
    ) -> QueueResult<()> {
        match (self, action) {
            (Self::VisibilityBudgetExceeded, _) => Err(QueueError::validation_with_detail(
                QueueValidationKind::InvalidParameterValue,
                "Value for parameter VisibilityTimeout is invalid. Reason: Total \
                 VisibilityTimeout for the message is beyond the limit [43200 seconds].",
            )),
            (Self::Applied, _) | (Self::Stale, QueueReceiptAction::Delete) => Ok(()),
            (Self::Stale, QueueReceiptAction::Visibility(_)) => {
                Err(QueueError::validation_with_detail(
                    QueueValidationKind::InvalidParameterValue,
                    format!(
                        "Value {receipt} for parameter ReceiptHandle is invalid. Reason: Message \
                         does not exist or is not available for visibility timeout change."
                    ),
                ))
            }
            (Self::Stale, QueueReceiptAction::Checkpoint(_)) | (Self::Malformed, _) => {
                Err(QueueError::validation_with_detail(
                    QueueValidationKind::MessageNotFoundOrAlreadyProcessed,
                    crate::receipt_handle_invalid_message(receipt),
                ))
            }
            (Self::OtherQueue, _) => Err(QueueError::validation_with_detail(
                QueueValidationKind::MessageNotFoundOrAlreadyProcessed,
                format!("The receipt handle \"{receipt}\" is not valid for this queue."),
            )),
            (Self::DeletedQueue, _) => Err(QueueError::ResourceNotFound {
                resource_type: "queue",
                resource_id: queue.queue.queue_url.clone(),
            }),
        }
    }
}

/// The time of one attempt, read after its rows: a wait for admission or
/// for a row lock must not shorten a lease.
#[derive(Clone, Copy)]
struct ReceiptTime {
    now: TimestampMillis,
    clock_skew_millis: i64,
}

/// A batch keeps the original protected state for the final conditional
/// write and applies each entry to the state left by the previous entry.
struct ReceiptRow {
    current: Option<QueueMessageState>,
    original: Option<QueueMessageState>,
}

impl ReceiptRow {
    fn apply(
        &mut self,
        lease_id: uuid::Uuid,
        action: &QueueReceiptAction,
        retention: &crate::queue_retention::QueueRetention,
        time: ReceiptTime,
    ) -> ReceiptOutcome {
        let now = time.now;
        let Some(state) = &mut self.current else {
            return ReceiptOutcome::Stale;
        };
        let Some(lease) = state.delivery.lease.filter(|active| active.id == lease_id) else {
            return ReceiptOutcome::Stale;
        };
        let expired = retention.is_expired(
            state.delivery.created_at,
            state.delivery.retention_version,
            now,
        );
        match action {
            QueueReceiptAction::Visibility(timeout) if !expired => {
                let end =
                    crate::queue_message::visibility_end(now, *timeout, time.clock_skew_millis);
                if end > now {
                    let maximum =
                        DurationSeconds::from(crate::constants::MAX_VISIBILITY_TIMEOUT_SECONDS);
                    if end > lease.received_at + maximum {
                        return ReceiptOutcome::VisibilityBudgetExceeded;
                    }
                }
                self.original.get_or_insert_with(|| state.clone());
                state.delivery.visible_at = end;
            }
            QueueReceiptAction::Checkpoint(data) if !expired => {
                self.original.get_or_insert_with(|| state.clone());
                state.delivery.checkpoint_data = Some(data.clone());
            }
            _ => {
                let removed = self.current.take();
                if self.original.is_none() {
                    self.original = removed;
                }
                if expired {
                    return ReceiptOutcome::Stale;
                }
            }
        }
        ReceiptOutcome::Applied
    }
}

impl<A: QueueAttempt> QueueOperation<'_, A> {
    pub(crate) async fn apply_receipts(
        self,
        entries: &[(ReceiptHandle, QueueReceiptAction)],
        clock: &dyn Clock,
        clock_skew_millis: i64,
    ) -> StorageResult<Vec<QueueResult<()>>> {
        let queue = &self.record;
        let decoded: Vec<_> = entries
            .iter()
            .map(|(receipt, _)| {
                ReceiptOutcome::identify(receipt.decode_for(&queue.queue.queue_name), queue)
            })
            .collect();
        // Lock unique rows in a consistent order on Postgres. Stale and
        // current handles for a redelivery name the same row.
        let mut ids: Vec<_> = decoded
            .iter()
            .filter_map(|result| result.ok().map(|(id, _)| id))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        let mut rows = Vec::with_capacity(ids.len());
        if !ids.is_empty() {
            let states = self
                .attempt
                .read_message_states_by_id(queue.incarnation, ids.clone())
                .await?;
            rows.extend(states.into_iter().map(|current| ReceiptRow {
                current,
                original: None,
            }));
        }
        let retention = crate::queue_retention::QueueRetention::load(
            self.attempt,
            queue,
            rows.iter().filter_map(|row| {
                row.current
                    .as_ref()
                    .map(|state| state.delivery.retention_version)
            }),
        )
        .await?;
        let time = ReceiptTime {
            now: clock.now(),
            clock_skew_millis,
        };
        let mut results = Vec::with_capacity(entries.len());
        for ((receipt, action), decoded) in entries.iter().zip(decoded) {
            let outcome = match decoded {
                Err(outcome) => outcome,
                Ok((id, lease_id)) => {
                    let index = ids.binary_search(&id).map_err(|_| {
                        storage_types::StorageError::internal("receipt row missing from batch")
                    })?;
                    rows[index].apply(lease_id, action, &retention, time)
                }
            };
            results.push(outcome.result(action, receipt, queue));
        }
        // Only a changed row needs an effect. A visibility change can
        // delete an expired message, even in a batch of otherwise live leases.
        let mut write_count = 0;
        let mut delete_count = 0;
        for row in &rows {
            if row.original.is_some() {
                if row.current.is_some() {
                    write_count += 1;
                } else {
                    delete_count += 1;
                }
            }
        }
        let mut writes = Vec::with_capacity(write_count);
        let mut deletes = Vec::with_capacity(delete_count);
        for row in rows {
            if let Some(previous) = row.original {
                if let Some(updated) = row.current {
                    writes.push((updated, previous));
                } else {
                    deletes.push(previous);
                }
            }
        }
        if writes
            .iter()
            .any(|(next, old)| next.delivery.visible_at < old.delivery.visible_at)
        {
            self.attempt
                .stage_queue_wake(WakeSlot::of_queue(&queue.queue.queue_name))?;
        }
        if !deletes.is_empty() {
            self.attempt.delete_messages(deletes).await?;
        }
        if !writes.is_empty() {
            self.attempt.write_message_states(writes).await?;
        }
        Ok(results)
    }
}
