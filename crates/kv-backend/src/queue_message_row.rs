//! A new, immediately visible message is its own ready index entry.
//! Moving to a lease changes the address without changing the logical ID.

use std::sync::Arc;

use queue_provider::{MessageId, QueueDelivery, QueueIncarnation, QueueMessageState};
use storage_types::{StorageError, StorageResult, TimestampMillis, storage_serde};

use crate::constants::{READY_STATE_PREFIX, SCHEDULED_STATE_PREFIX};

/// Keep the range scan small even when the queue contains large messages.
pub(crate) const INLINE_LIMIT: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StateRow {
    Ready,
    Scheduled,
}

impl StateRow {
    pub(crate) const ALL: [Self; 2] = [Self::Ready, Self::Scheduled];

    pub(crate) fn of(state: &QueueMessageState) -> Self {
        let delivery = &state.delivery;
        if delivery.message_group_id.is_none()
            && delivery.lease.is_none()
            && delivery.dead_letter_source_arn.is_none()
            && delivery.created_at == delivery.visible_at
            && delivery.receive_count == 0
        {
            Self::Ready
        } else {
            Self::Scheduled
        }
    }

    pub(crate) fn prefix(self) -> &'static [u8] {
        match self {
            Self::Ready => READY_STATE_PREFIX,
            Self::Scheduled => SCHEDULED_STATE_PREFIX,
        }
    }

    pub(crate) fn key(self, incarnation: QueueIncarnation, id: MessageId) -> Vec<u8> {
        [self.prefix(), incarnation.as_bytes(), id.as_bytes()].concat()
    }

    /// The body length is zero for a separate, possibly chunked body.
    /// The ready row needs only send time, retention version and queue name.
    pub(crate) fn encode(self, state: &QueueMessageState) -> StorageResult<Vec<u8>> {
        let body = state.inline_body.as_deref().unwrap_or_default();
        let mut value = Vec::with_capacity(128 + body.len());
        value.extend_from_slice(
            &u16::try_from(body.len())
                .map_err(|_| invalid())?
                .to_be_bytes(),
        );
        value.extend_from_slice(body);
        let delivery = &state.delivery;
        match self {
            Self::Ready => {
                value.extend_from_slice(&delivery.created_at.timestamp_millis().to_be_bytes());
                value.extend_from_slice(&delivery.retention_version.to_be_bytes());
                value.extend_from_slice(delivery.queue_name.as_bytes());
            }
            Self::Scheduled => value.extend(storage_serde::to_bytes(delivery)?),
        }
        Ok(value)
    }

    pub(crate) fn decode(
        self,
        incarnation: QueueIncarnation,
        message_id: MessageId,
        value: &[u8],
    ) -> StorageResult<QueueMessageState> {
        let (size, bytes) = value.split_first_chunk::<2>().ok_or_else(invalid)?;
        let size = usize::from(u16::from_be_bytes(*size));
        if size > INLINE_LIMIT {
            return Err(invalid());
        }
        let (body, delivery) = bytes.split_at_checked(size).ok_or_else(invalid)?;
        let delivery = match self {
            Self::Ready => {
                let (created, rest) = delivery.split_first_chunk::<8>().ok_or_else(invalid)?;
                let (version, name) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let name = std::str::from_utf8(name).map_err(|_| invalid())?;
                if name.is_empty() {
                    return Err(invalid());
                }
                let at = TimestampMillis::from_timestamp(i64::from_be_bytes(*created));
                QueueDelivery::new(name, None, at, at, u64::from_be_bytes(*version))
            }
            Self::Scheduled => storage_serde::from_bytes(delivery)?,
        };
        let state = QueueMessageState {
            incarnation,
            message_id,
            delivery,
            inline_body: (!body.is_empty()).then(|| Arc::from(body)),
        };
        if Self::of(&state) != self {
            return Err(invalid());
        }
        Ok(state)
    }
}

fn invalid() -> StorageError {
    StorageError::internal("invalid KV queue message state")
}
