//! A stable publication identity coalesces one pending native queue message.
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use storage_types::StorageResult;

use crate::{
    MessageId, QueueAttempt, QueueError, QueueMessage, QueueOperation, QueuePort, QueueResult,
    QueueSlot as _, QueueValidationKind, SendMessageRequest, constants::MESSAGE_PUBLISH,
    queue_send::QueueSendPolicy, request_validation::QueueRequestValidation,
};

/// AuxFn-native publication, distinct from ordinary random-identity
/// SendMessage. An existing message retains its visibility, receipt, expiry and
/// checkpoint.
#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(deny_unknown_fields)]
pub struct PublishMessageRequest {
    #[serde(rename = "MessageId")]
    /// Stable identity: a hyphenated UUID. The nil UUID is reserved.
    pub message_id: MessageId,
    #[serde(rename = "Message")]
    pub message: SendMessageRequest,
}

impl QueueRequestValidation for PublishMessageRequest {
    fn validate_request(&mut self) -> QueueResult<()> {
        if self.message_id == MessageId::default() {
            return Err(QueueError::validation(
                QueueValidationKind::InvalidParameterValue,
            ));
        }
        self.message.validate_request()
    }
}

/// The answer to a publication of one stable identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishedMessage {
    pub message_id: MessageId,
    /// This call wrote the message. `false`: an earlier publication is still
    /// pending and keeps its own visibility, so nothing became due.
    pub is_written: bool,
}

enum QueuePublication {
    Written,
    Pending,
    MissingQueue,
    IdentityConflict,
}

pub(crate) async fn publish_message<P: QueuePort>(
    port: &P,
    message: QueueMessage,
) -> QueueResult<PublishedMessage> {
    if message.message_id == MessageId::default() {
        return Err(QueueError::validation(
            QueueValidationKind::InvalidParameterValue,
        ));
    }
    let id = message.message_id;
    let message = Arc::new(message);
    let outcome = port
        .run(
            MESSAGE_PUBLISH,
            Arc::clone(&message),
            |attempt, message, _| Box::pin(publish_in_attempt(attempt, message)),
        )
        .await?;
    match outcome {
        QueuePublication::Written | QueuePublication::Pending => Ok(PublishedMessage {
            message_id: id,
            is_written: matches!(outcome, QueuePublication::Written),
        }),
        QueuePublication::MissingQueue => Err(crate::queue_message::queue_not_found(
            message.queue_url.clone(),
        )),
        QueuePublication::IdentityConflict => Err(QueueError::validation_with_detail(
            QueueValidationKind::InvalidParameterValue,
            "publication identity already has another message",
        )),
    }
}

async fn publish_in_attempt<A: QueueAttempt>(
    attempt: &mut A,
    message: &QueueMessage,
) -> StorageResult<QueuePublication> {
    let Some(queue) = QueueOperation::load_for_messages(attempt, &message.queue_url).await? else {
        return Ok(QueuePublication::MissingQueue);
    };
    queue.publish_message(message).await
}

impl<A: QueueAttempt> QueueOperation<'_, A> {
    async fn publish_message(mut self, message: &QueueMessage) -> StorageResult<QueuePublication> {
        let [previous] = self
            .attempt
            .read_messages_by_id(self.record.incarnation, vec![message.message_id])
            .await?
            .into_array::<1>()?;
        if let Some(record) = previous.as_ref() {
            if record.body.body != message.body
                || record.body.message_attributes != message.message_attributes
                || record.body.trace_header != message.trace_header
                || record.state.delivery.message_group_id != message.message_group_id
            {
                return Ok(QueuePublication::IdentityConflict);
            }
            let retention = crate::queue_retention::QueueRetention::load(
                self.attempt,
                &self.record,
                [record.state.delivery.retention_version],
            )
            .await?;
            if !retention.is_expired(
                record.state.delivery.created_at,
                record.state.delivery.retention_version,
                message.created_at,
            ) {
                return Ok(QueuePublication::Pending);
            }
        }
        let policy = QueueSendPolicy::try_from(&self.record)?;
        policy.validate_message(message)?;
        if message.message_group_id.is_some() {
            crate::queue_group::activate_groups(self.attempt, &mut self.record).await?;
        }
        if let Some(record) = previous {
            self.attempt.delete_messages(vec![record.state]).await?;
        }
        let records = vec![policy.prepare_message(message.clone())];
        self.attempt.insert_messages(records).await?;
        self.attempt
            .stage_queue_wake(crate::WakeSlot::of_queue(&self.record.queue.queue_name))?;
        Ok(QueuePublication::Written)
    }
}
