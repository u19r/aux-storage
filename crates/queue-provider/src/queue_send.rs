//! Materialize accepted queue sends using the original catalog settings.

use std::collections::HashMap;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use storage_types::{DurationSeconds, StorageError, StorageResult};

use crate::{
    MessageAttributeValue, QueueAttempt, QueueMessage, QueueMessageBody, QueueMessageRecord,
    QueueMessageState, QueueOperation, QueueSlot as _,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueSendOrigin {
    DirectSingle,
    DirectBatch,
    Subscription { accepted_payload_bytes: usize },
}

impl<A: QueueAttempt> QueueOperation<'_, A> {
    /// The caller captures IDs and validates that messages address this queue
    /// before loading the operation. No IDs or time are generated here.
    pub async fn send_messages(
        mut self,
        messages: Vec<QueueMessage>,
        origin: QueueSendOrigin,
    ) -> StorageResult<Vec<crate::QueueResult<crate::MessageId>>> {
        let policy = QueueSendPolicy::try_from(&self.record)?;
        let mut records = Vec::with_capacity(messages.len());
        let results = messages
            .into_iter()
            .map(|message| {
                // Suite script: in a batch the oversize entry fails alone, with
                // its own text; a single send keeps the request text.
                let maximum = match origin {
                    QueueSendOrigin::Subscription {
                        accepted_payload_bytes,
                    } => {
                        if accepted_payload_bytes
                            > crate::constants::MAX_MAXIMUM_MESSAGE_SIZE_BYTES as usize
                        {
                            return Err(crate::QueueError::validation_with_detail(
                                crate::QueueValidationKind::InvalidParameterValue,
                                "Accepted publication exceeds the service message limit",
                            ));
                        }
                        crate::constants::MAX_MAXIMUM_MESSAGE_SIZE_BYTES as usize
                    }
                    _ => policy.maximum_message_size,
                };
                policy
                    .validate_message_limit(&message, maximum)
                    .map_err(|_| {
                        if origin != QueueSendOrigin::DirectSingle {
                            crate::QueueError::batch_entry(
                                true,
                                crate::constants::SQS_INVALID_PARAMETER_VALUE_ERROR_TYPE.to_owned(),
                                message_too_long_in_batch(maximum),
                            )
                        } else {
                            crate::QueueError::validation_with_detail(
                                crate::QueueValidationKind::InvalidParameterValue,
                                message_too_long(maximum),
                            )
                        }
                    })?;
                let id = message.message_id;
                records.push(policy.prepare_message(message));
                Ok(id)
            })
            .collect();
        if !records.is_empty() {
            if records
                .iter()
                .any(|record| record.state.delivery.message_group_id.is_some())
            {
                crate::queue_group::activate_groups(self.attempt, &mut self.record).await?;
            }
            self.attempt.insert_messages(records).await?;
            self.attempt
                .stage_queue_wake(crate::WakeSlot::of_queue(&self.record.queue.queue_name))?;
        }
        Ok(results)
    }
}

pub(super) struct QueueSendPolicy {
    incarnation: crate::QueueIncarnation,
    retention: DurationSeconds,
    retention_version: u64,
    default_delay: DurationSeconds,
    maximum_message_size: usize,
}
impl TryFrom<&crate::QueueCatalogRecord> for QueueSendPolicy {
    type Error = StorageError;
    fn try_from(record: &crate::QueueCatalogRecord) -> StorageResult<Self> {
        Ok(Self {
            incarnation: record.incarnation,
            retention: retention_seconds(&record.queue)?,
            retention_version: record.retention_version,
            default_delay: default_delay_seconds(&record.queue)?,
            maximum_message_size: maximum_message_size(&record.queue)?,
        })
    }
}
/// SQS message size: body bytes plus, for each attribute, its name, data
/// type, and value (decoded bytes for a binary value). One owner for the
/// queue `MaximumMessageSize` and the batch total (decision D8).
pub fn message_payload_bytes(
    body: &str,
    attributes: Option<&HashMap<String, MessageAttributeValue>>,
) -> usize {
    let attributes = attributes.map_or(0, |attributes| {
        attributes
            .iter()
            .map(|(name, value)| {
                name.len()
                    + value.data_type.len()
                    + value.string_value.as_deref().map_or(0, str::len)
                    + value.binary_value.as_deref().map_or(0, |encoded| {
                        STANDARD.decode(encoded).map_or(0, |bytes| bytes.len())
                    })
            })
            .sum()
    });
    body.len() + attributes
}

/// The AWS text for a message over a size limit.
pub(crate) fn message_too_long(maximum: usize) -> String {
    format!(
        "One or more parameters are invalid. Reason: Message must be shorter than {maximum} bytes."
    )
}

/// The AWS text of a batch entry over the size limit.
fn message_too_long_in_batch(maximum: usize) -> String {
    format!(
        "One or more parameters cannot be validated. Reason: Message must be shorter than \
         {maximum} bytes."
    )
}

impl QueueSendPolicy {
    pub(super) fn validate_message(&self, message: &QueueMessage) -> StorageResult<()> {
        self.validate_message_limit(message, self.maximum_message_size)
    }

    fn validate_message_limit(&self, message: &QueueMessage, maximum: usize) -> StorageResult<()> {
        let size = message_payload_bytes(&message.body, message.message_attributes.as_ref());
        if size > maximum {
            return Err(StorageError::validation(message_too_long(maximum)));
        }
        Ok(())
    }

    pub(super) fn prepare_message(&self, message: QueueMessage) -> QueueMessageRecord {
        let visible_at = message
            .visibility_timestamp
            .unwrap_or(message.created_at + self.default_delay);
        QueueMessageRecord {
            state: QueueMessageState {
                inline_body: None,
                incarnation: self.incarnation,
                message_id: message.message_id,
                delivery: crate::QueueDelivery::new(
                    crate::queue_name_of(&message.queue_url),
                    message.message_group_id,
                    message.created_at,
                    visible_at,
                    self.retention_version,
                ),
            },
            body: QueueMessageBody {
                body: message.body,
                message_attributes: message.message_attributes,
                trace_header: message.trace_header,
            },
        }
    }

    /// Redrive retains the original send time and delivery count. The target
    /// uses its own retention, and only a live message needs new state.
    pub(super) fn prepare_moved(
        &self,
        source: &QueueMessageState,
        queue_name: &str,
        source_arn: &str,
        captured_at: storage_types::TimestampMillis,
    ) -> Option<QueueMessageState> {
        (source.delivery.created_at + self.retention > captured_at).then(|| QueueMessageState {
            inline_body: None,
            incarnation: self.incarnation,
            message_id: source.message_id,
            delivery: crate::QueueDelivery {
                retention_version: self.retention_version,
                queue_name: queue_name.to_owned(),
                lease: None,
                visible_at: captured_at,
                checkpoint_data: None,
                dead_letter_source_arn: Some(source_arn.to_owned()),
                message_group_id: source.delivery.message_group_id.clone(),
                created_at: source.delivery.created_at,
                first_received_at: source.delivery.first_received_at,
                receive_count: source.delivery.receive_count,
            },
        })
    }
}

pub(crate) fn retention_seconds(queue: &crate::Queue) -> StorageResult<DurationSeconds> {
    let value = queue
        .attributes
        .get("MessageRetentionPeriod")
        .map_or(Ok(345_600), |raw| {
            raw.parse::<u32>()
                .map_err(|_| StorageError::internal("queue retention attribute is invalid"))
        })?;
    if !(crate::constants::MIN_MESSAGE_RETENTION_SECONDS
        ..=crate::constants::MAX_MESSAGE_RETENTION_SECONDS)
        .contains(&value)
    {
        return Err(StorageError::internal(
            "queue retention attribute is out of range",
        ));
    }
    Ok(value.into())
}

fn maximum_message_size(queue: &crate::Queue) -> StorageResult<usize> {
    let value = queue.attributes.get("MaximumMessageSize").map_or(
        Ok(crate::constants::MAX_MAXIMUM_MESSAGE_SIZE_BYTES),
        |raw| {
            raw.parse::<u32>()
                .map_err(|_| StorageError::internal("queue maximum message size is invalid"))
        },
    )?;
    if !(crate::constants::MIN_MAXIMUM_MESSAGE_SIZE_BYTES
        ..=crate::constants::MAX_MAXIMUM_MESSAGE_SIZE_BYTES)
        .contains(&value)
    {
        return Err(StorageError::internal(
            "queue maximum message size is out of range",
        ));
    }
    Ok(value as usize)
}

fn default_delay_seconds(queue: &crate::Queue) -> StorageResult<DurationSeconds> {
    let value = queue.attributes.get("DelaySeconds").map_or(Ok(0), |raw| {
        raw.parse::<u32>()
            .map_err(|_| StorageError::internal("queue delay attribute is invalid"))
    })?;
    if value > crate::constants::MAX_DELAY_SECONDS {
        return Err(StorageError::internal(
            "queue delay attribute is out of range",
        ));
    }
    Ok(DurationSeconds::from(value))
}
