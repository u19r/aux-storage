//! Save one accepted revision for every message in the request.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use storage_types::{StorageResult, TimestampMillis};

use crate::{
    Audience, PublishIntent, PublishRequest, PubsubAttempt, PubsubError, PubsubMessageId,
    PubsubPort, PubsubResult, constants::PUBLISH_WRITE,
};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct PublishAcceptanceInput {
    pub request: PublishRequest,
    #[serde(default)]
    pub message_structure: crate::MessageStructure,
    pub message_id: PubsubMessageId,
    pub accepted_at: TimestampMillis,
    pub custom_sender_enabled: bool,
    #[serde(default)]
    pub payload_bytes: usize,
}

impl PublishAcceptanceInput {
    #[must_use]
    pub fn new(
        request: PublishRequest,
        message_id: PubsubMessageId,
        accepted_at: TimestampMillis,
        custom_sender_enabled: bool,
    ) -> Self {
        Self {
            message_structure: crate::MessageStructure::String,
            payload_bytes: request.payload_bytes(),
            request,
            message_id,
            accepted_at,
            custom_sender_enabled,
        }
    }
}

pub async fn accept_publish_on_port<P: PubsubPort>(
    port: &P,
    request: PublishRequest,
    message_id: PubsubMessageId,
    custom_sender_enabled: bool,
) -> PubsubResult<()> {
    accept_with_structure(
        port,
        request,
        message_id,
        custom_sender_enabled,
        crate::MessageStructure::String,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn accept_with_structure<P: PubsubPort>(
    port: &P,
    request: PublishRequest,
    message_id: PubsubMessageId,
    custom_sender_enabled: bool,
    structure: crate::MessageStructure,
) -> PubsubResult<bool> {
    let mut acceptance =
        PublishAcceptanceInput::new(request, message_id, port.now(), custom_sender_enabled);
    acceptance.message_structure = structure;
    if acceptance.payload_bytes > crate::constants::SNS_MAX_MESSAGE_SIZE_BYTES {
        return Err(PubsubError::validation(
            crate::PubsubValidationKind::MessageTooLarge,
        ));
    }
    structure.decode(&acceptance.request.message)?;
    port.run(PUBLISH_WRITE, Arc::new(acceptance), |attempt, input, _| {
        Box::pin(accept_publications(
            attempt,
            &input.request.topic_arn,
            std::slice::from_ref(input),
            input.payload_bytes,
            crate::PubsubValidationKind::MessageTooLarge,
        ))
    })
    .await
    .map_err(PubsubError::from)?
}

pub(crate) async fn accept_publications<A: PubsubAttempt>(
    attempt: &mut A,
    topic_arn: &crate::TopicArn,
    accepted: &[PublishAcceptanceInput],
    total_bytes: usize,
    too_large: crate::PubsubValidationKind,
) -> StorageResult<PubsubResult<bool>> {
    // Concurrent publishers may share the read. Membership and topic changes
    // must serialize against it, even if all accepted messages have no
    // recipients.
    let Some(mut topic) = attempt.read_publish_topic(topic_arn, accepted).await? else {
        return Ok(Err(PubsubError::topic_not_found(topic_arn.to_string())));
    };
    if total_bytes > topic.topic.maximum_message_size() {
        return Ok(Err(PubsubError::validation(too_large)));
    }
    let has_intents = topic.confirmed != 0 && !accepted.is_empty();
    if has_intents {
        // Only the parsed defaults affect deliveries. The original attribute
        // text belongs to GetTopicAttributes and can be much larger.
        if let Some(policy) = &mut topic.topic.http_delivery_policy {
            policy.configured.clear();
        }
        let audience = Audience {
            incarnation: topic.incarnation,
            revision: topic.revision,
        };
        for acceptance in accepted {
            attempt.stage_publication(PublishIntent {
                acceptance,
                audience,
                confirmed: topic.confirmed,
                http_delivery_policy: topic.topic.http_delivery_policy.clone(),
            })?;
        }
    }
    Ok(Ok(has_intents))
}
