//! Accept valid entries against one topic revision in one durable attempt.
//! Validation errors belong to individual entries. A storage error fails the
//! request.

use std::sync::Arc;

use crate::{
    PublishRequest, PubsubError, PubsubMessageId, PubsubPort, PubsubResult, PubsubValidationKind,
    TopicArn,
    constants::PUBLISH_WRITE,
    publication_acceptance::{PublishAcceptanceInput, accept_publications},
};

/// One decoded entry of a `PublishBatch` request.
#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct PublishBatchEntry {
    pub message_group_id: Option<String>,
    pub message_deduplication_id: Option<String>,
    pub id: String,
    pub request: PublishRequest,
    /// Optional SNS per-protocol message format.
    pub message_structure: Option<String>,
}

/// The result of one entry, in request order.
#[derive(Debug)]
pub enum PublishBatchResult {
    Successful {
        id: String,
        message_id: PubsubMessageId,
    },
    Failed {
        id: String,
        error: PubsubError,
    },
}

impl PublishBatchEntry {
    /// The checks of `Publish` for one entry, and the AWS texts for
    /// `MessageStructure`.
    fn validate(&mut self) -> PubsubResult<crate::MessageStructure> {
        if self.message_deduplication_id.is_some() {
            return Err(PubsubError::validation(
                PubsubValidationKind::MessageDeduplicationIdOnStandardTopic,
            ));
        }
        let structure = crate::MessageStructure::parse(self.message_structure.as_deref())?;
        structure.decode(&self.request.message)?;
        if let Some(group) = self.message_group_id.take() {
            self.request.message_group_id = Some(
                queue_provider::MessageGroupId::try_from(group).map_err(|_| {
                    PubsubError::validation(PubsubValidationKind::InvalidMessageGroupId)
                })?,
            );
        }
        self.request.validate_message()?;
        Ok(structure)
    }
}

/// The caller wakes the delivery worker only when this commit wrote intents.
pub struct PublishBatchAcceptance {
    pub results: Vec<PublishBatchResult>,
    pub has_intents: bool,
}

struct BatchInput {
    topic_arn: TopicArn,
    accepted: Vec<PublishAcceptanceInput>,
    total_bytes: usize,
}

pub async fn accept_publish_batch_on_port<P: PubsubPort>(
    port: &P,
    topic_arn: TopicArn,
    entries: Vec<PublishBatchEntry>,
    custom_sender_enabled: bool,
) -> PubsubResult<PublishBatchAcceptance> {
    let accepted_at = port.now();
    let mut results = Vec::with_capacity(entries.len());
    let mut accepted = Vec::new();
    let mut total_bytes = 0usize;
    for mut entry in entries {
        entry.request.topic_arn = topic_arn.clone();
        total_bytes = total_bytes.saturating_add(entry.request.payload_bytes());
        // A malformed message attribute rejects the request before any
        // publication is stored.
        entry.request.validate_message_attributes()?;
        match entry.validate() {
            Ok(structure) => {
                let message_id = PubsubMessageId::new();
                let mut acceptance = PublishAcceptanceInput::new(
                    entry.request,
                    message_id.clone(),
                    accepted_at,
                    custom_sender_enabled,
                );
                acceptance.message_structure = structure;
                accepted.push(acceptance);
                results.push(PublishBatchResult::Successful {
                    id: entry.id,
                    message_id,
                });
            }
            Err(error) => results.push(PublishBatchResult::Failed {
                id: entry.id,
                error,
            }),
        }
    }
    let input = Arc::new(BatchInput {
        topic_arn,
        accepted,
        total_bytes,
    });
    let has_intents = port
        .run(PUBLISH_WRITE, input, |attempt, input, _| {
            Box::pin(accept_publications(
                attempt,
                &input.topic_arn,
                &input.accepted,
                input.total_bytes,
                PubsubValidationKind::BatchRequestTooLong,
            ))
        })
        .await
        .map_err(PubsubError::from)??;
    Ok(PublishBatchAcceptance {
        results,
        has_intents,
    })
}
