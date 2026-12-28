//! The protected catalog change maintains counts in the topic row.

use std::sync::Arc;

use storage_types::{StorageError, StorageResult};

use crate::{
    GetSubscriptionAttributesRequest, GetSubscriptionAttributesResponse, GetTopicAttributesRequest,
    GetTopicAttributesResponse, PubsubAttempt, PubsubError, PubsubPort, PubsubResult, TopicArn,
    constants::CATALOG_POINT_READ, pubsub_port::read_topic,
};

pub(crate) async fn get_topic_attributes<P: PubsubPort>(
    port: &P,
    request: GetTopicAttributesRequest,
) -> PubsubResult<GetTopicAttributesResponse> {
    let arn = Arc::new(request.topic_arn);
    let now = storage_types::Clock::now(port);
    let response = port
        .run(
            CATALOG_POINT_READ,
            Arc::clone(&arn),
            move |attempt, arn, _| Box::pin(topic_attributes_in_attempt(attempt, arn, now)),
        )
        .await
        .map_err(PubsubError::from)?;
    response.ok_or_else(|| PubsubError::topic_not_found(arn.to_string()))
}

/// One subscription point read (`CATALOG_POINT_READ`); the attributes are
/// computed from the subscription it returns.
pub(crate) async fn get_subscription_attributes<P: PubsubPort>(
    port: &P,
    request: GetSubscriptionAttributesRequest,
) -> PubsubResult<GetSubscriptionAttributesResponse> {
    let arn = Arc::new(request.subscription_arn);
    let attributes = port
        .run(CATALOG_POINT_READ, arn.clone(), |attempt, arn, _| {
            Box::pin(async move {
                let Some(record) = attempt
                    .read_subscription(arn, attempt.default_protection())
                    .await?
                else {
                    return Ok(None);
                };
                let Some(topic) = read_topic(attempt, &record.subscription.topic_arn).await? else {
                    return Ok(None);
                };
                if topic.incarnation != record.topic_incarnation {
                    return Ok(None);
                }
                let mut attributes = record.subscription.attributes();
                if record.subscription.protocol != crate::SubscriptionProtocol::Queue {
                    let policy = crate::HttpDeliveryPolicy::effective(
                        topic.topic.http_delivery_policy.as_ref(),
                        record.subscription.delivery_policy.as_deref(),
                    )
                    .map_err(|_| StorageError::internal("stored delivery policy is invalid"))?;
                    attributes.insert(
                        "EffectiveDeliveryPolicy".to_owned(),
                        policy.attributes().to_string(),
                    );
                }
                Ok(Some(attributes))
            })
        })
        .await?;
    attributes
        .map(|attributes| GetSubscriptionAttributesResponse { attributes })
        .ok_or_else(|| PubsubError::subscription_not_found(arn.to_string()))
}

async fn topic_attributes_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &TopicArn,
    now: storage_types::TimestampMillis,
) -> StorageResult<Option<GetTopicAttributesResponse>> {
    let Some(topic) = read_topic(attempt, arn).await? else {
        return Ok(None);
    };
    let attributes = topic.topic.attributes(
        topic.confirmed as usize,
        topic.pending as usize,
        topic.deleted_subscriptions.count(now)?,
    );
    Ok(Some(GetTopicAttributesResponse { attributes }))
}
