//! Shared subscription lifecycle and visibility decisions.

use std::sync::Arc;

use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::{
    ConfirmSubscriptionRequest, ConfirmSubscriptionResponse, ListSubscriptionsRequest,
    ListSubscriptionsResponse, PreparedSubscription, PubsubAttempt, PubsubError, PubsubPort,
    PubsubResult, PubsubValidationKind, Subscription, SubscriptionAcceptanceInput, SubscriptionArn,
    SubscriptionAttributes, SubscriptionConfirmation, SubscriptionPage, SubscriptionPageRequest,
    SubscriptionRecord, TopicArn,
    constants::{CATALOG_POINT_READ, CATALOG_RANGE_READ, CATALOG_WRITE, PUBSUB_PAGE_LIMIT},
    pubsub_port::read_topic,
};

struct SubscriptionAttributesInput {
    arn: SubscriptionArn,
    attributes: SubscriptionAttributes,
}

struct ListSubscriptionsInput {
    topic_arn: Option<TopicArn>,
    after: Option<SubscriptionArn>,
}

pub(crate) async fn create_subscription<P: PubsubPort>(
    port: &P,
    input: SubscriptionAcceptanceInput,
) -> PubsubResult<Subscription> {
    port.run(CATALOG_WRITE, Arc::new(input), |attempt, input, _| {
        Box::pin(create_subscription_in_attempt(attempt, input.clone()))
    })
    .await
    .map_err(PubsubError::from)?
}

struct ConfirmationInput {
    request: ConfirmSubscriptionRequest,
    subscription_arn: SubscriptionArn,
    now: TimestampMillis,
}

pub(crate) async fn confirm_subscription<P: PubsubPort>(
    port: &P,
    request: ConfirmSubscriptionRequest,
) -> PubsubResult<ConfirmSubscriptionResponse> {
    let subscription_arn = crate::token_subscription(&request.token)?;
    let input = Arc::new(ConfirmationInput {
        request,
        subscription_arn,
        now: port.now(),
    });
    port.run(CATALOG_WRITE, input, |attempt, input, _| {
        Box::pin(confirm_subscription_from_token(attempt, input))
    })
    .await
    .map_err(PubsubError::from)?
}

pub(crate) async fn delete_subscription<P: PubsubPort>(
    port: &P,
    arn: &SubscriptionArn,
) -> PubsubResult<()> {
    let input = Arc::new((arn.clone(), storage_types::Clock::now(port)));
    port.run(CATALOG_WRITE, input, |attempt, input, _| {
        Box::pin(delete_subscription_in_attempt(attempt, &input.0, input.1))
    })
    .await
    .map_err(PubsubError::from)
}

pub(crate) async fn unsubscribe<P: PubsubPort>(
    port: &P,
    arn: &SubscriptionArn,
) -> PubsubResult<()> {
    let input = Arc::new((arn.clone(), storage_types::Clock::now(port)));
    port.run(CATALOG_WRITE, input, |attempt, input, _| {
        Box::pin(unsubscribe_in_attempt(attempt, &input.0, input.1))
    })
    .await
    .map_err(PubsubError::from)?
}

pub(crate) async fn get_subscription<P: PubsubPort>(
    port: &P,
    arn: &SubscriptionArn,
) -> PubsubResult<Option<Subscription>> {
    port.run(
        CATALOG_POINT_READ,
        Arc::new(arn.clone()),
        |attempt, input, _| Box::pin(get_subscription_in_attempt(attempt, input)),
    )
    .await
    .map_err(PubsubError::from)
}

pub(crate) async fn set_subscription_attributes<P: PubsubPort>(
    port: &P,
    arn: &SubscriptionArn,
    attributes: SubscriptionAttributes,
) -> PubsubResult<Subscription> {
    let input = Arc::new(SubscriptionAttributesInput {
        arn: arn.clone(),
        attributes,
    });
    port.run(CATALOG_WRITE, input, |attempt, input, _| {
        Box::pin(set_subscription_attributes_in_attempt(
            attempt,
            &input.arn,
            input.attributes.clone(),
        ))
    })
    .await
    .map_err(PubsubError::from)?
}

pub(crate) async fn list_subscriptions<P: PubsubPort>(
    port: &P,
    request: ListSubscriptionsRequest,
) -> PubsubResult<ListSubscriptionsResponse> {
    let after = request
        .next_token
        .map(|token| {
            queue_provider::decode_page_token(&token)
                .and_then(|arn| SubscriptionArn::new(arn).ok())
                .ok_or_else(|| {
                    PubsubError::validation_with_detail(
                        PubsubValidationKind::InvalidNextToken,
                        &token,
                    )
                })
        })
        .transpose()?;
    let missing_topic = request
        .topic_arn
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_default();
    let input = Arc::new(ListSubscriptionsInput {
        topic_arn: request.topic_arn,
        after,
    });
    port.run(CATALOG_RANGE_READ, input, |attempt, input, _| {
        Box::pin(list_subscriptions_in_attempt(attempt, input))
    })
    .await
    .map_err(PubsubError::from)?
    .ok_or_else(|| PubsubError::topic_not_found(missing_topic))
}

async fn get_subscription_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &SubscriptionArn,
) -> StorageResult<Option<Subscription>> {
    let Some(record) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    else {
        return Ok(None);
    };
    Ok(active_topic(attempt, &record)
        .await?
        .map(|_| record.subscription))
}

async fn list_subscriptions_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    input: &ListSubscriptionsInput,
) -> StorageResult<Option<ListSubscriptionsResponse>> {
    let topic_incarnation = if let Some(arn) = &input.topic_arn {
        // AWS documents `NotFound` for a missing topic.
        let Some(topic) = read_topic(attempt, arn).await? else {
            return Ok(None);
        };
        Some(topic.incarnation)
    } else {
        None
    };
    let page = attempt
        .read_subscription_page(SubscriptionPageRequest {
            topic: input.topic_arn.as_ref().zip(topic_incarnation),
            after: input.after.as_ref(),
            limit: PUBSUB_PAGE_LIMIT,
        })
        .await?;
    validate_page(&page, input.after.as_ref())?;
    let more = page.more || page.rows.len() > PUBSUB_PAGE_LIMIT.get() as usize;
    let selected = page
        .rows
        .into_iter()
        .take(PUBSUB_PAGE_LIMIT.get() as usize)
        .collect::<Vec<_>>();
    let next_token = more
        .then(|| {
            selected.last().map(|row| {
                queue_provider::encode_page_token(row.subscription.subscription_arn.as_str())
            })
        })
        .flatten();
    let subscriptions = if topic_incarnation.is_some() {
        selected.into_iter().map(|row| row.subscription).collect()
    } else {
        let arns = selected
            .iter()
            .map(|row| row.subscription.topic_arn.clone())
            .collect();
        let topics = attempt
            .read_topics(arns, attempt.default_protection())
            .await?;
        topics
            .zip(selected)
            .filter_map(|(row, topic)| {
                topic
                    .filter(|topic| topic.incarnation == row.topic_incarnation)
                    .map(|_| row.subscription)
            })
            .collect()
    };
    Ok(Some(ListSubscriptionsResponse {
        subscriptions,
        next_token,
    }))
}

async fn active_topic<A: PubsubAttempt>(
    attempt: &mut A,
    record: &SubscriptionRecord,
) -> StorageResult<Option<crate::TopicRecord>> {
    Ok(read_topic(attempt, &record.subscription.topic_arn)
        .await?
        .filter(|topic| topic.incarnation == record.topic_incarnation))
}

pub(crate) fn validate_page(
    page: &SubscriptionPage,
    after: Option<&SubscriptionArn>,
) -> StorageResult<()> {
    if page.rows.len() > PUBSUB_PAGE_LIMIT.get() as usize + 1 || page.more && page.rows.is_empty() {
        return Err(StorageError::internal(
            "subscription page has invalid bounds",
        ));
    }
    let mut previous = after.map(SubscriptionArn::as_str);
    for row in &page.rows {
        let arn = row.subscription.subscription_arn.as_str();
        if previous.is_some_and(|previous| arn <= previous) {
            return Err(StorageError::internal("subscription page is unordered"));
        }
        previous = Some(arn);
    }
    Ok(())
}

pub async fn create_subscription_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    input: SubscriptionAcceptanceInput,
) -> StorageResult<PubsubResult<Subscription>> {
    match PreparedSubscription::prepare(attempt, input).await? {
        Ok(prepared) => Ok(Ok(prepared.apply().await?)),
        Err(error) => Ok(Err(error)),
    }
}

pub async fn confirm_subscription_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    request: ConfirmSubscriptionRequest,
    now: TimestampMillis,
) -> StorageResult<PubsubResult<ConfirmSubscriptionResponse>> {
    let subscription_arn = match crate::token_subscription(&request.token) {
        Ok(arn) => arn,
        Err(error) => return Ok(Err(error)),
    };
    confirm_subscription_from_token(
        attempt,
        &ConfirmationInput {
            request,
            subscription_arn,
            now,
        },
    )
    .await
}

async fn confirm_subscription_from_token<A: PubsubAttempt>(
    attempt: &mut A,
    input: &ConfirmationInput,
) -> StorageResult<PubsubResult<ConfirmSubscriptionResponse>> {
    let request = &input.request;
    let arn = &input.subscription_arn;
    let Some(previous) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    else {
        return Ok(Err(PubsubError::subscription_not_found(arn.to_string())));
    };
    let arn = previous.subscription.subscription_arn.clone();
    if previous.subscription.confirmation.confirmation_token() != Some(request.token.as_str()) {
        return Ok(Err(PubsubError::validation(
            PubsubValidationKind::InvalidToken,
        )));
    }
    let Some(topic) = active_topic(attempt, &previous).await? else {
        return Ok(Err(PubsubError::subscription_not_found(arn.to_string())));
    };
    if !previous.subscription.confirmation.pending_confirmation() {
        return Ok(Ok(ConfirmSubscriptionResponse {
            subscription_arn: arn,
        }));
    }
    if crate::stale_subscription_sweep::is_stale(previous.subscription.created_at, input.now) {
        return Ok(Err(PubsubError::validation(
            PubsubValidationKind::InvalidToken,
        )));
    }
    let mut current = previous.clone();
    current.subscription.confirmation = SubscriptionConfirmation::ConfirmedWithToken {
        token: request.token.clone(),
    };
    crate::topic_membership::update_membership(attempt, topic, Some(&previous), Some(&mut current))
        .await?;
    attempt.write_subscription(current, Some(previous)).await?;
    Ok(Ok(ConfirmSubscriptionResponse {
        subscription_arn: arn,
    }))
}

pub async fn delete_subscription_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &SubscriptionArn,
    now: TimestampMillis,
) -> StorageResult<()> {
    if let Some(record) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    {
        crate::topic_membership::delete_subscription_record(attempt, record, now).await?;
    }
    Ok(())
}

/// The customer `Unsubscribe`: a subscription still pending confirmation
/// cannot be unsubscribed (suite script
/// `unsubscribe_pending_subscription_rejected`). The deletion itself is
/// the shared subscription removal; pending expiry removes without adding a
/// Deleted count.
pub async fn unsubscribe_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &SubscriptionArn,
    now: storage_types::TimestampMillis,
) -> StorageResult<PubsubResult<()>> {
    if let Some(record) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    {
        if record.subscription.confirmation.pending_confirmation() {
            return Ok(Err(PubsubError::validation_with_detail(
                PubsubValidationKind::InvalidAttributeValue,
                "SubscriptionArn Reason: Cannot unsubscribe a subscription that is pending \
                 confirmation",
            )));
        }
        crate::topic_membership::delete_subscription_record(attempt, record, now).await?;
    }
    Ok(Ok(()))
}

pub async fn set_subscription_attributes_in_attempt<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &SubscriptionArn,
    attributes: SubscriptionAttributes,
) -> StorageResult<PubsubResult<Subscription>> {
    let Some(previous) = attempt
        .read_subscription(arn, attempt.default_protection())
        .await?
    else {
        return Ok(Err(PubsubError::subscription_not_found(arn.to_string())));
    };
    let Some(mut topic) = active_topic(attempt, &previous).await? else {
        return Ok(Err(PubsubError::subscription_not_found(arn.to_string())));
    };
    let mut current = previous.clone();
    if let Err(error) = attributes.apply(&mut current.subscription) {
        return Ok(Err(error));
    }
    if current.subscription.protocol != crate::SubscriptionProtocol::Queue {
        let topic_policy = topic.topic.http_delivery_policy.as_ref();
        if let Err(error) = crate::HttpDeliveryPolicy::effective(
            topic_policy,
            current.subscription.delivery_policy.as_deref(),
        )
        .and_then(|policy| policy.validate_raw_delivery(current.subscription.raw_message_delivery))
        {
            return Ok(Err(error));
        }
    }
    if current == previous {
        return Ok(Ok(current.subscription));
    }
    if let Err(error) =
        crate::topic_membership::change_filter_policy(&mut topic, &previous, &current)?
    {
        return Ok(Err(error));
    }
    crate::topic_membership::update_membership(attempt, topic, Some(&previous), Some(&mut current))
        .await?;
    let subscription = current.subscription.clone();
    attempt.write_subscription(current, Some(previous)).await?;
    Ok(Ok(subscription))
}
