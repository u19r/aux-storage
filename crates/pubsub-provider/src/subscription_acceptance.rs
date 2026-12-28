//! Select subscription and confirmation facts before either is persisted.

use serde::{Deserialize, Deserializer, Serialize, de::Error as _};
use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::{
    DeliveryPayload, DeliveryRecordId, DeliveryRecordKind, DeliveryTarget, DestinationKey,
    NewDelivery, PubsubAttempt, PubsubError, PubsubMessageId, PubsubResult, PubsubValidationKind,
    SubscribeResponse, Subscription, SubscriptionIdentity, SubscriptionRecord,
    pubsub_port::read_topic,
};

/// Captured subscription identity, token, time, and optional confirmation
/// nonce.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubscriptionAcceptanceInput {
    subscription: Subscription,
    confirmation_message_id: Option<PubsubMessageId>,
    requested_raw_message_delivery: Option<bool>,
}

impl SubscriptionAcceptanceInput {
    pub fn try_new(
        subscription: Subscription,
        confirmation_message_id: Option<PubsubMessageId>,
    ) -> StorageResult<Self> {
        if subscription.confirmation.pending_confirmation() != confirmation_message_id.is_some()
            || subscription.confirmation.token().is_some_and(str::is_empty)
            || confirmation_message_id
                .as_ref()
                .is_some_and(|id| id.as_str().is_empty())
        {
            return Err(StorageError::internal(
                "subscription confirmation inputs differ",
            ));
        }
        let requested_raw_message_delivery = Some(subscription.raw_message_delivery);
        Ok(Self {
            subscription,
            confirmation_message_id,
            requested_raw_message_delivery,
        })
    }

    pub fn from_request(
        request: crate::SubscribeRequest,
        identity: &storage_types::MessagingIdentity,
    ) -> PubsubResult<Self> {
        let has_raw_message_delivery = request.attributes.contains_key("RawMessageDelivery");
        let subscription = Subscription::try_new(request, identity)?;
        let mut input = Self::capture(subscription)?;
        if !has_raw_message_delivery {
            input.requested_raw_message_delivery = None;
        }
        Ok(input)
    }

    pub(crate) fn set_accepted_at(&mut self, accepted_at: TimestampMillis) {
        self.subscription.created_at = accepted_at;
    }

    pub fn capture(subscription: Subscription) -> StorageResult<Self> {
        let message_id = subscription
            .confirmation
            .pending_confirmation()
            .then(PubsubMessageId::new);
        Self::try_new(subscription, message_id)
    }

    pub fn subscription(&self) -> &Subscription {
        &self.subscription
    }

    pub(crate) fn into_parts(self) -> (Subscription, Option<PubsubMessageId>, Option<bool>) {
        (
            self.subscription,
            self.confirmation_message_id,
            self.requested_raw_message_delivery,
        )
    }
}

impl<'de> Deserialize<'de> for SubscriptionAcceptanceInput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where D: Deserializer<'de> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct WireInput {
            subscription: Subscription,
            confirmation_message_id: Option<PubsubMessageId>,
            requested_raw_message_delivery: Option<bool>,
        }
        let input = WireInput::deserialize(deserializer)?;
        if input
            .requested_raw_message_delivery
            .is_some_and(|raw| raw != input.subscription.raw_message_delivery)
        {
            return Err(D::Error::custom(
                "requested raw delivery differs from subscription",
            ));
        }
        let mut accepted = Self::try_new(input.subscription, input.confirmation_message_id)
            .map_err(D::Error::custom)?;
        accepted.requested_raw_message_delivery = input.requested_raw_message_delivery;
        Ok(accepted)
    }
}

enum SubscriptionSelection {
    Existing(SubscriptionRecord),
    Create(SubscriptionRecord),
}

impl SubscriptionSelection {
    fn record(&self) -> &SubscriptionRecord {
        match self {
            Self::Existing(record) | Self::Create(record) => record,
        }
    }
}

/// Protected selection retains the native attempt that observed it.
#[must_use = "apply or drop the subscription in its original native attempt"]
pub struct PreparedSubscription<'native, A: PubsubAttempt> {
    attempt: &'native mut A,
    selection: SubscriptionSelection,
    confirmation: Option<NewDelivery>,
    topic: crate::TopicRecord,
}

impl<'native, A: PubsubAttempt> PreparedSubscription<'native, A> {
    /// A missing topic is `NotFound`; a subscription with the same identity
    /// and other attributes is `InvalidParameter` (AWS probe A10).
    pub async fn prepare(
        attempt: &'native mut A,
        input: SubscriptionAcceptanceInput,
    ) -> StorageResult<PubsubResult<Self>> {
        let (subscription, message_id, requested_raw_message_delivery) = input.into_parts();
        let Some(mut topic) = read_topic(attempt, &subscription.topic_arn).await? else {
            return Ok(Err(PubsubError::topic_not_found(
                subscription.topic_arn.to_string(),
            )));
        };
        if subscription.protocol != crate::SubscriptionProtocol::Queue
            && let Err(error) = crate::HttpDeliveryPolicy::effective(
                topic.topic.http_delivery_policy.as_ref(),
                subscription.delivery_policy.as_deref(),
            )
            .and_then(|policy| policy.validate_raw_delivery(subscription.raw_message_delivery))
        {
            return Ok(Err(error));
        }
        let accepted_at = subscription.created_at;
        let identity = SubscriptionIdentity {
            topic_incarnation: topic.incarnation,
            protocol: subscription.protocol,
            endpoint: &subscription.endpoint,
        };
        let selection = match attempt.find_subscription_by_identity(identity).await? {
            Some(record)
                if !record
                    .subscription
                    .has_same_attributes(&subscription, requested_raw_message_delivery) =>
            {
                return Ok(Err(PubsubError::validation(
                    PubsubValidationKind::SubscriptionExists,
                )));
            }
            Some(record) => SubscriptionSelection::Existing(record),
            None => SubscriptionSelection::Create(SubscriptionRecord {
                subscription,
                topic_incarnation: topic.incarnation,
                active_from: 0,
            }),
        };
        if matches!(selection, SubscriptionSelection::Create(_))
            && topic.topic.maximum_message_size()
                > crate::constants::SNS_DEFAULT_MAX_MESSAGE_SIZE_BYTES
        {
            if selection.record().subscription.protocol != crate::SubscriptionProtocol::Queue {
                return Ok(Err(PubsubError::validation_with_detail(
                    PubsubValidationKind::InvalidAttributeValue,
                    "Large-message topics support only SQS subscriptions",
                )));
            }
            if let Err(error) =
                crate::topic_operations::check_large_message_membership(attempt, &topic, true)
                    .await?
            {
                return Ok(Err(error));
            }
        }
        if matches!(selection, SubscriptionSelection::Create(_))
            && crate::topic_membership::has_filter_policy(&selection.record().subscription)
            && let Err(error) = crate::topic_membership::add_filter_policy(&mut topic)
        {
            return Ok(Err(error));
        }
        let confirmation = pending_confirmation_at(
            &selection.record().subscription,
            message_id.as_ref(),
            accepted_at,
        )?;
        let confirmation = if let Some(delivery) = confirmation {
            let existing = attempt
                .load_delivery(&delivery.0.id, Some(delivery.0.destination.id()))
                .await?;
            existing.is_none().then_some(delivery)
        } else {
            None
        };
        Ok(Ok(Self {
            attempt,
            selection,
            confirmation,
            topic,
        }))
    }

    pub fn record(&self) -> &SubscriptionRecord {
        self.selection.record()
    }

    pub fn confirmation(&self) -> Option<&NewDelivery> {
        self.confirmation.as_ref()
    }

    pub async fn apply(self) -> StorageResult<Subscription> {
        let subscription = match self.selection {
            SubscriptionSelection::Existing(record) => record.subscription,
            SubscriptionSelection::Create(mut record) => {
                let subscription = record.subscription.clone();
                crate::topic_membership::update_membership(
                    self.attempt,
                    self.topic,
                    None,
                    Some(&mut record),
                )
                .await?;
                self.attempt.write_subscription(record, None).await?;
                subscription
            }
        };
        if let Some(delivery) = self.confirmation {
            self.attempt
                .store_new_deliveries(vec![delivery.try_into()?])
                .await?;
        }
        Ok(subscription)
    }
}

impl From<&Subscription> for SubscribeResponse {
    fn from(subscription: &Subscription) -> Self {
        Self {
            subscription_arn: if subscription.confirmation.pending_confirmation() {
                "pending confirmation".to_string()
            } else {
                subscription.subscription_arn.to_string()
            },
        }
    }
}

/// The confirmation delivery of a pending subscription: an HTTP request
/// with the token, under the HTTP retry policy, in its own partition.
fn pending_confirmation_at(
    subscription: &Subscription,
    message_id: Option<&PubsubMessageId>,
    accepted_at: TimestampMillis,
) -> StorageResult<Option<NewDelivery>> {
    let Some(token) = subscription.confirmation.token() else {
        return Ok(None);
    };
    let message_id = message_id
        .filter(|id| !id.as_str().is_empty())
        .filter(|_| !token.is_empty())
        .ok_or_else(|| StorageError::internal("subscription confirmation inputs differ"))?;
    let payload = DeliveryPayload {
        message_group_id: None,
        publication_bytes: 0,
        id: DeliveryRecordId(format!(
            "{}:{}:confirmation",
            subscription.subscription_arn, message_id
        )),
        kind: DeliveryRecordKind::SubscriptionConfirmation {
            token: token.to_string(),
        },
        message_id: message_id.clone(),
        destination: DestinationKey::of_confirmation(&subscription.subscription_arn),
        subscription: None,
        message_body: None,
        subject: None,
        message_attributes: std::collections::HashMap::new(),
        target: DeliveryTarget::BuiltIn,
        created_at: accepted_at,
    };
    let deadline = crate::DeliveryRetryPolicy::HTTP.deadline(accepted_at);
    let state = payload.first_state(subscription.subscription_arn.clone(), deadline);
    Ok(Some((payload, state)))
}
