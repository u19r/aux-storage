use crate::{
    DeliveryPayload, DeliveryRecordId, DeliveryRecordKind, DeliveryRetryPolicy, DeliveryTarget,
    DestinationKey, NewDelivery, PublishIntent, Subscription, SubscriptionProtocol,
};

impl PublishIntent {
    pub(crate) fn deliveries(
        &self,
        subscriptions: Vec<Subscription>,
    ) -> storage_types::StorageResult<Vec<NewDelivery>> {
        let bodies = self
            .acceptance
            .message_structure
            .decode(&self.acceptance.request.message)
            .map_err(|_| {
                storage_types::StorageError::internal("invalid persisted structured publication")
            })?;
        Ok(subscriptions
            .into_iter()
            .map(|subscription| self.delivery_for(subscription, bodies.as_ref()))
            .collect())
    }

    fn delivery_for(
        &self,
        subscription: Subscription,
        bodies: Option<&crate::message_structure::ProtocolBodies>,
    ) -> NewDelivery {
        let accepted_at = self.acceptance.accepted_at;
        let is_http = matches!(
            subscription.protocol,
            SubscriptionProtocol::Http | SubscriptionProtocol::Https
        );
        let target = if self.acceptance.custom_sender_enabled && is_http {
            DeliveryTarget::CustomSender
        } else {
            DeliveryTarget::BuiltIn
        };
        let request = &self.acceptance.request;
        let message_id = &self.acceptance.message_id;
        let arn = subscription.subscription_arn.clone();
        let deadline =
            DeliveryRetryPolicy::for_protocol(subscription.protocol).deadline(accepted_at);
        let payload = DeliveryPayload {
            message_group_id: request.message_group_id.clone(),
            publication_bytes: self.acceptance.payload_bytes,
            id: DeliveryRecordId(format!("{}:{message_id}", subscription.subscription_arn)),
            kind: DeliveryRecordKind::Notification,
            message_id: message_id.clone(),
            destination: DestinationKey::of_endpoint(subscription.protocol, &subscription.endpoint),
            message_body: Some(
                bodies
                    .map_or(request.message.as_str(), |b| {
                        b.select(subscription.protocol)
                    })
                    .to_owned(),
            ),
            subject: request.subject.clone(),
            message_attributes: if bodies.is_none()
                || (subscription.protocol == SubscriptionProtocol::Queue
                    && subscription.raw_message_delivery)
            {
                request.message_attributes.clone()
            } else {
                Default::default()
            },
            target,
            created_at: accepted_at,
            subscription: Some(subscription),
        };
        let state = payload.first_state(arn, deadline);
        (payload, state)
    }
}
