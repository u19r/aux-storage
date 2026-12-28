use std::{collections::HashMap, sync::Arc};

use http_request::HttpClient;
use pubsub_provider::{
    AskMode, ClaimTerms, ConfirmSubscriptionRequest, ConfirmSubscriptionResponse,
    CreateTopicRequest, CreateTopicResponse, DeliveryClaimRequest, DestinationAsk,
    DestinationClaim, GetSubscriptionAttributesRequest, GetSubscriptionAttributesResponse,
    GetTopicAttributesRequest, GetTopicAttributesResponse, ListSubscriptionsRequest,
    ListSubscriptionsResponse, ListTopicsRequest, ListTopicsResponse, ProtocolRejection,
    PublishBatchEntry, PublishBatchResult, PublishRequest, PublishResponse, PubsubError,
    PubsubMessageId, PubsubProvider, PubsubResult, PubsubValidationKind,
    SetSubscriptionAttributesRequest, SetTopicAttributesRequest, SubscribeRequest,
    SubscribeResponse, Subscription, SubscriptionAttributes, SubscriptionProtocol, SweepCursor,
    Topic, TopicArn, TopicName,
};
use queue::ReceiveWakeHandle;
use storage_types::MessagingIdentity;
use stream_provider::SubscriptionMessageSender;

use crate::{
    delivery_config::PubsubDeliveryConfig, delivery_runner::DeliveryWake,
    notification::PubsubNotificationSigner,
};

#[derive(Default)]
pub struct PubsubManagerBuilder {
    provider: Option<Arc<dyn PubsubProvider>>,
    queue_wake: Option<ReceiveWakeHandle>,
    subscription_message_sender: Option<Arc<dyn SubscriptionMessageSender>>,
    notification_signer: Option<Arc<dyn PubsubNotificationSigner>>,
    http_client: Option<HttpClient>,
    delivery_config: PubsubDeliveryConfig,
    delivery_wake: Option<DeliveryWake>,
    identity: MessagingIdentity,
}

impl PubsubManagerBuilder {
    /// The partition, region, and account of topic ARNs and SQS endpoints.
    #[must_use]
    pub fn messaging_identity(mut self, identity: MessagingIdentity) -> Self {
        self.identity = identity;
        self
    }

    #[must_use]
    pub fn provider(mut self, provider: Arc<dyn PubsubProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    /// The waiting receives of this process's queue service. `sqs`
    /// subscriptions need it (design 8.6); a delivery that commits into a
    /// queue wakes them.
    #[must_use]
    pub fn queue_wake(mut self, queue_wake: ReceiveWakeHandle) -> Self {
        self.queue_wake = Some(queue_wake);
        self
    }

    #[must_use]
    pub fn subscription_message_sender(
        mut self,
        sender: Arc<dyn SubscriptionMessageSender>,
    ) -> Self {
        self.subscription_message_sender = Some(sender);
        self
    }

    #[must_use]
    pub fn notification_signer(mut self, signer: Arc<dyn PubsubNotificationSigner>) -> Self {
        self.notification_signer = Some(signer);
        self
    }

    #[must_use]
    pub fn http_client(mut self, http_client: HttpClient) -> Self {
        self.http_client = Some(http_client);
        self
    }

    #[must_use]
    pub fn delivery_config(mut self, delivery_config: PubsubDeliveryConfig) -> Self {
        self.delivery_config = delivery_config;
        self
    }

    /// The wake that a publish on this manager sends to the runner of this
    /// process (design 4.4). The route manager and the delivery manager of
    /// one process share it.
    #[must_use]
    pub fn delivery_wake(mut self, wake: DeliveryWake) -> Self {
        self.delivery_wake = Some(wake);
        self
    }

    pub fn build(self) -> PubsubResult<PubsubManager> {
        let Some(provider) = self.provider else {
            return Err(PubsubError::validation_with_detail(
                PubsubValidationKind::UnsupportedAttribute,
                "pubsub provider is required",
            ));
        };
        Ok(PubsubManager {
            provider,
            queue_wake: self.queue_wake,
            subscription_message_sender: self.subscription_message_sender,
            notification_signer: self.notification_signer,
            http_client: match self.http_client {
                Some(http_client) => Some(http_client),
                None => Some(HttpClient::new().map_err(PubsubError::storage)?),
            },
            delivery_config: self.delivery_config,
            delivery_wake: self.delivery_wake.unwrap_or_default(),
            identity: self.identity,
        })
    }
}

#[derive(Clone)]
pub struct PubsubManager {
    pub(super) provider: Arc<dyn PubsubProvider>,
    pub(super) queue_wake: Option<ReceiveWakeHandle>,
    pub(super) subscription_message_sender: Option<Arc<dyn SubscriptionMessageSender>>,
    pub(super) notification_signer: Option<Arc<dyn PubsubNotificationSigner>>,
    pub(super) http_client: Option<HttpClient>,
    pub(super) delivery_config: PubsubDeliveryConfig,
    delivery_wake: DeliveryWake,
    pub(super) identity: MessagingIdentity,
}

impl PubsubManager {
    #[must_use]
    pub fn builder() -> PubsubManagerBuilder {
        PubsubManagerBuilder::default()
    }

    #[must_use]
    pub fn new(provider: Arc<dyn PubsubProvider>) -> Self {
        Self {
            provider,
            queue_wake: None,
            subscription_message_sender: None,
            notification_signer: None,
            http_client: None,
            delivery_config: PubsubDeliveryConfig::default(),
            delivery_wake: DeliveryWake::default(),
            identity: MessagingIdentity::default(),
        }
    }

    pub async fn create_topic(&self, name: impl Into<String>) -> PubsubResult<CreateTopicResponse> {
        let topic = self
            .create_topic_with(CreateTopicRequest {
                name: TopicName::new(name.into())?,
                attributes: HashMap::new(),
                tags: std::collections::BTreeMap::new(),
            })
            .await?;
        Ok(CreateTopicResponse {
            topic_arn: topic.topic_arn,
        })
    }

    /// One attribute rule for create and set (design 8.3); tags are stored.
    pub async fn create_topic_with(&self, request: CreateTopicRequest) -> PubsubResult<Topic> {
        self.provider
            .create_topic(Topic::try_new(request, &self.identity)?)
            .await
    }

    pub async fn delete_topic(&self, topic_arn: TopicArn) -> PubsubResult<()> {
        self.provider.delete_topic(&topic_arn).await
    }

    pub async fn list_topics(
        &self,
        request: ListTopicsRequest,
    ) -> PubsubResult<ListTopicsResponse> {
        self.provider.list_topics(request).await
    }

    pub async fn get_topic_attributes(
        &self,
        request: GetTopicAttributesRequest,
    ) -> PubsubResult<GetTopicAttributesResponse> {
        self.validate_topic_region(&request.topic_arn)?;
        self.provider.get_topic_attributes(request).await
    }

    pub async fn set_topic_attributes(
        &self,
        request: SetTopicAttributesRequest,
    ) -> PubsubResult<()> {
        Topic::validate_attribute_update(&request.attributes)?;
        self.provider.set_topic_attributes(request).await?;
        Ok(())
    }

    /// `sqs` needs the queue service in this process (design 8.6). The
    /// endpoint and every attribute are validated before the store is read.
    pub async fn subscribe(&self, request: SubscribeRequest) -> PubsubResult<SubscribeResponse> {
        let subscription = self.subscribe_subscription(request).await?;
        Ok(SubscribeResponse::from(&subscription))
    }

    pub(super) async fn subscribe_subscription(
        &self,
        request: SubscribeRequest,
    ) -> PubsubResult<Subscription> {
        self.validate_topic_region(&request.topic_arn)?;
        if matches!(request.protocol, SubscriptionProtocol::Queue) && self.queue_wake.is_none() {
            return Err(ProtocolRejection::NotImplemented.error("sqs"));
        }
        let input =
            pubsub_provider::SubscriptionAcceptanceInput::from_request(request, &self.identity)?;
        self.provider.create_subscription(input).await
    }

    pub async fn confirm_subscription(
        &self,
        request: ConfirmSubscriptionRequest,
    ) -> PubsubResult<ConfirmSubscriptionResponse> {
        pubsub_provider::validate_token_identity(&request.token, &self.identity)?;
        self.provider.confirm_subscription(request).await
    }

    pub async fn unsubscribe(
        &self,
        subscription_arn: pubsub_provider::SubscriptionArn,
    ) -> PubsubResult<()> {
        self.provider.unsubscribe(&subscription_arn).await
    }

    pub async fn list_subscriptions(
        &self,
        request: ListSubscriptionsRequest,
    ) -> PubsubResult<ListSubscriptionsResponse> {
        if let Some(topic) = &request.topic_arn {
            self.validate_topic_region(topic)?;
        }
        self.provider.list_subscriptions(request).await
    }

    pub async fn get_subscription_attributes(
        &self,
        request: GetSubscriptionAttributesRequest,
    ) -> PubsubResult<GetSubscriptionAttributesResponse> {
        self.provider.get_subscription_attributes(request).await
    }

    pub async fn set_subscription_attributes(
        &self,
        request: SetSubscriptionAttributesRequest,
    ) -> PubsubResult<()> {
        let attributes = SubscriptionAttributes::parse(&request.attributes, &self.identity)?;
        self.provider
            .set_subscription_attributes(&request.subscription_arn, attributes)
            .await?;
        Ok(())
    }

    pub async fn publish(&self, request: PublishRequest) -> PubsubResult<PublishResponse> {
        self.publish_with_structure(request, pubsub_provider::MessageStructure::String)
            .await
    }

    pub async fn publish_with_structure(
        &self,
        request: PublishRequest,
        structure: pubsub_provider::MessageStructure,
    ) -> PubsubResult<PublishResponse> {
        self.validate_topic_region(&request.topic_arn)?;
        let message_id = PubsubMessageId::new();
        let has_intents = self
            .provider
            .accept_publish_with_structure(
                request,
                message_id.clone(),
                self.subscription_message_sender.is_some(),
                structure,
            )
            .await?;
        if has_intents {
            self.delivery_wake.notify();
        }
        Ok(PublishResponse { message_id })
    }

    /// Accept every valid entry in one Durable attempt (W3 design 8); an
    /// invalid entry is a failed member.
    pub async fn publish_batch(
        &self,
        topic_arn: TopicArn,
        entries: Vec<PublishBatchEntry>,
    ) -> PubsubResult<Vec<PublishBatchResult>> {
        self.validate_topic_region(&topic_arn)?;
        let accepted = self
            .provider
            .accept_publish_batch_with_outcome(
                topic_arn,
                entries,
                self.subscription_message_sender.is_some(),
            )
            .await?;
        if accepted.has_intents {
            self.delivery_wake.notify();
        }
        Ok(accepted.results)
    }

    fn validate_topic_region(&self, topic: &TopicArn) -> PubsubResult<()> {
        if topic.is_in_region(&self.identity) {
            return Ok(());
        }
        Err(PubsubError::validation_with_detail(
            PubsubValidationKind::InvalidAttributeValue,
            "TopicArn",
        ))
    }

    /// The wake that publishes on this manager send.
    #[must_use]
    pub fn delivery_wake(&self) -> DeliveryWake {
        self.delivery_wake.clone()
    }

    #[must_use]
    pub fn delivery_config(&self) -> &PubsubDeliveryConfig {
        &self.delivery_config
    }

    /// One deterministic pass for tests and scenario steps: materialize,
    /// find the due destinations with a full sweep, claim up to `limit`
    /// records, then attempt and settle each one with the runner's
    /// functions. A record that fails to settle does not stop the others;
    /// the first error is returned.
    pub async fn process_due_deliveries(&self, limit: usize) -> PubsubResult<usize> {
        if limit == 0 {
            return Err(PubsubError::storage("delivery pass limit must be positive"));
        }
        let batch = pubsub_provider::CLAIM_BATCH_LIMIT as usize;
        loop {
            let report = self.provider.materialize_publish_intents(batch).await?;
            if report.chunks == 0 || !report.more {
                break;
            }
        }
        let mut count = 0;
        let mut first_error = None;
        while count < limit {
            let asks = self.due_asks((limit - count).min(batch)).await?;
            if asks.is_empty() {
                break;
            }
            let claims = self.claim_asks(asks).await?;
            let claimed: Vec<_> = claims.into_iter().flat_map(|claim| claim.claimed).collect();
            if claimed.is_empty() {
                break;
            }
            count += claimed.len();
            // Records for one queue of this store go in one attempt (E1).
            let (batches, others) = self.split_local(claimed);
            let local = futures_util::future::join_all(
                batches
                    .into_iter()
                    .map(|batch| self.deliver_local_batch(batch.queue, batch.items)),
            );
            let remote = futures_util::future::join_all(
                others
                    .into_iter()
                    .map(|claimed| self.deliver_and_settle(claimed)),
            );
            let (local, remote) = futures_util::future::join(local, remote).await;
            if let Some(error) = local
                .into_iter()
                .find_map(|pass| pass.error)
                .or_else(|| remote.into_iter().find_map(Result::err))
            {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(count), Err)
    }

    /// Asks for the due destinations of a full sweep, at most `want`
    /// records in all.
    async fn due_asks(&self, want: usize) -> PubsubResult<Vec<DestinationAsk>> {
        let now = self.provider.now();
        let mut cursor = SweepCursor::from_start(None);
        let mut asks = Vec::new();
        let mut left = want;
        loop {
            let page = self
                .provider
                .sweep_destination_heads(cursor, std::num::NonZeroU32::MIN.saturating_add(255))
                .await?;
            for head in page.heads.into_iter().filter(|head| head.head_due <= now) {
                let Some(take) = std::num::NonZeroU32::new(u32::try_from(left).unwrap_or(0)) else {
                    return Ok(asks);
                };
                left = left.saturating_sub(take.get() as usize);
                asks.push(DestinationAsk {
                    destination: head.destination,
                    take,
                    mode: AskMode::Due,
                });
            }
            let Some(next) = page.next else {
                return Ok(asks);
            };
            cursor = next;
        }
    }

    /// Claim the asked records for this node's worker.
    pub(crate) async fn claim_asks(
        &self,
        asks: Vec<DestinationAsk>,
    ) -> PubsubResult<Vec<DestinationClaim>> {
        let now = self.provider.now();
        self.provider
            .claim_deliveries(DeliveryClaimRequest {
                terms: ClaimTerms {
                    owner: self.delivery_config.worker_id.clone(),
                    now,
                    lease_until: self.delivery_config.timing.lease_deadline(now),
                },
                asks,
            })
            .await
    }
}
