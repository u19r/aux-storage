use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use http_request::{
    HttpClient, HttpResponse, StatusCode, Transport, TransportFuture,
    reqwest::{Request, header::HeaderMap},
};
use pubsub_provider::{
    DeliveryRecordId, ListSubscriptionsRequest, PublishRequest, PubsubProvider, SubscribeRequest,
    Subscription, SubscriptionProtocol, TopicArn, TopicName,
};
use queue::{CreateQueueRequest, QueueManager as TestQueueManager, ReceiveMessageRequest};
use serde_json::Value;
use sql_backend::{SqlStore, sqlite::SqliteBackend};
use stream_provider::{
    SubscriptionMessage, SubscriptionMessageSender, SubscriptionSendFuture, SubscriptionSendOutcome,
};

use crate::{
    delivery_config::{DeliveryTiming, PubsubDeliveryConfig},
    manager::PubsubManager,
    notification::{
        NotificationRenderContext, PubsubNotificationSignRequest, PubsubNotificationSigner,
        notification_body,
    },
    protocol::PubsubAction,
};

#[derive(Default)]
struct RecordingSender {
    messages: Mutex<Vec<SubscriptionMessage>>,
}

struct FixedSigner;

#[derive(Debug, Clone)]
struct RecordingHttpTransport {
    inner: Arc<RecordingHttpTransportInner>,
}

#[derive(Debug)]
struct RecordingHttpTransportInner {
    statuses: Mutex<Vec<StatusCode>>,
    payloads: Mutex<Vec<Vec<u8>>>,
    headers: Mutex<Vec<HeaderMap>>,
}

impl RecordingSender {
    fn messages(&self) -> Vec<SubscriptionMessage> {
        self.messages.lock().unwrap().clone()
    }
}

impl SubscriptionMessageSender for RecordingSender {
    fn send_subscription_message<'a>(
        &'a self,
        message: SubscriptionMessage,
    ) -> SubscriptionSendFuture<'a> {
        Box::pin(async move {
            self.messages.lock().unwrap().push(message);
            Ok(SubscriptionSendOutcome::AcceptedForDelivery)
        })
    }
}

impl PubsubNotificationSigner for FixedSigner {
    fn sign(
        &self,
        request: PubsubNotificationSignRequest<'_>,
    ) -> pubsub_provider::PubsubResult<String> {
        assert_eq!(request.signature_version, "1");
        assert!(
            request
                .string_to_sign
                .starts_with("Message\ncreated\nMessageId\nmessage-id\n")
        );
        assert!(
            request.string_to_sign.ends_with(
                "TopicArn\narn:aws:sns:us-east-1:000000000000:orders\nType\nNotification"
            )
        );
        Ok("signed".to_string())
    }
}

impl RecordingHttpTransport {
    fn new(statuses: Vec<StatusCode>) -> Self {
        Self {
            inner: Arc::new(RecordingHttpTransportInner {
                statuses: Mutex::new(statuses),
                payloads: Mutex::new(Vec::new()),
                headers: Mutex::new(Vec::new()),
            }),
        }
    }

    fn create_client(&self) -> HttpClient {
        HttpClient::builder()
            .with_transport(self.clone())
            .build()
            .unwrap()
    }

    fn payloads(&self) -> Vec<Vec<u8>> {
        self.inner.payloads.lock().unwrap().clone()
    }

    fn headers(&self) -> Vec<HeaderMap> {
        self.inner.headers.lock().unwrap().clone()
    }
}

impl Transport for RecordingHttpTransport {
    fn send(&self, request: Request) -> TransportFuture {
        let status = self.inner.statuses.lock().unwrap().remove(0);
        let payload = request
            .body()
            .and_then(|body| body.as_bytes())
            .unwrap_or_default()
            .to_vec();
        self.inner
            .headers
            .lock()
            .unwrap()
            .push(request.headers().clone());
        self.inner.payloads.lock().unwrap().push(payload);
        let url = request.url().clone();
        Box::pin(async move {
            Ok(HttpResponse::from_mock(
                status,
                HeaderMap::new(),
                Vec::new(),
                url,
            ))
        })
    }
}

/// One SQLite store holds the topics, the deliveries, and the queues, as in
/// a deployment: an SNS delivery to SQS is one transaction on it.
type TestProvider = SqlStore<SqliteBackend>;

async fn sqlite_provider() -> Arc<TestProvider> {
    sqlite_provider_at(":memory:").await
}

async fn sqlite_provider_at(path: &str) -> Arc<TestProvider> {
    let driver = SqliteBackend::initialize(path, storage_types::AttemptDeadlines::default())
        .await
        .expect("sqlite");
    Arc::new(
        SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::ONE, true)
            .await
            .expect("sqlite schema"),
    )
}

/// Both managers share a store and wake parked receives after a committed
/// delivery.
fn queue_managers(provider: Arc<TestProvider>) -> (Arc<TestQueueManager>, PubsubManager) {
    let queues = Arc::new(TestQueueManager::new(provider.clone()));
    let manager = PubsubManager::builder()
        .provider(provider)
        .queue_wake(queues.wake_handle())
        .build()
        .unwrap();
    (queues, manager)
}

/// Read the delivered body and all metadata without parking the test.
async fn receive_queue_messages(
    queues: &TestQueueManager,
    queue_url: &str,
) -> queue_provider::ReceiveMessageResponse {
    queues
        .receive_message(ReceiveMessageRequest {
            queue_url: queue_url.to_owned(),
            max_number_of_messages: Some(10),
            visibility_timeout: Some(30),
            wait_time_seconds: Some(0),
            attribute_names: Some(vec!["All".to_owned()]),
            message_attribute_names: Some(vec!["All".to_owned()]),
        })
        .await
        .unwrap()
}

fn publication(topic_arn: TopicArn, message: String) -> PublishRequest {
    PublishRequest {
        message_group_id: None,
        topic_arn,
        message,
        subject: None,
        message_attributes: HashMap::new(),
    }
}

fn subscription_request(
    topic_arn: TopicArn,
    protocol: SubscriptionProtocol,
    endpoint: String,
) -> SubscribeRequest {
    SubscribeRequest {
        topic_arn,
        protocol,
        endpoint,
        attributes: HashMap::new(),
        extra_json: Value::Null,
    }
}

async fn create_queue(queues: &TestQueueManager, name: String) -> String {
    queues
        .create_queue(CreateQueueRequest {
            queue_name: name,
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url
}

fn queue_arn(name: &str) -> String {
    format!("arn:aws:sqs:us-east-1:000000000000:{name}")
}

async fn first_subscription(provider: &TestProvider, topic_arn: TopicArn) -> Subscription {
    provider
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic_arn),
            next_token: None,
        })
        .await
        .unwrap()
        .subscriptions
        .into_iter()
        .next()
        .unwrap()
}

async fn confirm_first_subscription(
    manager: &PubsubManager,
    provider: &TestProvider,
    topic_arn: TopicArn,
) -> Subscription {
    let subscription = first_subscription(provider, topic_arn.clone()).await;
    let token = subscription.confirmation.token().unwrap().to_string();
    manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest { topic_arn, token })
        .await
        .unwrap();
    provider
        .get_subscription(&subscription.subscription_arn)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn publish_routes_http_subscription_to_custom_sender_with_extra_json() {
    let provider = sqlite_provider().await;
    let sender = Arc::new(RecordingSender::default());
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .subscription_message_sender(sender.clone())
        .build()
        .unwrap();
    let topic = manager.create_topic("orders").await.unwrap();

    manager
        .subscribe(SubscribeRequest {
            extra_json: serde_json::json!({"token_ref":"secret/oauth/orders"}),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Https,
                "https://example.com/hook".to_string(),
            )
        })
        .await
        .unwrap();
    confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;

    manager
        .publish(PublishRequest {
            subject: Some("order".to_string()),
            message_attributes: HashMap::from([(
                "event".to_string(),
                "created".to_string().into(),
            )]),
            ..publication(topic.topic_arn, "created".to_string())
        })
        .await
        .unwrap();

    assert!(sender.messages().is_empty());
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let messages = sender.messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload, b"created");
    assert_eq!(
        messages[0].destination.extra_json["token_ref"],
        "secret/oauth/orders"
    );
    assert_eq!(
        messages[0].attributes.get("event"),
        Some(&"created".to_string())
    );
}

#[tokio::test]
async fn given_list_actions_when_dispatched_then_response_name_uses_the_topic_filter() {
    let manager = PubsubManager::new(sqlite_provider().await);
    let topic_arn = manager.create_topic("orders").await.unwrap().topic_arn;
    for (action, name) in [
        (
            PubsubAction::ListSubscriptions(pubsub_provider::ListSubscriptionsRequest {
                topic_arn: Some(topic_arn),
                next_token: None,
            }),
            "ListSubscriptionsByTopic",
        ),
        (
            PubsubAction::ListSubscriptionsByTopic(pubsub_provider::ListSubscriptionsRequest {
                topic_arn: None,
                next_token: None,
            }),
            "ListSubscriptions",
        ),
    ] {
        let success = manager.execute_query_action(action).await.unwrap();
        let body = crate::render_query_success(&success, "request");
        assert!(body.starts_with(&format!("<{name}Response ")), "{body}");
    }
}

#[tokio::test]
async fn process_due_deliveries_sends_pending_builtin_http_delivery() {
    let provider = sqlite_provider().await;
    let transport =
        RecordingHttpTransport::new(vec![StatusCode::NO_CONTENT, StatusCode::NO_CONTENT]);
    let http_client = transport.create_client();
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(http_client)
        .build()
        .unwrap();
    let topic = manager.create_topic("orders").await.unwrap();
    let subscribe = manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(subscribe.subscription_arn, "pending confirmation");
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let subscription =
        confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;

    let publish = manager
        .publish(PublishRequest {
            message_group_id: Some(
                queue_provider::MessageGroupId::try_from("http-does-not-forward".to_owned())
                    .unwrap(),
            ),
            subject: Some("order".to_string()),
            message_attributes: HashMap::from([(
                "event".to_string(),
                "created".to_string().into(),
            )]),
            ..publication(topic.topic_arn, "created".to_string())
        })
        .await
        .unwrap();
    assert_eq!(
        provider
            .materialize_publish_intents(10)
            .await
            .unwrap()
            .records,
        1
    );
    let record_id = DeliveryRecordId(format!(
        "{}:{}",
        subscription.subscription_arn, publish.message_id
    ));
    let (pending, payload) = provider.get_delivery(&record_id).await.unwrap().unwrap();
    assert!(pending.lease.is_none());
    assert_eq!(pending.attempts, 0);
    assert_eq!(payload.message_body.as_deref(), Some("created"));

    let processed = manager.process_due_deliveries(10).await.unwrap();

    assert_eq!(processed, 1);
    assert_eq!(
        provider.get_delivery(&record_id).await.unwrap(),
        None,
        "a delivered record is deleted (W3 design 1.5)"
    );
    let payloads = transport.payloads();
    assert_eq!(payloads.len(), 2);
    let body = String::from_utf8(payloads[1].clone()).unwrap();
    let fixture: Value =
        serde_json::from_str(include_str!("../tests/fixtures/aws/notification-http.json")).unwrap();
    assert_eq!(
        normalize_notification_body(&body),
        fixture["body"].as_str().unwrap()
    );

    let headers = transport.headers();
    assert_eq!(headers.len(), 2);
    assert_eq!(
        normalize_notification_headers(&headers[1]),
        fixture["headers"]
    );
}

#[tokio::test]
async fn given_wrapped_and_raw_queue_subscriptions_when_published_then_delivery_matches_aws_fixtures()
 {
    let provider = sqlite_provider().await;
    let (queue_manager, manager) = queue_managers(provider);
    for (queue_name, raw, message, fixture) in [
        (
            "orders-queue",
            false,
            "created",
            include_str!("../tests/fixtures/aws/notification-queue.json"),
        ),
        (
            "orders-raw-queue",
            true,
            "raw-created",
            include_str!("../tests/fixtures/aws/notification-queue-raw.json"),
        ),
    ] {
        let queue_url = create_queue(&queue_manager, queue_name.to_owned()).await;
        let topic = manager.create_topic(queue_name).await.unwrap();
        let mut subscription = subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn(queue_name),
        );
        if raw {
            subscription
                .attributes
                .insert("RawMessageDelivery".to_owned(), "true".to_owned());
        }
        manager.subscribe(subscription).await.unwrap();
        manager
            .publish(PublishRequest {
                subject: Some("order".to_owned()),
                message_attributes: HashMap::from([(
                    "event".to_owned(),
                    "created".to_owned().into(),
                )]),
                ..publication(topic.topic_arn, message.to_owned())
            })
            .await
            .unwrap();
        assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
        let messages = receive_queue_messages(&queue_manager, &queue_url)
            .await
            .messages;
        assert_eq!(messages.len(), 1, "{queue_name}");
        let fixture: Value = serde_json::from_str(fixture).unwrap();
        if raw {
            assert_eq!(messages[0].body, fixture["body"].as_str().unwrap());
            assert_eq!(
                serde_json::to_value(messages[0].message_attributes.as_ref().unwrap()).unwrap(),
                fixture["message_attributes"]
            );
        } else {
            assert_eq!(
                normalize_notification_body(&messages[0].body),
                fixture["body"].as_str().unwrap()
            );
            assert!(messages[0].message_attributes.is_none());
        }
    }
}

#[tokio::test]
async fn subscribe_sends_confirmation_body_and_headers_matching_aws_fixture() {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(vec![StatusCode::NO_CONTENT]);
    let http_client = transport.create_client();
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(http_client)
        .delivery_config(PubsubDeliveryConfig {
            subscribe_url_base: Some("https://sns.us-east-1.amazonaws.com/".to_string()),
            ..PubsubDeliveryConfig::default()
        })
        .build()
        .unwrap();
    let topic = manager.create_topic("orders").await.unwrap();

    let response = manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_string(),
        ))
        .await
        .unwrap();

    assert_eq!(response.subscription_arn, "pending confirmation");
    let attributes = manager
        .get_topic_attributes(pubsub_provider::GetTopicAttributesRequest {
            topic_arn: topic.topic_arn.clone(),
        })
        .await
        .unwrap()
        .attributes;
    assert_eq!(
        attributes.get("SubscriptionsPending"),
        Some(&"1".to_string())
    );
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);

    let fixture: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/aws/subscription-confirmation-http.json"
    ))
    .unwrap();
    let payloads = transport.payloads();
    assert_eq!(payloads.len(), 1);
    let body = String::from_utf8(payloads[0].clone()).unwrap();
    assert_eq!(
        normalize_confirmation_body(&body),
        fixture["body"].as_str().unwrap()
    );
    let headers = transport.headers();
    assert_eq!(headers.len(), 1);
    assert_eq!(
        normalize_confirmation_headers(&headers[0]),
        fixture["headers"]
    );

    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;
    let token = subscription.confirmation.token().unwrap().to_string();
    let confirmed = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.topic_arn.clone(),
            token,
        })
        .await
        .unwrap();
    assert_eq!(confirmed.subscription_arn, subscription.subscription_arn);
    let attributes = manager
        .get_topic_attributes(pubsub_provider::GetTopicAttributesRequest {
            topic_arn: topic.topic_arn,
        })
        .await
        .unwrap()
        .attributes;
    assert_eq!(
        attributes.get("SubscriptionsPending"),
        Some(&"0".to_string())
    );
    assert_eq!(
        attributes.get("SubscriptionsConfirmed"),
        Some(&"1".to_string())
    );
}

/// The stale sweep deletes a pending subscription while its confirmation
/// record is still queued: the record is settled without a request.
#[tokio::test]
async fn given_pending_subscription_deleted_when_its_confirmation_is_due_then_it_is_dropped_without_a_request()
 {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(vec![StatusCode::NO_CONTENT]);
    let http_client = transport.create_client();
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(http_client)
        .delivery_config(PubsubDeliveryConfig {
            subscribe_url_base: Some("https://sns.us-east-1.amazonaws.com/".to_string()),
            ..PubsubDeliveryConfig::default()
        })
        .build()
        .unwrap();
    let topic = manager.create_topic("orders").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_string(),
        ))
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;

    provider
        .delete_subscription(&subscription.subscription_arn)
        .await
        .unwrap();

    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(transport.payloads().len(), 0, "no request was sent");
    assert_eq!(
        manager.process_due_deliveries(10).await.unwrap(),
        0,
        "the record is gone, not retried"
    );
}

/// R5: a transient HTTP failure schedules a retry; no attempt counter ends
/// the delivery before its one-hour deadline.
#[tokio::test]
async fn process_due_deliveries_schedules_retry_for_transient_http_failure() {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(vec![
        StatusCode::NO_CONTENT,
        StatusCode::INTERNAL_SERVER_ERROR,
    ]);
    let http_client = transport.create_client();
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(http_client)
        .delivery_config(PubsubDeliveryConfig {
            worker_id: "test-worker".to_string(),
            timing: DeliveryTiming::from(&config::PubsubRunnerConfig {
                request_timeout_seconds: 1,
                ..config::PubsubRunnerConfig::default()
            }),
            subscribe_url_base: None,
            unsubscribe_url_base: None,
            signing_cert_url: None,
        })
        .build()
        .unwrap();
    let topic = manager.create_topic("orders").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(1).await.unwrap(), 1);
    let subscription =
        confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    let publish = manager
        .publish(publication(topic.topic_arn, "created".to_string()))
        .await
        .unwrap();
    let record_id = DeliveryRecordId(format!(
        "{}:{}",
        subscription.subscription_arn, publish.message_id
    ));

    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let (retry, _) = provider.get_delivery(&record_id).await.unwrap().unwrap();
    assert!(retry.lease.is_none());
    assert_eq!(retry.attempts, 1);
    assert_eq!(
        retry.last_failure,
        Some(pubsub_provider::DeliveryFailureCode::HttpStatus(500))
    );
    assert!(retry.due_at > provider.now());
    assert_eq!(
        manager.process_due_deliveries(10).await.unwrap(),
        0,
        "the retry is not due before its back-off"
    );
}

#[tokio::test]
async fn notification_body_uses_configured_unsubscribe_url_and_signer() {
    let provider = sqlite_provider().await;
    let manager = PubsubManager::new(provider.clone());
    let topic = manager.create_topic("orders").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_string(),
        ))
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;
    let message_id = pubsub_provider::PubsubMessageId::new_from_string("message-id").unwrap();
    let request = PublishRequest {
        subject: Some("order".to_string()),
        ..publication(topic.topic_arn, "created".to_string())
    };
    let config = PubsubDeliveryConfig {
        unsubscribe_url_base: Some("https://pubsub.example.test/".to_string()),
        signing_cert_url: Some("https://pubsub.example.test/signing.pem".to_string()),
        ..PubsubDeliveryConfig::default()
    };

    let body = notification_body(NotificationRenderContext {
        published_at: storage_types::TimestampMillis::from_timestamp(1_700_000_000_123),
        request: &request,
        message_id: &message_id,
        subscription: &subscription,
        delivery_config: &config,
        signer: Some(&FixedSigner),
    })
    .unwrap();
    let value: Value = serde_json::from_str(&body).unwrap();

    assert_eq!(value["Signature"], "signed");
    assert_eq!(
        value["SigningCertURL"],
        "https://pubsub.example.test/signing.pem"
    );
    assert_eq!(
        value["UnsubscribeURL"],
        format!(
            "https://pubsub.example.test/?Action=Unsubscribe&SubscriptionArn={}",
            subscription.subscription_arn
        )
    );
}

fn normalize_notification_body(body: &str) -> String {
    let value: Value = serde_json::from_str(body).unwrap();
    let mut normalized = body.to_string();
    for (field, placeholder) in [
        ("MessageId", "<MESSAGE_ID>"),
        ("TopicArn", "<TOPIC_ARN>"),
        ("Timestamp", "<TIMESTAMP>"),
    ] {
        let actual = value[field].as_str().unwrap();
        normalized = normalized.replace(
            &format!("\"{field}\" : \"{actual}\""),
            &format!("\"{field}\" : \"{placeholder}\""),
        );
    }
    normalized = normalized.replace("\"Signature\" : \"\"", "\"Signature\" : \"<SIGNATURE>\"");
    normalized = normalized.replace(
        "\"SigningCertURL\" : \"\"",
        "\"SigningCertURL\" : \"<SIGNING_CERT_URL>\"",
    );
    normalized = normalized.replace(
        "\"UnsubscribeURL\" : \"\"",
        "\"UnsubscribeURL\" : \"<UNSUBSCRIBE_URL>\"",
    );
    normalized
}

fn normalize_notification_headers(headers: &HeaderMap) -> Value {
    serde_json::json!({
        "content-type": header_value(headers, "content-type"),
        "user-agent": header_value(headers, "user-agent"),
        "x-amz-sns-message-type": header_value(headers, "x-amz-sns-message-type"),
        "x-amz-sns-message-id": "<MESSAGE_ID>",
        "x-amz-sns-topic-arn": "<TOPIC_ARN>",
        "x-amz-sns-subscription-arn": "<SUBSCRIPTION_ARN>",
    })
}

fn normalize_confirmation_body(body: &str) -> String {
    let value: Value = serde_json::from_str(body).unwrap();
    let mut normalized = body.to_string();
    let topic_arn = value["TopicArn"].as_str().unwrap();
    let token = value["Token"].as_str().unwrap();
    let message = value["Message"].as_str().unwrap();
    let subscribe_url = value["SubscribeURL"].as_str().unwrap();
    for (actual, placeholder) in [
        (subscribe_url, "<SUBSCRIBE_URL>"),
        (topic_arn, "<TOPIC_ARN>"),
        (token, "<TOKEN>"),
        (
            message,
            "You have chosen to subscribe to the topic <TOPIC_ARN>.\\nTo confirm the \
             subscription, visit the SubscribeURL included in this message.",
        ),
        (value["MessageId"].as_str().unwrap(), "<MESSAGE_ID>"),
        (value["Timestamp"].as_str().unwrap(), "<TIMESTAMP>"),
    ] {
        normalized = normalized.replace(actual, placeholder);
    }
    normalized = normalized.replace("\"Signature\" : \"\"", "\"Signature\" : \"<SIGNATURE>\"");
    normalized = normalized.replace(
        "\"SigningCertURL\" : \"\"",
        "\"SigningCertURL\" : \"<SIGNING_CERT_URL>\"",
    );
    normalized
}

fn normalize_confirmation_headers(headers: &HeaderMap) -> Value {
    serde_json::json!({
        "content-type": header_value(headers, "content-type"),
        "user-agent": header_value(headers, "user-agent"),
        "x-amz-sns-message-type": header_value(headers, "x-amz-sns-message-type"),
        "x-amz-sns-message-id": "<MESSAGE_ID>",
        "x-amz-sns-topic-arn": "<TOPIC_ARN>",
    })
}

fn header_value(headers: &HeaderMap, name: &str) -> String {
    headers.get(name).unwrap().to_str().unwrap().to_string()
}

#[tokio::test]
async fn given_typed_attributes_when_delivered_then_raw_queue_retains_types_and_large_envelope_succeeds()
 {
    let path = std::env::temp_dir().join(format!("sns-attributes-{}.sqlite", uuid::Uuid::now_v7()));
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let (queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("typed-delivery").await.unwrap();
    let mut urls = Vec::new();
    for raw in [false, true] {
        let url = create_queue(&queues, format!("typed-delivery-{raw}")).await;
        manager
            .subscribe(SubscribeRequest {
                attributes: HashMap::from([("RawMessageDelivery".to_owned(), raw.to_string())]),
                ..subscription_request(
                    topic.topic_arn.clone(),
                    SubscriptionProtocol::Queue,
                    queue_arn(&format!("typed-delivery-{raw}")),
                )
            })
            .await
            .unwrap();
        urls.push(url);
    }
    let attributes = HashMap::from([
        (
            "array".to_owned(),
            pubsub_provider::MessageAttribute::StringArray("[1,true,null]".to_owned()),
        ),
        (
            "count".to_owned(),
            pubsub_provider::MessageAttribute::Number("5.00".to_owned()),
        ),
        (
            "blob".to_owned(),
            pubsub_provider::MessageAttribute::Binary(vec![0, 1, 255]),
        ),
        (
            "code".to_owned(),
            pubsub_provider::MessageAttribute::try_from_wire("String.myLabel", "x".to_owned())
                .unwrap(),
        ),
        (
            "exponent".to_owned(),
            pubsub_provider::MessageAttribute::try_from_wire("Number", "1e1".to_owned()).unwrap(),
        ),
    ]);
    let entry = |id: &str, group: &str, message_attributes| pubsub_provider::PublishBatchEntry {
        message_deduplication_id: None,
        message_group_id: Some(group.to_owned()),
        id: id.to_owned(),
        message_structure: None,
        request: PublishRequest {
            message_attributes,
            ..publication(topic.topic_arn.clone(), "typed".to_owned())
        },
    };
    let results = manager
        .publish_batch(
            topic.topic_arn.clone(),
            vec![
                entry("valid", "sns-standard-group", attributes),
                entry("invalid", "", HashMap::new()),
            ],
        )
        .await
        .unwrap();
    assert!(
        matches!(&results[0], pubsub_provider::PublishBatchResult::Successful { id, .. } if id == "valid")
    );
    assert!(
        matches!(&results[1], pubsub_provider::PublishBatchResult::Failed { id, .. } if id == "invalid")
    );
    drop(manager);
    drop(queues);
    drop(provider);
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let (queues, manager) = queue_managers(provider.clone());
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    for (raw, url) in [false, true].into_iter().zip(&urls) {
        let response = receive_queue_messages(&queues, url).await;
        assert_eq!(response.messages.len(), 1);
        let message = &response.messages[0];
        if raw {
            assert_eq!(message.body, "typed");
        } else {
            let body: Value = serde_json::from_str(&message.body).unwrap();
            assert_eq!(body["Message"], "typed");
            assert!(body.get("MessageGroupId").is_none());
        }
        assert_eq!(
            message.attributes.as_ref().unwrap()["MessageGroupId"],
            "sns-standard-group"
        );
        if raw {
            assert_eq!(
                message.md5_of_message_attributes.as_deref(),
                Some("3c413eeed4b1518251169f31a64f455a")
            );
            let attributes = message.message_attributes.as_ref().unwrap();
            assert_eq!(attributes["array"].data_type, "String.Array");
            assert_eq!(
                attributes["array"].string_value.as_deref(),
                Some("[1,true,null]")
            );
            assert_eq!(attributes["count"].data_type, "Number");
            assert_eq!(attributes["count"].string_value.as_deref(), Some("5"));
            assert_eq!(attributes["code"].data_type, "String.myLabel");
            assert_eq!(attributes["exponent"].string_value.as_deref(), Some("10"));
            assert_eq!(attributes["blob"].data_type, "Binary");
            assert_eq!(attributes["blob"].binary_value.as_deref(), Some("AAH/"));
        } else {
            let body: Value = serde_json::from_str(&message.body).unwrap();
            assert_eq!(body["MessageAttributes"]["count"]["Value"], "5.00");
            assert_eq!(body["MessageAttributes"]["exponent"]["Value"], "1e1");
            assert_eq!(body["MessageAttributes"]["code"]["Type"], "String.myLabel");
            assert_eq!(
                body["MessageAttributes"]["blob"],
                serde_json::json!({"Type": "Binary", "Value": "AAH/"})
            );
        }
    }
    let published = manager
        .publish(PublishRequest {
            message_attributes: (0..11)
                .map(|index| (format!("attribute{index}"), "value".to_owned().into()))
                .collect(),
            ..publication(topic.topic_arn.clone(), "large-attribute-set".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let subscriptions = provider
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.topic_arn),
            next_token: None,
        })
        .await
        .unwrap()
        .subscriptions;
    for subscription in subscriptions {
        let record = provider
            .get_delivery(&DeliveryRecordId(format!(
                "{}:{}",
                subscription.subscription_arn, published.message_id
            )))
            .await
            .unwrap();
        assert_eq!(
            record, None,
            "the envelope is delivered; the raw delivery with 11 attributes is a permanent \
             failure that is dropped (no dead-letter queue)"
        );
    }
    let (envelope_url, raw_url) = (&urls[0], &urls[1]);
    for (url, expected) in [(envelope_url, 1), (raw_url, 0)] {
        let received = receive_queue_messages(&queues, url).await;
        assert_eq!(received.messages.len(), expected, "{url}");
    }
    drop(manager);
    drop(queues);
    drop(provider);
    std::fs::remove_file(path).unwrap();
}

/// With a 60 s probe interval only the wake handle can deliver the message
/// to the waiting receive.
#[tokio::test]
async fn given_long_probe_interval_when_sns_delivers_then_the_wake_handle_wakes_the_receive() {
    for probe_interval in [Duration::from_millis(200), Duration::from_secs(60)] {
        let provider = sqlite_provider().await;
        let queue_manager = Arc::new(
            TestQueueManager::new(provider.clone()).with_receive_probe_interval(probe_interval),
        );
        let queue_url = create_queue(&queue_manager, "woken".to_string()).await;
        let manager = PubsubManager::builder()
            .provider(provider.clone())
            .queue_wake(queue_manager.wake_handle())
            .build()
            .unwrap();
        let topic = manager.create_topic("woken").await.unwrap();
        manager
            .subscribe(subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("woken"),
            ))
            .await
            .unwrap();
        let started = std::time::Instant::now();
        let (received, ()) = tokio::join!(
            queue_manager.receive_message(ReceiveMessageRequest {
                queue_url,
                max_number_of_messages: Some(1),
                visibility_timeout: Some(30),
                wait_time_seconds: Some(10),
                ..Default::default()
            }),
            async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                manager
                    .publish(publication(topic.topic_arn.clone(), "wake".to_string()))
                    .await
                    .unwrap();
                assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
            }
        );
        assert_eq!(received.unwrap().messages.len(), 1);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "delivery must wake the receive with probe interval {probe_interval:?}"
        );
    }
}

fn query(action: &str) -> crate::protocol::PubsubAction {
    crate::protocol::decode_query_request(action.as_bytes()).unwrap()
}

fn next_token(xml: &str) -> Option<String> {
    let (_, rest) = xml.split_once("<NextToken>")?;
    let (token, _) = rest.split_once("</NextToken>")?;
    Some(token.to_owned())
}

/// Topic pagination stays here; subscription page walks and fields are covered
/// through the public routes in `aws_behavioral_route_tests`.
#[tokio::test]
async fn given_250_topics_when_listed_then_next_token_pages_return_each_once() {
    let manager = PubsubManager::new(sqlite_provider().await);
    let mut expected = std::collections::HashSet::new();
    for index in 0..250 {
        let topic = manager
            .create_topic(format!("paged-{index:03}"))
            .await
            .unwrap();
        expected.insert(topic.topic_arn.to_string());
    }
    let mut seen = std::collections::HashSet::new();
    let mut token: Option<String> = None;
    let mut pages = 0;
    loop {
        let request = match &token {
            Some(token) => format!("Action=ListTopics&NextToken={token}"),
            None => "Action=ListTopics".to_owned(),
        };
        let success = manager.execute_query_action(query(&request)).await.unwrap();
        let xml = crate::protocol::render_query_success(&success, "id");
        pages += 1;
        assert!(xml.matches("<TopicArn>").count() <= 100, "oversized page");
        for item in xml.split("<TopicArn>").skip(1) {
            let arn = item.split('<').next().unwrap().to_owned();
            assert!(seen.insert(arn), "a topic appeared twice");
        }
        token = next_token(&xml);
        if token.is_none() {
            break;
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(seen, expected);

    let error = manager
        .execute_query_action(query("Action=ListTopics&NextToken=%25%25"))
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "InvalidParameter");
    assert_eq!(error.aws_query_message(), "Invalid parameter: NextToken");
    let error = manager
        .execute_query_action(query(
            "Action=ListSubscriptionsByTopic&TopicArn=arn%3Aaws%3Asns%3Aus-east-1%3A000000000000%\
             3Amissing",
        ))
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "NotFound");
    assert_eq!(error.aws_query_message(), "Topic does not exist");
}

struct BrokenSigner;

impl PubsubNotificationSigner for BrokenSigner {
    fn sign(
        &self,
        _request: PubsubNotificationSignRequest<'_>,
    ) -> pubsub_provider::PubsubResult<String> {
        Err(pubsub_provider::PubsubError::storage(
            "signing key is unavailable",
        ))
    }
}

/// Review D5: an error before the attempt (here the signer) is settled as a
/// transient internal failure under the fence, so the record reaches its
/// deadline instead of being claimed again every lease.
#[tokio::test]
async fn given_signer_error_when_delivered_then_record_is_settled_as_transient() {
    let provider = sqlite_provider().await;
    let queues = Arc::new(TestQueueManager::new(provider.clone()));
    create_queue(&queues, "signed".to_string()).await;
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .queue_wake(queues.wake_handle())
        .notification_signer(Arc::new(BrokenSigner))
        .build()
        .unwrap();
    let topic = manager.create_topic("signed").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn("signed"),
        ))
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;
    let publish = manager
        .publish(publication(topic.topic_arn, "unsigned".to_string()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let (record, _) = provider
        .get_delivery(&DeliveryRecordId(format!(
            "{}:{}",
            subscription.subscription_arn, publish.message_id
        )))
        .await
        .unwrap()
        .expect("the record waits for its retry");
    assert!(record.lease.is_none());
    assert_eq!(record.attempts, 1);
    assert_eq!(
        record.last_failure,
        Some(pubsub_provider::DeliveryFailureCode::Internal)
    );
}

/// Review D9: an `sqs` endpoint in another region is not this store's queue,
/// also when a local queue has the same name; the delivery is a permanent
/// `DestinationMissing` and the local queue stays empty.
#[tokio::test]
async fn given_queue_arn_in_another_region_when_delivered_then_destination_is_missing() {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider.clone());
    let url = create_queue(&queues, "elsewhere".to_string()).await;

    let topic = manager.create_topic("regions").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            "arn:aws:sqs:eu-west-1:000000000000:elsewhere".to_owned(),
        ))
        .await
        .expect("Subscribe accepts another region, as AWS does");
    manager
        .publish(publication(topic.topic_arn, "far".to_string()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let received = receive_queue_messages(&queues, &url).await;
    assert!(
        received.messages.is_empty(),
        "no delivery to the local queue"
    );
    assert_eq!(
        manager.process_due_deliveries(10).await.unwrap(),
        0,
        "dropped"
    );
}

/// AWS capture A2 rejects a redrive target in a different region before
/// creating the subscription, even if a local queue has the same name.
#[tokio::test]
async fn given_dead_letter_target_in_another_region_when_subscribed_then_policy_is_rejected() {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("far-dlq").await.unwrap();
    let error = manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([(
                "RedrivePolicy".to_owned(),
                r#"{"deadLetterTargetArn":"arn:aws:sqs:eu-west-1:000000000000:far-dlq"}"#
                    .to_owned(),
            )]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("absent"),
            )
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.aws_query_message(),
        "Invalid parameter: Attributes Reason: RedrivePolicy: deadLetterTargetArn must be in the \
         same region as the subscription"
    );
    assert!(
        provider
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.topic_arn),
                next_token: None
            })
            .await
            .unwrap()
            .subscriptions
            .is_empty()
    );
}

#[tokio::test]
async fn given_raw_http_subscription_when_published_then_transport_receives_exact_utf8_body() {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(vec![
        StatusCode::NO_CONTENT,
        StatusCode::NO_CONTENT,
        StatusCode::NO_CONTENT,
    ]);
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    let topic = manager.create_topic("raw-http").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Https,
                "https://example.com/hook".to_owned(),
            )
        })
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    let body = "日本語 \"quoted\"";
    let published = manager
        .publish(PublishRequest {
            subject: Some("omitted".to_owned()),
            message_attributes: HashMap::from([("event".to_owned(), "omitted".to_owned().into())]),
            ..publication(topic.topic_arn.clone(), body.to_owned())
        })
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(transport.payloads()[1], body.as_bytes());
    let headers = transport.headers();
    assert_eq!(headers[1]["x-amz-sns-rawdelivery"], "true");
    assert_eq!(
        headers[1]["x-amz-sns-message-id"],
        published.message_id.as_str()
    );
    assert_eq!(
        headers[0]["x-amz-sns-message-type"],
        "SubscriptionConfirmation"
    );
    let selected = "署名なしの \"body\"\n";
    manager
        .publish_with_structure(
            publication(
                topic.topic_arn,
                serde_json::json!({"default":"default","http":"other","https":selected})
                    .to_string(),
            ),
            pubsub_provider::MessageStructure::Json,
        )
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(transport.payloads()[2], selected.as_bytes());
}

#[tokio::test]
async fn given_subscription_dlq_when_missing_target_policy_is_set_then_previous_policy_survives() {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("redrive-validation").await.unwrap();
    let policy = serde_json::json!({"deadLetterTargetArn": queue_arn("absent-dlq")}).to_string();
    let response = manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([("RedrivePolicy".to_owned(), policy.clone())]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("redrive-source"),
            )
        })
        .await
        .unwrap();
    let subscription_arn =
        pubsub_provider::SubscriptionArn::new(response.subscription_arn).unwrap();
    for invalid in ["{}", ""] {
        assert!(
            manager
                .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
                    subscription_arn: subscription_arn.clone(),
                    attributes: HashMap::from([("RedrivePolicy".to_owned(), invalid.to_owned())]),
                })
                .await
                .is_err()
        );
        let subscription = provider
            .get_subscription(&subscription_arn)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(subscription.redrive_policy.unwrap().to_string(), policy);
        assert!(
            manager
                .subscribe(SubscribeRequest {
                    attributes: HashMap::from([("RedrivePolicy".to_owned(), invalid.to_owned())]),
                    ..subscription_request(
                        topic.topic_arn.clone(),
                        SubscriptionProtocol::Queue,
                        queue_arn("invalid-subscription")
                    )
                })
                .await
                .is_err()
        );
    }
    let subscriptions = provider
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.topic_arn),
            next_token: None,
        })
        .await
        .unwrap();
    assert_eq!(subscriptions.subscriptions.len(), 1);
}

#[tokio::test]
async fn given_typed_publication_when_subscription_fails_then_dlq_preserves_declared_attributes() {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider);
    let dlq = create_queue(&queues, "typed-dlq".to_owned()).await;

    let topic = manager.create_topic("typed-dlq").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([
                (
                    "RedrivePolicy".to_owned(),
                    serde_json::json!({"deadLetterTargetArn": queue_arn("typed-dlq")}).to_string(),
                ),
                (
                    "FilterPolicy".to_owned(),
                    r#"{"price":[{"numeric":["=",5]}]}"#.to_owned(),
                ),
            ]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("absent-source"),
            )
        })
        .await
        .unwrap();
    manager
        .publish(PublishRequest {
            message_attributes: HashMap::from([
                (
                    "price".to_owned(),
                    pubsub_provider::MessageAttribute::try_from_wire("Number", "5.00".to_owned())
                        .unwrap(),
                ),
                (
                    "exponent".to_owned(),
                    pubsub_provider::MessageAttribute::try_from_wire("Number", "1e1".to_owned())
                        .unwrap(),
                ),
                (
                    "code".to_owned(),
                    pubsub_provider::MessageAttribute::try_from_wire(
                        "String.myLabel",
                        "x".to_owned(),
                    )
                    .unwrap(),
                ),
                (
                    "blob".to_owned(),
                    pubsub_provider::MessageAttribute::Binary(vec![0, 1, 255]),
                ),
            ]),
            ..publication(topic.topic_arn, "dead-lettered".to_owned())
        })
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let received = receive_queue_messages(&queues, &dlq).await;
    assert_eq!(received.messages.len(), 1);
    let body: Value = serde_json::from_str(&received.messages[0].body).unwrap();
    assert_eq!(body["MessageAttributes"]["price"]["Value"], "5.00");
    assert_eq!(body["MessageAttributes"]["exponent"]["Value"], "1e1");
    assert_eq!(body["MessageAttributes"]["code"]["Type"], "String.myLabel");
    assert_eq!(body["MessageAttributes"]["blob"]["Value"], "AAH/");
}

#[tokio::test]
async fn given_empty_redrive_policy_when_query_requests_are_executed_then_wrapped_errors_match_aws()
{
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider);
    let topic = manager.create_topic("redrive-query").await.unwrap();
    let endpoint = queue_arn("redrive-query");
    let encoded = |fields: &[(&str, &str)]| {
        url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(fields.iter().copied())
            .finish()
    };
    let error = manager
        .execute_query_action(query(&encoded(&[
            ("Action", "Subscribe"),
            ("TopicArn", topic.topic_arn.as_str()),
            ("Protocol", "sqs"),
            ("Endpoint", &endpoint),
            ("Attributes.entry.1.key", "RedrivePolicy"),
            ("Attributes.entry.1.value", "{}"),
        ])))
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "InvalidParameter");
    assert_eq!(
        error.aws_query_message(),
        "Invalid parameter: Attributes Reason: RedrivePolicy: Missing deadLetterTargetArn \
         attribute"
    );
    let subscription = manager
        .subscribe(SubscribeRequest {
            topic_arn: topic.topic_arn,
            protocol: SubscriptionProtocol::Queue,
            endpoint,
            attributes: HashMap::new(),
            extra_json: Value::Null,
        })
        .await
        .unwrap();
    let error = manager
        .execute_query_action(query(&encoded(&[
            ("Action", "SetSubscriptionAttributes"),
            ("SubscriptionArn", &subscription.subscription_arn),
            ("AttributeName", "RedrivePolicy"),
            ("AttributeValue", "{}"),
        ])))
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "InvalidParameter");
    assert_eq!(
        error.aws_query_message(),
        "Invalid parameter: RedrivePolicy: Missing deadLetterTargetArn attribute"
    );
}

#[tokio::test]
async fn given_distinct_http_policies_when_snapshot_is_delivered_then_retry_limits_and_content_type_apply()
 {
    let path =
        std::env::temp_dir().join(format!("sns-http-policy-{}.sqlite", uuid::Uuid::now_v7()));
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let transport = RecordingHttpTransport::new(vec![
        StatusCode::NO_CONTENT,
        StatusCode::NO_CONTENT,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::SERVICE_UNAVAILABLE,
    ]);
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    let topic = manager.create_topic("http-policies").await.unwrap();
    for retries in [0, 1] {
        manager
            .subscribe(SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: format!("https://example.com/{retries}"),
                attributes: HashMap::from([(
                    "DeliveryPolicy".to_owned(),
                    serde_json::json!({
                        "healthyRetryPolicy": {"numRetries": retries, "numNoDelayRetries": retries},
                        "requestPolicy": {"headerContentType": "application/json"}
                    })
                    .to_string(),
                )]),
                extra_json: Value::Null,
            })
            .await
            .unwrap();
    }
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let subscriptions = provider
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.topic_arn.clone()),
            next_token: None,
        })
        .await
        .unwrap()
        .subscriptions;
    for subscription in &subscriptions {
        manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.topic_arn.clone(),
                token: subscription.confirmation.token().unwrap().to_owned(),
            })
            .await
            .unwrap();
    }
    let published = manager
        .publish(publication(topic.topic_arn, "policy".to_owned()))
        .await
        .unwrap();
    for subscription in &subscriptions {
        manager
            .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
                subscription_arn: subscription.subscription_arn.clone(),
                attributes: HashMap::from([(
                    "DeliveryPolicy".to_owned(),
                    r#"{"healthyRetryPolicy":{"numRetries":0}}"#.to_owned(),
                )]),
            })
            .await
            .unwrap();
    }
    drop(manager);
    drop(provider);
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    assert_eq!(manager.process_due_deliveries(2).await.unwrap(), 2);
    for subscription in &subscriptions {
        let id = DeliveryRecordId(format!(
            "{}:{}",
            subscription.subscription_arn, published.message_id
        ));
        let record = provider.get_delivery(&id).await.unwrap();
        if subscription.endpoint.ends_with("/0") {
            assert!(record.is_none());
        } else {
            assert_eq!(record.unwrap().0.attempts, 1);
        }
    }
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(transport.payloads().len(), 5);
    for headers in &transport.headers()[2..] {
        assert_eq!(headers["content-type"], "application/json");
    }
    drop(manager);
    drop(provider);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn given_http_rate_policy_when_two_deliveries_are_due_then_throttling_preserves_attempt_count()
 {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(vec![
        StatusCode::NO_CONTENT,
        StatusCode::NO_CONTENT,
        StatusCode::NO_CONTENT,
    ]);
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    let topic = manager.create_topic("http-rate").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([(
                "DeliveryPolicy".to_owned(),
                r#"{"throttlePolicy":{"maxReceivesPerSecond":1}}"#.to_owned(),
            )]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Https,
                "https://example.com/rate".to_owned(),
            )
        })
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let subscription =
        confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    let mut ids = Vec::new();
    for message in ["one", "two"] {
        let published = manager
            .publish(publication(topic.topic_arn.clone(), message.to_owned()))
            .await
            .unwrap();
        ids.push(DeliveryRecordId(format!(
            "{}:{}",
            subscription.subscription_arn, published.message_id
        )));
    }
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let mut deferred = 0;
    for id in ids {
        if let Some((state, _)) = provider.get_delivery(&id).await.unwrap() {
            assert_eq!(state.attempts, 0);
            assert!(state.lease.is_none());
            assert!(state.due_at > provider.now());
            deferred += 1;
        }
    }
    assert_eq!(deferred, 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(transport.payloads().len(), 3);
}

#[tokio::test]
async fn given_small_queue_limit_when_sns_delivers_then_subscription_uses_service_ceiling() {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider);
    let url = queues
        .create_queue(CreateQueueRequest {
            queue_name: "sns-size-origin".to_owned(),
            attributes: Some(HashMap::from([(
                "MaximumMessageSize".to_owned(),
                "1024".to_owned(),
            )])),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;

    let topic = manager.create_topic("sns-size-origin").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("sns-size-origin"),
            )
        })
        .await
        .unwrap();
    let envelope_url = queues
        .create_queue(CreateQueueRequest {
            queue_name: "sns-size-envelope".to_owned(),
            attributes: Some(HashMap::from([(
                "MaximumMessageSize".to_owned(),
                "1024".to_owned(),
            )])),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn("sns-size-envelope"),
        ))
        .await
        .unwrap();
    let body = "é".repeat(1024);
    assert!(
        queues
            .send_message(queue::SendMessageRequest {
                queue_url: url.clone(),
                message_body: body.clone(),
                ..Default::default()
            })
            .await
            .is_err()
    );
    manager
        .publish(publication(topic.topic_arn, body.clone()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let received = receive_queue_messages(&queues, &url).await;
    assert_eq!(received.messages.len(), 1);
    assert_eq!(received.messages[0].body, body);
    let received = receive_queue_messages(&queues, &envelope_url).await;
    assert_eq!(received.messages.len(), 1);
    let envelope: Value = serde_json::from_str(&received.messages[0].body).unwrap();
    assert_eq!(envelope["Message"], body);
}

#[tokio::test]
async fn given_large_topic_when_subscriptions_or_size_change_then_membership_limits_remain_valid() {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider);
    let topic = manager
        .create_topic_with(pubsub_provider::CreateTopicRequest {
            name: TopicName::new("large-membership").unwrap(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
            tags: Default::default(),
        })
        .await
        .unwrap();
    let request = |name: &str| {
        subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn(name),
        )
    };
    for index in 0..100 {
        manager
            .subscribe(request(&format!("large-{index}")))
            .await
            .unwrap();
    }
    manager.subscribe(request("large-0")).await.unwrap();
    assert!(manager.subscribe(request("large-101")).await.is_err());
    assert!(
        manager
            .subscribe(SubscribeRequest {
                protocol: SubscriptionProtocol::Http,
                endpoint: "http://example.com/".to_owned(),
                ..request("ignored")
            })
            .await
            .is_err()
    );
    manager
        .set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
            topic_arn: topic.topic_arn.clone(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "262144".to_owned())]),
        })
        .await
        .unwrap();
    manager.subscribe(request("large-101")).await.unwrap();
    assert!(
        manager
            .set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
                topic_arn: topic.topic_arn.clone(),
                attributes: HashMap::from([(
                    "MaximumMessageSize".to_owned(),
                    "1048576".to_owned()
                )])
            })
            .await
            .is_err()
    );
    let attributes = manager
        .get_topic_attributes(pubsub_provider::GetTopicAttributesRequest {
            topic_arn: topic.topic_arn,
        })
        .await
        .unwrap()
        .attributes;
    assert_eq!(attributes["MaximumMessageSize"], "262144");
}

#[tokio::test(flavor = "current_thread")]
async fn given_one_mib_publication_when_fanout_runs_then_raw_arrives_and_oversize_envelope_is_terminal()
 {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider);
    let mut urls = Vec::new();
    for name in ["large-raw", "large-envelope", "large-dlq"] {
        urls.push(
            queues
                .create_queue(CreateQueueRequest {
                    queue_name: name.to_owned(),
                    attributes: Some(HashMap::from([(
                        "MaximumMessageSize".to_owned(),
                        "1024".to_owned(),
                    )])),
                    ..Default::default()
                })
                .await
                .unwrap()
                .queue_url,
        );
    }

    let topic = manager
        .create_topic_with(pubsub_provider::CreateTopicRequest {
            name: TopicName::new("one-mib-fanout").unwrap(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
            tags: Default::default(),
        })
        .await
        .unwrap();
    for (raw, name) in [(true, "large-raw"), (false, "large-envelope")] {
        manager
            .subscribe(SubscribeRequest {
                attributes: HashMap::from([
                    ("RawMessageDelivery".to_owned(), raw.to_string()),
                    (
                        "RedrivePolicy".to_owned(),
                        serde_json::json!({"deadLetterTargetArn": queue_arn("large-dlq")})
                            .to_string(),
                    ),
                ]),
                ..subscription_request(
                    topic.topic_arn.clone(),
                    SubscriptionProtocol::Queue,
                    queue_arn(name),
                )
            })
            .await
            .unwrap();
    }
    let body = "雪".repeat(349_525) + "a";
    assert_eq!(body.len(), 1_048_576);
    manager
        .publish(publication(topic.topic_arn, body.clone()))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let allocations = alloc_counter::AllocationGuard::start(
        module_path!(),
        "one_mib_fanout",
        file!(),
        line!(),
        Some("sqlite_one_mib_raw_and_envelope"),
    );
    let mut processed = 0;
    for _ in 0..4 {
        processed += manager.process_due_deliveries(10).await.unwrap();
    }
    let report = allocations.finish();
    let _ = alloc_counter::emit_report(&report);
    eprintln!(
        "one_mib_fanout processed={processed} elapsed_ns={} allocations={} allocated_bytes={}",
        started.elapsed().as_nanos(),
        report.allocation_count,
        report.allocated_bytes
    );
    assert_eq!(processed, 2);
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 0);
    for (index, url) in urls.into_iter().enumerate() {
        let received = receive_queue_messages(&queues, &url).await;
        assert_eq!(received.messages.len(), usize::from(index == 0));
        if index == 0 {
            assert_eq!(received.messages[0].body, body);
        }
    }
}

#[tokio::test]
async fn given_large_topic_membership_when_subscribes_and_resize_race_then_only_valid_states_commit()
 {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider);
    let topic = manager
        .create_topic("large-membership-races")
        .await
        .unwrap();
    let request = |name: &str| {
        subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn(name),
        )
    };
    for index in 0..99 {
        manager
            .subscribe(request(&format!("race-{index}")))
            .await
            .unwrap();
    }
    let (raised, http) = tokio::join!(
        manager.set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
            topic_arn: topic.topic_arn.clone(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
        }),
        manager.subscribe(SubscribeRequest {
            protocol: SubscriptionProtocol::Http,
            endpoint: "http://example.com/race".to_owned(),
            ..request("unused")
        }),
    );
    assert_ne!(
        raised.is_ok(),
        http.is_ok(),
        "resize and incompatible HTTP subscription cannot both commit"
    );
    if raised.is_err() {
        let subscriptions = manager
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.topic_arn.clone()),
                next_token: None,
            })
            .await
            .unwrap()
            .subscriptions;
        let http = subscriptions
            .into_iter()
            .find(|subscription| subscription.protocol == SubscriptionProtocol::Http)
            .unwrap();
        // A pending HTTP subscription cannot be removed until confirmation.
        manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.topic_arn.clone(),
                token: http.confirmation.token().unwrap().to_owned(),
            })
            .await
            .unwrap();
        manager.unsubscribe(http.subscription_arn).await.unwrap();
        manager
            .set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
                topic_arn: topic.topic_arn.clone(),
                attributes: HashMap::from([(
                    "MaximumMessageSize".to_owned(),
                    "1048576".to_owned(),
                )]),
            })
            .await
            .unwrap();
    }
    let (first, second) = tokio::join!(
        manager.subscribe(request("race-100")),
        manager.subscribe(request("race-101"))
    );
    assert_ne!(
        first.is_ok(),
        second.is_ok(),
        "only one of the last two subscriptions fits"
    );
    let subscriptions = manager
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.topic_arn),
            next_token: None,
        })
        .await
        .unwrap();
    assert_eq!(subscriptions.subscriptions.len(), 100);
}

#[tokio::test]
async fn given_topic_http_defaults_when_overrides_are_disabled_then_effective_readback_uses_topic_values()
 {
    let provider = sqlite_provider().await;
    let manager = PubsubManager::new(provider.clone());
    let topic = manager.create_topic_with(pubsub_provider::CreateTopicRequest {
        name: TopicName::new("http-defaults").unwrap(), attributes: HashMap::from([("DeliveryPolicy".to_owned(), r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":7},"defaultRequestPolicy":{"headerContentType":"application/json"}}}"#.to_owned())]), tags: Default::default(),
    }).await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([(
                "DeliveryPolicy".to_owned(),
                r#"{"healthyRetryPolicy":{"numRetries":2}}"#.to_owned(),
            )]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Https,
                "https://example.com/defaults".to_owned(),
            )
        })
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;
    let get = || {
        manager.get_subscription_attributes(pubsub_provider::GetSubscriptionAttributesRequest {
            subscription_arn: subscription.subscription_arn.clone(),
        })
    };
    let attributes = get().await.unwrap().attributes;
    let configured: Value = serde_json::from_str(&attributes["DeliveryPolicy"]).unwrap();
    let effective: Value = serde_json::from_str(&attributes["EffectiveDeliveryPolicy"]).unwrap();
    assert_eq!(configured["healthyRetryPolicy"]["numRetries"], 2);
    assert_eq!(effective["healthyRetryPolicy"]["numRetries"], 2);
    assert_eq!(
        effective["requestPolicy"]["headerContentType"],
        "application/json"
    );
    manager.set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
        topic_arn: topic.topic_arn, attributes: HashMap::from([("DeliveryPolicy".to_owned(), r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":7},"disableSubscriptionOverrides":true}}"#.to_owned())]),
    }).await.unwrap();
    let attributes = get().await.unwrap().attributes;
    let configured: Value = serde_json::from_str(&attributes["DeliveryPolicy"]).unwrap();
    let effective: Value = serde_json::from_str(&attributes["EffectiveDeliveryPolicy"]).unwrap();
    assert_eq!(configured["healthyRetryPolicy"]["numRetries"], 2);
    assert_eq!(effective["healthyRetryPolicy"]["numRetries"], 7);
}

#[cfg(target_os = "macos")]
#[test]
fn given_one_mib_fanout_when_run_in_isolated_process_then_peak_memory_is_reported() {
    let binary = std::env::current_exe().unwrap();
    let result = std::process::Command::new("/usr/bin/time")
        .arg("-l").arg(binary).args([
            "--exact", "manager_tests::given_one_mib_publication_when_fanout_runs_then_raw_arrives_and_oversize_envelope_is_terminal", "--nocapture",
        ]).output().unwrap();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    eprintln!(
        "one_mib_isolated_process\n{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

#[tokio::test]
async fn given_wildcard_policy_limit_when_invalid_policy_is_set_then_previous_filter_survives() {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("wildcard-limits").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([(
                "FilterPolicy".to_owned(),
                r#"{"name":[{"wildcard":"a*b"}]}"#.to_owned(),
            )]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("wildcard-limits"),
            )
        })
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn).await;
    for raw in [r#"{"name":[{"wildcard":"a*b*c*d*e"}]}"#.to_owned(), serde_json::json!({"name": (0..11).map(|index| serde_json::json!({"wildcard": format!("a{index}*")})).collect::<Vec<_>>()}).to_string()] {
        let result = manager.set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest { subscription_arn: subscription.subscription_arn.clone(), attributes: HashMap::from([("FilterPolicy".to_owned(), raw)]) }).await;
        assert!(result.is_err(), "wildcard complexity must be rejected");
        let attributes = manager.get_subscription_attributes(pubsub_provider::GetSubscriptionAttributesRequest { subscription_arn: subscription.subscription_arn.clone() }).await.unwrap().attributes;
        assert_eq!(attributes["FilterPolicy"], r#"{"name":[{"wildcard":"a*b"}]}"#);
    }
}

#[tokio::test]
async fn given_nested_attribute_filter_when_scope_changes_to_body_then_depth_weighted_limit_is_checked_atomically()
 {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("body-depth-limits").await.unwrap();
    let mut policy = serde_json::json!({"leaf": (0..12).collect::<Vec<_>>()});
    for _ in 0..12 {
        policy = serde_json::json!({"level": policy});
    }
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([("FilterPolicy".to_owned(), policy.to_string())]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("body-depth-limits"),
            )
        })
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn).await;
    let result = manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: subscription.subscription_arn.clone(),
            attributes: HashMap::from([("FilterPolicyScope".to_owned(), "MessageBody".to_owned())]),
        })
        .await;
    assert!(
        result.is_err(),
        "12 values at depth13 exceed150 body combinations"
    );
    let attributes = manager
        .get_subscription_attributes(pubsub_provider::GetSubscriptionAttributesRequest {
            subscription_arn: subscription.subscription_arn,
        })
        .await
        .unwrap()
        .attributes;
    assert_eq!(attributes["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(attributes["FilterPolicy"], policy.to_string());
}

#[tokio::test]
async fn given_filter_miss_with_subscription_dlq_when_materialized_then_no_delivery_or_dead_letter_is_created()
 {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider.clone());
    let dlq = create_queue(&queues, "filter-miss-dlq".to_owned()).await;

    let topic = manager.create_topic("filter-miss-dlq").await.unwrap();
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([
                (
                    "FilterPolicy".to_owned(),
                    r#"{"price":[{"numeric":["=",5]}]}"#.to_owned(),
                ),
                (
                    "RedrivePolicy".to_owned(),
                    serde_json::json!({"deadLetterTargetArn": queue_arn("filter-miss-dlq")})
                        .to_string(),
                ),
            ]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("absent-filter-target"),
            )
        })
        .await
        .unwrap();
    let subscription = first_subscription(&provider, topic.topic_arn.clone()).await;
    let published = manager
        .publish(PublishRequest {
            message_attributes: HashMap::from([(
                "price".to_owned(),
                pubsub_provider::MessageAttribute::Number("6".to_owned()),
            )]),
            ..publication(topic.topic_arn, "miss".to_owned())
        })
        .await
        .unwrap();
    assert!(provider.next_publish_due().await.unwrap().is_some());
    let report = provider.materialize_publish_intents(10).await.unwrap();
    assert_eq!((report.chunks, report.records), (1, 0));
    assert_eq!(provider.next_publish_due().await.unwrap(), None);
    assert!(
        provider
            .get_delivery(&DeliveryRecordId(format!(
                "{}:{}",
                subscription.subscription_arn, published.message_id
            )))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 0);
    let received = receive_queue_messages(&queues, &dlq).await;
    assert!(received.messages.is_empty());
}

#[tokio::test]
async fn given_pending_cleanup_command_when_subscription_is_confirmed_first_then_cleanup_keeps_it()
{
    let provider = sqlite_provider().await;
    let manager = PubsubManager::new(provider.clone());
    let topic = manager
        .create_topic("stale-confirmation-command")
        .await
        .unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/confirm".to_owned(),
        ))
        .await
        .unwrap();
    let pending = first_subscription(&provider, topic.topic_arn.clone()).await;
    let command = Arc::new((
        pending.subscription_arn.clone(),
        pubsub_provider::after(pending.created_at, Duration::from_secs(49 * 60 * 60)),
    ));
    manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.topic_arn,
            token: pending.confirmation.token().unwrap().to_owned(),
        })
        .await
        .unwrap();
    let deleted = pubsub_provider::PubsubPort::run(
        provider.as_ref(),
        storage_types::AttemptPlan::new(
            storage_types::AttemptMode::ReadWrite,
            storage_types::DeadlineClass::SchemaChange,
        ),
        command,
        |attempt, command, _| {
            Box::pin(pubsub_provider::delete_stale_subscription_in_attempt(
                attempt, &command.0, command.1,
            ))
        },
    )
    .await
    .unwrap();
    assert!(!deleted);
    let current = provider
        .get_subscription(&pending.subscription_arn)
        .await
        .unwrap()
        .unwrap();
    assert!(!current.confirmation.pending_confirmation());
}

#[tokio::test]
async fn given_full_topic_filter_quota_when_membership_changes_then_turnover_and_failed_requests_keep_exact_count()
 {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider.clone());
    let topic = manager.create_topic("filter-quota").await.unwrap();
    let filtered = |name: &str| SubscribeRequest {
        attributes: HashMap::from([("FilterPolicy".to_owned(), r#"{"kind":["kept"]}"#.to_owned())]),
        ..subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn(name),
        )
    };
    let mut arns = Vec::new();
    for index in 0..199 {
        arns.push(
            pubsub_provider::SubscriptionArn::new(
                manager
                    .subscribe(filtered(&format!("quota-{index}")))
                    .await
                    .unwrap()
                    .subscription_arn,
            )
            .unwrap(),
        );
    }
    let (left, right) = tokio::join!(
        manager.subscribe(filtered("quota-left")),
        manager.subscribe(filtered("quota-right"))
    );
    assert_ne!(
        left.is_ok(),
        right.is_ok(),
        "only one concurrent subscriber may take the final filter slot"
    );
    let accepted = left.or(right).unwrap();
    arns.push(pubsub_provider::SubscriptionArn::new(accepted.subscription_arn).unwrap());
    manager.subscribe(filtered("quota-0")).await.unwrap();
    let unfiltered = manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::new(),
            ..filtered("quota-unfiltered")
        })
        .await
        .unwrap();
    let unfiltered = pubsub_provider::SubscriptionArn::new(unfiltered.subscription_arn).unwrap();
    let error = manager
        .subscribe(filtered("quota-rejected"))
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "FilterPolicyLimitExceeded");
    assert_eq!(error.aws_query_status_code(), 403);
    let result = manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: unfiltered.clone(),
            attributes: HashMap::from([(
                "FilterPolicy".to_owned(),
                r#"{"kind":["kept"]}"#.to_owned(),
            )]),
        })
        .await;
    assert!(result.is_err());
    assert!(
        provider
            .get_subscription(&unfiltered)
            .await
            .unwrap()
            .unwrap()
            .filter_policy
            .is_none()
    );
    manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: arns[0].clone(),
            attributes: HashMap::from([("FilterPolicy".to_owned(), " { } ".to_owned())]),
        })
        .await
        .unwrap();
    manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: unfiltered,
            attributes: HashMap::from([(
                "FilterPolicy".to_owned(),
                r#"{"kind":["kept"]}"#.to_owned(),
            )]),
        })
        .await
        .unwrap();
    manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: arns[1].clone(),
            attributes: HashMap::from([(
                "FilterPolicy".to_owned(),
                r#"{"kind":["updated"]}"#.to_owned(),
            )]),
        })
        .await
        .unwrap();
    manager.unsubscribe(arns[2].clone()).await.unwrap();
    manager.unsubscribe(arns[2].clone()).await.unwrap();
    manager.subscribe(filtered("quota-turnover")).await.unwrap();
    assert!(
        manager
            .subscribe(filtered("quota-still-full"))
            .await
            .is_err()
    );
    let attributes = manager
        .get_topic_attributes(pubsub_provider::GetTopicAttributesRequest {
            topic_arn: topic.topic_arn,
        })
        .await
        .unwrap()
        .attributes;
    assert_eq!(attributes["SubscriptionsConfirmed"], "201");
}

#[tokio::test]
async fn given_unsubscribed_endpoint_when_resubscribed_then_arn_and_token_are_fresh_and_bad_tokens_leave_it_pending()
 {
    let provider = sqlite_provider().await;
    let manager = PubsubManager::new(provider.clone());
    let a = manager.create_topic("token-a").await.unwrap().topic_arn;
    manager
        .subscribe(subscription_request(
            a.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/pending".into(),
        ))
        .await
        .unwrap();
    let first = first_subscription(&provider, a.clone()).await;
    let token = first.confirmation.token().unwrap().to_owned();
    confirm_first_subscription(&manager, &provider, a.clone()).await;
    manager
        .unsubscribe(first.subscription_arn.clone())
        .await
        .unwrap();
    manager
        .subscribe(subscription_request(
            a.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/pending".into(),
        ))
        .await
        .unwrap();
    let recreated = first_subscription(provider.as_ref(), a.clone()).await;
    assert_ne!(recreated.subscription_arn, first.subscription_arn);
    assert_ne!(recreated.confirmation.token().unwrap(), token);
    for token in ["a".repeat(64), "malformed".to_owned()] {
        let error = manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: a.clone(),
                token,
            })
            .await
            .unwrap_err();
        assert_eq!(error.aws_query_error_type(), "InvalidParameter");
    }
    assert!(
        provider
            .get_subscription(&recreated.subscription_arn)
            .await
            .unwrap()
            .unwrap()
            .confirmation
            .pending_confirmation()
    );
}

#[tokio::test]
async fn given_addressed_confirmation_token_when_store_restarts_then_only_the_saved_secret_can_confirm_and_replay()
 {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let path =
        std::env::temp_dir().join(format!("addressed-token-{}.sqlite", uuid::Uuid::now_v7()));
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let manager = PubsubManager::new(provider.clone());
    let topic = manager
        .create_topic("addressed-restart")
        .await
        .unwrap()
        .topic_arn;
    manager
        .subscribe(subscription_request(
            topic.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/restart".into(),
        ))
        .await
        .unwrap();
    let pending = first_subscription(provider.as_ref(), topic.clone()).await;
    let token = pending.confirmation.token().unwrap().to_owned();
    let parts: Vec<_> = token.split('.').collect();
    let wrong_secret = format!(
        "{}.{}.{}",
        parts[0],
        parts[1],
        storage_types::ambient::uuid_v4()
    );
    let absent_arn = pubsub_provider::SubscriptionArn::compose(&topic);
    let absent_token = format!(
        "v1.{}.{}",
        URL_SAFE_NO_PAD.encode(absent_arn.as_str()),
        storage_types::ambient::uuid_v4()
    );
    let foreign_arn = pending
        .subscription_arn
        .as_str()
        .replace(":us-east-1:", ":us-west-2:");
    let foreign_token = format!("v1.{}.{}", URL_SAFE_NO_PAD.encode(foreign_arn), parts[2]);
    drop(manager);
    drop(provider);
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let manager = PubsubManager::new(provider.clone());
    for (candidate, code) in [
        (&wrong_secret, "InvalidParameter"),
        (&foreign_token, "InvalidParameter"),
        (&absent_token, "NotFound"),
    ] {
        let error = manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.clone(),
                token: candidate.clone(),
            })
            .await
            .unwrap_err();
        assert_eq!(error.aws_query_error_type(), code);
        assert!(
            provider
                .get_subscription(&pending.subscription_arn)
                .await
                .unwrap()
                .unwrap()
                .confirmation
                .pending_confirmation()
        );
    }
    let confirmed = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.clone(),
            token: token.clone(),
        })
        .await
        .unwrap();
    assert_eq!(confirmed.subscription_arn, pending.subscription_arn);
    drop(manager);
    drop(provider);
    let provider = sqlite_provider_at(path.to_str().unwrap()).await;
    let manager = PubsubManager::new(provider.clone());
    let replay = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.clone(),
            token: token.clone(),
        })
        .await
        .unwrap();
    assert_eq!(replay.subscription_arn, pending.subscription_arn);
    manager.delete_topic(topic.clone()).await.unwrap();
    let error = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.clone(),
            token: token.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "NotFound");
    manager.create_topic("addressed-restart").await.unwrap();
    let error = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic,
            token,
        })
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "NotFound");
    drop(manager);
    drop(provider);
    std::fs::remove_file(path).unwrap();
}

/// AWS behavioral/sns/
/// check_https_endpoint_failing_with_500_is_retried_then_dead_lettered.py
/// AWS behavioral/sns/
/// check_https_subscription_with_a_zero_retry_delivery_policy_attempts_a_failing_notification_exactly_once.
/// py
#[tokio::test]
async fn given_zero_and_one_retry_http_subscriptions_when_two_notifications_fail_then_attempt_counts_and_dead_letters_follow_each_policy()
 {
    let provider = sqlite_provider().await;
    let queues = Arc::new(TestQueueManager::new(provider.clone()));
    let dlq = create_queue(&queues, "http-retry-dlq".into()).await;
    let mut statuses = vec![StatusCode::NO_CONTENT; 2];
    statuses.extend([StatusCode::INTERNAL_SERVER_ERROR; 6]);
    statuses.extend([StatusCode::NO_CONTENT; 2]);
    let transport = RecordingHttpTransport::new(statuses);
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .queue_wake(queues.wake_handle())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    let topic = manager
        .create_topic("http-retry-dlq")
        .await
        .unwrap()
        .topic_arn;
    for retries in [0, 1] {
        manager.subscribe(SubscribeRequest {topic_arn:topic.clone(),protocol:SubscriptionProtocol::Https,endpoint:format!("https://example.com/retry/{retries}"),attributes:HashMap::from([
            ("DeliveryPolicy".into(),serde_json::json!({"healthyRetryPolicy":{"numRetries":retries,"numNoDelayRetries":retries}}).to_string()),
            ("RedrivePolicy".into(),serde_json::json!({"deadLetterTargetArn":queue_arn("http-retry-dlq")}).to_string()),
        ]),extra_json:Value::Null}).await.unwrap();
    }
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let subscriptions = provider
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.clone()),
            next_token: None,
        })
        .await
        .unwrap()
        .subscriptions;
    for sub in &subscriptions {
        manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.clone(),
                token: sub.confirmation.token().unwrap().to_owned(),
            })
            .await
            .unwrap();
        let attributes = manager
            .get_subscription_attributes(pubsub_provider::GetSubscriptionAttributesRequest {
                subscription_arn: sub.subscription_arn.clone(),
            })
            .await
            .unwrap()
            .attributes;
        let effective: Value =
            serde_json::from_str(&attributes["EffectiveDeliveryPolicy"]).unwrap();
        let retries: usize = sub.endpoint.rsplit('/').next().unwrap().parse().unwrap();
        assert_eq!(effective["healthyRetryPolicy"]["numRetries"], retries);
    }
    let mut failed_ids = Vec::new();
    for trial in 0..2 {
        let published = manager
            .publish(publication(topic.clone(), format!("failed-{trial}")))
            .await
            .unwrap();
        failed_ids.push(published.message_id.to_string());
        for _ in 0..4 {
            manager.process_due_deliveries(10).await.unwrap();
            if transport.payloads().len() == 2 + 3 * (trial + 1) {
                break;
            }
        }
        assert_eq!(transport.payloads().len(), 2 + 3 * (trial + 1));
        let headers = transport.headers();
        let payloads = transport.payloads();
        for sub in &subscriptions {
            let attempts: Vec<_> = headers
                .iter()
                .zip(&payloads)
                .filter(|(header, _)| {
                    header
                        .get("x-amz-sns-message-id")
                        .is_some_and(|id| id == published.message_id.as_str())
                        && header
                            .get("x-amz-sns-subscription-arn")
                            .is_some_and(|arn| arn == sub.subscription_arn.as_str())
                })
                .collect();
            assert_eq!(
                attempts.len(),
                if sub.endpoint.ends_with("/0") { 1 } else { 2 }
            );
            for (_, payload) in &attempts {
                let envelope: Value = serde_json::from_slice(payload).unwrap();
                assert_eq!(envelope["Message"], format!("failed-{trial}"));
                assert_eq!(envelope["MessageId"], published.message_id.as_str());
            }
            if attempts.len() == 2 {
                assert_eq!(attempts[0].1, attempts[1].1);
            }
        }
    }
    let healthy = manager
        .publish(publication(topic.clone(), "healthy".into()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    assert_eq!(transport.payloads().len(), 10);
    assert_eq!(
        transport.payloads()[8..]
            .iter()
            .filter(
                |body| serde_json::from_slice::<Value>(body).unwrap()["MessageId"]
                    == healthy.message_id.as_str()
            )
            .count(),
        2
    );
    let received = receive_queue_messages(&queues, &dlq).await;
    assert_eq!(received.messages.len(), 4);
    let mut counts = HashMap::<String, usize>::new();
    for message in received.messages {
        let envelope: Value = serde_json::from_str(&message.body).unwrap();
        assert_eq!(envelope["Type"], "Notification");
        assert_eq!(envelope["TopicArn"], topic.as_str());
        let id = envelope["MessageId"].as_str().unwrap();
        assert!(failed_ids.iter().any(|failed| failed == id));
        assert!(envelope["Message"].as_str().unwrap().starts_with("failed-"));
        *counts.entry(id.to_owned()).or_default() += 1;
    }
    assert_eq!(counts.values().copied().collect::<Vec<_>>(), [2, 2]);
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 0);
}

#[tokio::test]
async fn given_confirmed_subscription_with_replay_token_when_publication_is_materialized_then_only_catalog_retains_the_bearer()
 {
    let provider = sqlite_provider().await;
    let manager = PubsubManager::new(provider.clone());
    let topic = manager
        .create_topic("catalog-confirmation-token")
        .await
        .unwrap()
        .topic_arn;
    manager
        .subscribe(subscription_request(
            topic.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/catalog-token".into(),
        ))
        .await
        .unwrap();
    let pending = first_subscription(provider.as_ref(), topic.clone()).await;
    let token = pending.confirmation.token().unwrap().to_owned();
    manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic.clone(),
            token: token.clone(),
        })
        .await
        .unwrap();
    let published = manager
        .publish(publication(topic.clone(), "catalog-token".into()))
        .await
        .unwrap();
    assert_eq!(
        provider
            .materialize_publish_intents(10)
            .await
            .unwrap()
            .records,
        1
    );
    let id = DeliveryRecordId(format!(
        "{}:{}",
        pending.subscription_arn, published.message_id
    ));
    let delivery = provider.get_delivery(&id).await.unwrap().unwrap().1;
    let snapshot = delivery.subscription.unwrap();
    assert!(!snapshot.confirmation.pending_confirmation());
    assert_eq!(snapshot.confirmation.confirmation_token(), None);
    let catalog = provider
        .get_subscription(&pending.subscription_arn)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        catalog.confirmation.confirmation_token(),
        Some(token.as_str())
    );
    let replay = manager
        .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
            topic_arn: topic,
            token,
        })
        .await
        .unwrap();
    assert_eq!(replay.subscription_arn, pending.subscription_arn);
}

/// AWS behavioral/sns: raw HTTPS headers/toggle and same-publication
/// HTTP-vs-SQS attributes.
#[tokio::test]
async fn given_http_and_sqs_subscribers_when_http_switches_to_raw_then_headers_and_attributes_follow_each_transport()
 {
    let provider = sqlite_provider().await;
    let queues = TestQueueManager::new(provider.clone());
    let transport = RecordingHttpTransport::new(vec![StatusCode::NO_CONTENT; 4]);
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .queue_wake(queues.wake_handle())
        .http_client(transport.create_client())
        .build()
        .unwrap();
    let topic = manager.create_topic("http-raw-headers").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/raw-headers".to_owned(),
        ))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let http = confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    let request = |message: &str, attributes| PublishRequest {
        message_attributes: attributes,
        ..publication(topic.topic_arn.clone(), message.to_owned())
    };
    let wrapped = manager
        .publish(request(r#"{"order":"wrapped"}"#, HashMap::new()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let body: Value = serde_json::from_slice(&transport.payloads()[1]).unwrap();
    assert_eq!(body["Type"], "Notification");
    assert_eq!(body["MessageId"], wrapped.message_id.as_str());
    assert_eq!(body["Message"], r#"{"order":"wrapped"}"#);
    assert!(!transport.headers()[1].contains_key("x-amz-sns-rawdelivery"));
    manager
        .set_subscription_attributes(pubsub_provider::SetSubscriptionAttributesRequest {
            subscription_arn: http.subscription_arn.clone(),
            attributes: HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
        })
        .await
        .unwrap();
    assert_eq!(
        manager
            .get_subscription_attributes(pubsub_provider::GetSubscriptionAttributesRequest {
                subscription_arn: http.subscription_arn.clone()
            })
            .await
            .unwrap()
            .attributes["RawMessageDelivery"],
        "true"
    );
    let url = create_queue(&queues, "http-raw-headers-sqs".to_owned()).await;
    manager
        .subscribe(SubscribeRequest {
            attributes: HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
            ..subscription_request(
                topic.topic_arn.clone(),
                SubscriptionProtocol::Queue,
                queue_arn("http-raw-headers-sqs"),
            )
        })
        .await
        .unwrap();
    let raw_body = r#"{"order":"raw"}"#;
    let raw = manager
        .publish(request(
            raw_body,
            HashMap::from([
                (
                    "color".to_owned(),
                    pubsub_provider::MessageAttribute::String("red".to_owned()),
                ),
                (
                    "count".to_owned(),
                    pubsub_provider::MessageAttribute::Number("42".to_owned()),
                ),
            ]),
        ))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    assert_eq!(transport.payloads()[2], raw_body.as_bytes());
    let headers = transport.headers();
    let raw_headers = &headers[2];
    let sns_headers: HashMap<_, _> = raw_headers
        .iter()
        .filter(|(name, _)| name.as_str().starts_with("x-amz-sns-"))
        .map(|(name, value)| (name.as_str().to_owned(), value.to_str().unwrap().to_owned()))
        .collect();
    assert_eq!(
        sns_headers,
        HashMap::from([
            (
                "x-amz-sns-message-type".to_owned(),
                "Notification".to_owned()
            ),
            (
                "x-amz-sns-topic-arn".to_owned(),
                topic.topic_arn.to_string()
            ),
            (
                "x-amz-sns-message-id".to_owned(),
                raw.message_id.to_string()
            ),
            (
                "x-amz-sns-subscription-arn".to_owned(),
                http.subscription_arn.to_string()
            ),
            ("x-amz-sns-rawdelivery".to_owned(), "true".to_owned())
        ])
    );
    assert!(!raw_headers.iter().any(|(name, value)| {
        let value = value.to_str().unwrap();
        name.as_str().contains("color")
            || name.as_str().contains("count")
            || value == "red"
            || value == "42"
            || value.contains("color")
    }));
    let received = receive_queue_messages(&queues, &url).await;
    assert_eq!(received.messages.len(), 1);
    let message = &received.messages[0];
    assert_eq!(message.body, raw_body);
    let attributes = message.message_attributes.as_ref().unwrap();
    for (name, kind, value) in [("color", "String", "red"), ("count", "Number", "42")] {
        assert_eq!(attributes[name].data_type, kind);
        assert_eq!(attributes[name].string_value.as_deref(), Some(value));
    }
    manager
        .publish(request("plain", HashMap::new()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    assert_eq!(transport.payloads()[3], b"plain");
    let headers = transport.headers();
    assert_eq!(
        headers[2].keys().collect::<Vec<_>>(),
        headers[3].keys().collect::<Vec<_>>()
    );
    for (name, value) in &headers[2] {
        if name.as_str().starts_with("x-amz-sns-") && name.as_str() != "x-amz-sns-message-id" {
            assert_eq!(&headers[3][name], value);
        }
    }
}

#[tokio::test]
async fn given_one_hundred_queue_subscriptions_when_resize_and_another_subscribe_race_then_only_one_commits()
 {
    let provider = sqlite_provider().await;
    let (_queues, manager) = queue_managers(provider);
    let topic = manager.create_topic("resize-at-one-hundred").await.unwrap();
    let request = |index| {
        subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn(&format!("resize-race-{index}")),
        )
    };
    for index in 0..100 {
        manager.subscribe(request(index)).await.unwrap();
    }
    let (raised, subscribed) = tokio::join!(
        manager.set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
            topic_arn: topic.topic_arn.clone(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
        }),
        manager.subscribe(request(100)),
    );
    assert_ne!(raised.is_ok(), subscribed.is_ok());
    let mut count = 0;
    let mut next_token = None;
    loop {
        let page = manager
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.topic_arn.clone()),
                next_token,
            })
            .await
            .unwrap();
        count += page.subscriptions.len();
        next_token = page.next_token;
        if next_token.is_none() {
            break;
        }
    }
    let attributes = manager
        .get_topic_attributes(pubsub_provider::GetTopicAttributesRequest {
            topic_arn: topic.topic_arn,
        })
        .await
        .unwrap()
        .attributes;
    if raised.is_ok() {
        assert_eq!(count, 100);
        assert_eq!(attributes["MaximumMessageSize"], "1048576");
    } else {
        assert_eq!(count, 101);
        assert!(!attributes.contains_key("MaximumMessageSize"));
    }
    eprintln!(
        "sns_resize_race initial_members=100 resize_succeeded={} subscribe_succeeded={} \
         final_members={count}",
        raised.is_ok(),
        subscribed.is_ok()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn given_near_limit_enveloped_publication_when_delivered_then_complete_body_arrives_and_cost_is_reported()
 {
    let provider = sqlite_provider().await;
    let (queues, manager) = queue_managers(provider);
    let url = queues
        .create_queue(CreateQueueRequest {
            queue_name: "near-limit-envelope".to_owned(),
            attributes: Some(HashMap::from([(
                "MaximumMessageSize".to_owned(),
                "1024".to_owned(),
            )])),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;

    let topic = manager
        .create_topic_with(pubsub_provider::CreateTopicRequest {
            name: TopicName::new("near-limit-envelope").unwrap(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
            tags: Default::default(),
        })
        .await
        .unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Queue,
            queue_arn("near-limit-envelope"),
        ))
        .await
        .unwrap();
    let logical_bytes = 1_048_576 - 4_096;
    let body = "雪".repeat(logical_bytes / 3) + &"a".repeat(logical_bytes % 3);
    let published = manager
        .publish(publication(topic.topic_arn, body.clone()))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let allocations = alloc_counter::AllocationGuard::start(
        module_path!(),
        "near_limit_envelope",
        file!(),
        line!(),
        Some("sqlite_successful_near_limit_envelope"),
    );
    let mut processed = 0;
    for _ in 0..4 {
        processed += manager.process_due_deliveries(10).await.unwrap();
    }
    let report = allocations.finish();
    let elapsed = started.elapsed();
    let _ = alloc_counter::emit_report(&report);
    assert_eq!(processed, 1);
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 0);
    let received = receive_queue_messages(&queues, &url).await;
    assert_eq!(received.messages.len(), 1);
    let envelope_bytes = received.messages[0].body.len();
    assert!(envelope_bytes <= 1_048_576);
    assert!(envelope_bytes > logical_bytes);
    let envelope: Value = serde_json::from_str(&received.messages[0].body).unwrap();
    assert_eq!(envelope["Message"], body);
    assert_eq!(envelope["MessageId"], published.message_id.to_string());
    eprintln!(
        "sns_successful_envelope body_bytes={logical_bytes} envelope_bytes={envelope_bytes} \
         processed={processed} elapsed_ns={} allocation_count={} cumulative_allocated_bytes={}",
        elapsed.as_nanos(),
        report.allocation_count,
        report.allocated_bytes
    );
}

#[cfg(target_os = "macos")]
#[test]
fn given_near_limit_envelope_when_run_in_isolated_process_then_peak_rss_is_reported() {
    let output = std::process::Command::new("/usr/bin/time").arg("-l").arg(std::env::current_exe().unwrap()).args(["--exact", "manager_tests::given_near_limit_enveloped_publication_when_delivered_then_complete_body_arrives_and_cost_is_reported", "--nocapture"]).output().unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!(
        "sns_successful_envelope_isolated_process\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Specular CR-D-20: a custom sender takes the message itself, so a broken
/// signer does not stop its delivery.
#[tokio::test]
async fn given_custom_sender_when_signer_is_broken_then_message_is_sent() {
    let provider = sqlite_provider().await;
    let sender = Arc::new(RecordingSender::default());
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .subscription_message_sender(sender.clone())
        .notification_signer(Arc::new(BrokenSigner))
        .build()
        .unwrap();
    let topic = manager.create_topic("custom").await.unwrap();
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            "https://example.com/hook".to_owned(),
        ))
        .await
        .unwrap();
    confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    while manager.process_due_deliveries(10).await.unwrap() > 0 {}
    let before = sender.messages().len();
    manager
        .publish(publication(topic.topic_arn, "plain".to_owned()))
        .await
        .unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    assert_eq!(sender.messages().len(), before + 1);
    assert_eq!(
        manager.process_due_deliveries(10).await.unwrap(),
        0,
        "settled"
    );
}

/// Specular CR-D-23: an error before a request says nothing about the
/// destination, so it does not count for its breaker.
#[tokio::test]
async fn given_signer_error_when_delivered_over_http_then_breaker_gets_no_signal() {
    let provider = sqlite_provider().await;
    let transport = RecordingHttpTransport::new(Vec::new());
    let manager = PubsubManager::builder()
        .provider(provider.clone())
        .http_client(transport.create_client())
        .notification_signer(Arc::new(BrokenSigner))
        .build()
        .unwrap();
    let topic = manager.create_topic("unsent").await.unwrap();
    let endpoint = "https://example.com/hook";
    manager
        .subscribe(subscription_request(
            topic.topic_arn.clone(),
            SubscriptionProtocol::Https,
            endpoint.to_owned(),
        ))
        .await
        .unwrap();
    confirm_first_subscription(&manager, &provider, topic.topic_arn.clone()).await;
    while manager.process_due_deliveries(10).await.unwrap() > 0 {}
    manager
        .publish(publication(topic.topic_arn, "unsent".to_owned()))
        .await
        .unwrap();
    provider.materialize_publish_intents(32).await.unwrap();
    let now = storage_types::Clock::now(provider.as_ref());
    let claimed = provider
        .claim_deliveries(pubsub_provider::DeliveryClaimRequest {
            terms: pubsub_provider::ClaimTerms {
                owner: "test".to_owned(),
                now,
                lease_until: now + 30_000,
            },
            asks: vec![pubsub_provider::DestinationAsk {
                destination: pubsub_provider::DestinationKey::of_endpoint(
                    SubscriptionProtocol::Https,
                    endpoint,
                ),
                take: std::num::NonZeroU32::MIN,
                mode: pubsub_provider::AskMode::Due,
            }],
        })
        .await
        .unwrap()
        .remove(0)
        .claimed
        .remove(0);
    let pass = manager.deliver_and_settle(claimed).await.unwrap();
    let crate::delivery_transport::DeliveryPass::Settled { class, report } = pass else {
        panic!("the lease covers the delivery");
    };
    assert_eq!(
        class,
        crate::delivery_scheduler::BreakerSignal::NotAttempted
    );
    assert_eq!(report.outcome, pubsub_provider::SettleOutcome::Retried);
}
