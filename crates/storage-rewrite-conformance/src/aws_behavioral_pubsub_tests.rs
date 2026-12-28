//! AWS emulator behavioural suite ports.
//!
//! Topics, subscriptions, publish, filter policies and delivery to SQS on the
//! provider that `STORAGE_TEST_BACKEND` selects, driven through `PubsubManager`
//! the way the route does. Every expected value is what AWS answered in the
//! suite script that the test names. Query protocol wire cases are in
//! `storage-api/src/routes/pubsub/aws_behavioral_route_tests.rs`.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use pubsub::PubsubManager;
use pubsub_provider::{
    CreateTopicRequest, GetSubscriptionAttributesRequest, GetTopicAttributesRequest,
    ListSubscriptionsRequest, ListTopicsRequest, MessageAttribute, PublishBatchEntry,
    PublishBatchResult, PublishRequest, PubsubError, SetSubscriptionAttributesRequest,
    SubscribeRequest, SubscriptionArn, SubscriptionProtocol, TopicArn, TopicName,
};
use serde_json::{Value, json};

use super::{
    pubsub_contract_tests::queue_arn,
    pubsub_delivery_contract_tests::{manager, queue, unique},
    test_support::TestStore,
};

/// Bound of every wait in this file.
const WAIT_LIMIT: Duration = Duration::from_secs(10);

struct Rig {
    store: TestStore,
    manager: PubsubManager,
    _queues: Arc<queue::QueueManager>,
}

/// A queue of the store: the name that SNS endpoints use and the URL that SQS
/// uses.
struct Queue {
    name: String,
    url: String,
}

impl Rig {
    async fn new() -> Self {
        let store = TestStore::new().await;
        let (manager, queues) = manager(&store, None);
        Self {
            store,
            manager,
            _queues: queues,
        }
    }

    async fn topic(&self, label: &str) -> TopicArn {
        self.manager
            .create_topic(unique(label))
            .await
            .unwrap()
            .topic_arn
    }

    async fn queue(&self, label: &str) -> Queue {
        let name = unique(label);
        let url = queue(&self.store, &name, &[]).await;
        Queue { name, url }
    }

    async fn subscribe_to(
        &self,
        topic: &TopicArn,
        protocol: SubscriptionProtocol,
        endpoint: String,
        attributes: &[(&str, &str)],
    ) -> Result<String, PubsubError> {
        // Like an SDK, retry a conflict that outlasted the provider's bounded
        // retries when many callers contend on the topic counters.
        let mut attempts = 0;
        loop {
            let result = self
                .manager
                .subscribe(SubscribeRequest {
                    topic_arn: topic.clone(),
                    protocol,
                    endpoint: endpoint.clone(),
                    attributes: attributes
                        .iter()
                        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                        .collect(),
                    extra_json: Value::Null,
                })
                .await
                .map(|response| response.subscription_arn);
            attempts += 1;
            match result {
                Err(error) if attempts < 10 && error.to_string().contains("native conflict") => {}
                other => return other,
            }
        }
    }

    async fn subscribe(
        &self,
        topic: &TopicArn,
        queue: &Queue,
        attributes: &[(&str, &str)],
    ) -> SubscriptionArn {
        let arn = self
            .subscribe_to(
                topic,
                SubscriptionProtocol::Queue,
                queue_arn(&queue.name),
                attributes,
            )
            .await
            .unwrap();
        SubscriptionArn::new(arn).unwrap()
    }

    /// A subscription that stays pending: `Subscribe` answers `pending
    /// confirmation`.
    async fn subscribe_pending(&self, topic: &TopicArn) -> String {
        let answer = self
            .subscribe_to(
                topic,
                SubscriptionProtocol::Https,
                format!("https://example.test/{}", unique("hook")),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(answer, "pending confirmation");
        answer
    }

    async fn publish(
        &self,
        topic: &TopicArn,
        message: &str,
        attributes: Vec<(&str, MessageAttribute)>,
    ) -> Result<String, PubsubError> {
        self.manager
            .publish(PublishRequest {
                message_group_id: None,
                topic_arn: topic.clone(),
                message: message.to_owned(),
                subject: None,
                message_attributes: attributes
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value))
                    .collect(),
            })
            .await
            .map(|response| response.message_id.as_str().to_owned())
    }

    async fn set_subscription(&self, arn: &SubscriptionArn, name: &str, value: &str) {
        self.try_set_subscription(arn, name, value).await.unwrap();
    }

    async fn try_set_subscription(
        &self,
        arn: &SubscriptionArn,
        name: &str,
        value: &str,
    ) -> Result<(), PubsubError> {
        self.manager
            .set_subscription_attributes(SetSubscriptionAttributesRequest {
                subscription_arn: arn.clone(),
                attributes: HashMap::from([(name.to_owned(), value.to_owned())]),
            })
            .await
    }

    async fn subscription_attributes(
        &self,
        arn: &SubscriptionArn,
    ) -> Result<HashMap<String, String>, PubsubError> {
        self.manager
            .get_subscription_attributes(GetSubscriptionAttributesRequest {
                subscription_arn: arn.clone(),
            })
            .await
            .map(|response| response.attributes)
    }

    async fn topic_attributes(
        &self,
        topic: &TopicArn,
    ) -> Result<HashMap<String, String>, PubsubError> {
        self.manager
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: topic.clone(),
            })
            .await
            .map(|response| response.attributes)
    }

    /// Every subscription ARN of a topic, in listed order, across pages.
    async fn listed(&self, topic: &TopicArn) -> Vec<(SubscriptionArn, String)> {
        let mut listed = Vec::new();
        let mut next_token = None;
        loop {
            let page = self
                .manager
                .list_subscriptions(ListSubscriptionsRequest {
                    topic_arn: Some(topic.clone()),
                    next_token,
                })
                .await
                .unwrap();
            listed.extend(
                page.subscriptions
                    .into_iter()
                    .map(|subscription| (subscription.subscription_arn, subscription.endpoint)),
            );
            next_token = page.next_token;
            if next_token.is_none() {
                return listed;
            }
        }
    }

    async fn topics(&self) -> Vec<TopicArn> {
        let mut arns = Vec::new();
        let mut next_token = None;
        loop {
            let page = self
                .manager
                .list_topics(ListTopicsRequest { next_token })
                .await
                .unwrap();
            arns.extend(page.topics.into_iter().map(|topic| topic.topic_arn));
            next_token = page.next_token;
            if next_token.is_none() {
                return arns;
            }
        }
    }

    /// Runs delivery passes until `expected` records are settled, then once
    /// more for strays; returns the settled total.
    async fn pump(&self, expected: usize) -> usize {
        let deadline = Instant::now() + WAIT_LIMIT;
        let mut settled = 0;
        while settled < expected {
            settled += self.manager.process_due_deliveries(100).await.unwrap();
            assert!(
                settled >= expected || Instant::now() < deadline,
                "{settled} of {expected} deliveries settled within {WAIT_LIMIT:?}"
            );
            if settled < expected {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        settled + self.manager.process_due_deliveries(100).await.unwrap()
    }

    /// Everything in the queue, taken (it stays invisible for the rest of the
    /// test).
    async fn received(&self, queue: &Queue) -> Vec<queue_provider::MessageResponse> {
        let mut all = Vec::new();
        loop {
            let page = self
                .store
                .queue_operations
                .receive_messages(
                    &queue.url,
                    10,
                    Some(storage_types::DurationSeconds::from(300)),
                    None,
                )
                .await
                .unwrap()
                .messages;
            if page.is_empty() {
                return all;
            }
            all.extend(page);
        }
    }

    async fn drain(&self, queue: &Queue) -> Vec<queue_provider::MessageResponse> {
        let messages = self.received(queue).await;
        for message in &messages {
            self._queues
                .delete_message(queue_provider::DeleteMessageRequest {
                    queue_url: queue.url.clone(),
                    receipt_handle: queue_provider::ReceiptHandle::from(
                        message.receipt_handle.as_str(),
                    ),
                })
                .await
                .unwrap();
        }
        messages
    }

    /// The published text of every message in the queue: the envelope's
    /// `Message`, else the body.
    async fn texts(&self, queue: &Queue) -> Vec<String> {
        self.received(queue)
            .await
            .into_iter()
            .map(|message| published(&message.body))
            .collect()
    }

    async fn texts_set(&self, queue: &Queue) -> HashSet<String> {
        self.texts(queue).await.into_iter().collect()
    }

    /// Checks exact raw deliveries, acknowledges each receipt and verifies that
    /// no visible, in-flight or delayed messages remain in the queue.
    async fn assert_delivered_and_empty(&self, queue: &Queue, expected: HashSet<String>) {
        let received = self.drain(queue).await;
        assert_eq!(
            received.len(),
            expected.len(),
            "delivery count for {}",
            queue.name
        );
        assert_eq!(
            received
                .iter()
                .map(|message| message.body.clone())
                .collect::<HashSet<_>>(),
            expected,
        );
        let (_, counts) = self
            .store
            .queue_operations
            .get_queue_with_message_counts(&queue.url)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (counts.visible, counts.not_visible, counts.delayed),
            (0, 0, 0)
        );
    }
}

fn published(body: &str) -> String {
    match serde_json::from_str::<Value>(body) {
        Ok(Value::Object(envelope)) if envelope.get("Type") == Some(&json!("Notification")) => {
            envelope["Message"].as_str().unwrap().to_owned()
        }
        _ => body.to_owned(),
    }
}

fn string(value: &str) -> MessageAttribute {
    MessageAttribute::String(value.to_owned())
}

fn number(value: &str) -> MessageAttribute {
    MessageAttribute::Number(value.to_owned())
}

fn assert_raw_attributes(
    message: &queue_provider::MessageResponse,
    attributes: &HashMap<String, MessageAttribute>,
) {
    let delivered = message.message_attributes.as_ref();
    assert_eq!(delivered.map_or(0, HashMap::len), attributes.len());
    for (name, attribute) in attributes {
        let actual = &delivered.unwrap()[name];
        assert_eq!(actual.data_type, attribute.data_type());
        let value = if attribute.data_type().starts_with("Binary") {
            actual.binary_value.as_deref()
        } else {
            actual.string_value.as_deref()
        };
        assert_eq!(value, Some(attribute.wire_value().as_ref()));
    }
}

fn assert_envelope(
    message: &queue_provider::MessageResponse,
    request: &PublishRequest,
    message_id: &str,
) -> Value {
    let envelope = json_of(&message.body);
    assert_eq!(envelope["Type"], "Notification");
    assert_eq!(envelope["TopicArn"], request.topic_arn.as_str());
    assert_eq!(envelope["Message"], request.message);
    assert_eq!(envelope["MessageId"], message_id);
    assert_eq!(envelope["Subject"].as_str(), request.subject.as_deref());
    let expected: serde_json::Map<String, Value> = request
        .message_attributes
        .iter()
        .map(|(name, attribute)| {
            (
                name.clone(),
                json!({"Type":attribute.data_type(),"Value":attribute.wire_value()}),
            )
        })
        .collect();
    assert_eq!(
        envelope
            .get("MessageAttributes")
            .cloned()
            .unwrap_or_else(|| json!({})),
        Value::Object(expected)
    );
    assert!(
        message
            .message_attributes
            .as_ref()
            .is_none_or(HashMap::is_empty)
    );
    envelope
}

fn assert_refused(error: &PubsubError, kind: &str, message: &str) {
    assert_eq!(
        (error.aws_query_error_type(), error.aws_query_message()),
        (kind, message.to_owned()),
        "{error:?}"
    );
}

fn json_of(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn expected(texts: &[&str]) -> HashSet<String> {
    texts.iter().map(|text| (*text).to_owned()).collect()
}

/// AWS behavioural: concurrent_create_topic_same_name_converges.py
#[tokio::test]
async fn given_ten_concurrent_creates_of_one_name_then_one_topic_with_one_arn() {
    let rig = Rig::new().await;
    let name = unique("race");
    let create = || {
        rig.manager.create_topic_with(CreateTopicRequest {
            name: TopicName::new(name.clone()).unwrap(),
            attributes: HashMap::from([("DisplayName".to_owned(), "race".to_owned())]),
            tags: std::collections::BTreeMap::new(),
        })
    };
    let created = futures::future::join_all((0..10).map(|_| create())).await;
    let arns: HashSet<String> = created
        .into_iter()
        .map(|topic| topic.unwrap().topic_arn.as_str().to_owned())
        .collect();
    assert_eq!(arns.len(), 1, "concurrent creators got {} ARNs", arns.len());
    let arn = arns.into_iter().next().unwrap();
    assert!(arn.starts_with("arn:aws:sns:"), "{arn}");
    assert_eq!(arn.rsplit(':').next(), Some(name.as_str()));

    let named: Vec<TopicArn> = rig
        .topics()
        .await
        .into_iter()
        .filter(|topic| topic.as_str().rsplit(':').next() == Some(name.as_str()))
        .collect();
    assert_eq!(named.len(), 1);
    assert_eq!(
        rig.topic_attributes(&named[0]).await.unwrap()["DisplayName"],
        "race"
    );
    rig.store.finish().await;
}

/// AWS behavioural: e2e_topic_fanout_filter_teardown_flow.py
#[tokio::test]
async fn given_two_filtered_queues_when_torn_down_then_each_got_its_message_and_everything_is_gone()
{
    let rig = Rig::new().await;
    let topic = rig.topic("fanout").await;
    let (queue_a, queue_b) = (rig.queue("fanout-a").await, rig.queue("fanout-b").await);
    let raw = |policy: &'static str| [("FilterPolicy", policy), ("RawMessageDelivery", "true")];
    let sub_a = rig
        .subscribe(&topic, &queue_a, &raw(r#"{"team":["a"]}"#))
        .await;
    let sub_b = rig
        .subscribe(&topic, &queue_b, &raw(r#"{"team":["b"]}"#))
        .await;

    rig.publish(&topic, "marker-a", vec![("team", string("a"))])
        .await
        .unwrap();
    rig.publish(&topic, "marker-b", vec![("team", string("b"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(2).await, 2);
    assert_eq!(rig.texts(&queue_a).await, ["marker-a"]);
    assert_eq!(rig.texts(&queue_b).await, ["marker-b"]);

    for subscription in [&sub_a, &sub_b] {
        rig.manager.unsubscribe(subscription.clone()).await.unwrap();
        let error = rig.subscription_attributes(subscription).await.unwrap_err();
        assert_refused(&error, "NotFound", "Subscription does not exist");
        assert!((400..500).contains(&error.aws_query_status_code()));
    }
    assert!(rig.listed(&topic).await.is_empty());

    rig.manager.delete_topic(topic.clone()).await.unwrap();
    let error = rig.topic_attributes(&topic).await.unwrap_err();
    assert_refused(&error, "NotFound", "Topic does not exist");
    assert!(!rig.topics().await.contains(&topic));
    let error = rig
        .publish(&topic, "after-delete", vec![])
        .await
        .unwrap_err();
    assert_eq!(error.aws_query_error_type(), "NotFound");
    assert!((400..500).contains(&error.aws_query_status_code()));
    assert!(!error.aws_query_message().is_empty());

    let control = rig.topic("fanout-control").await;
    assert!(
        !rig.publish(&control, "control-ok", vec![])
            .await
            .unwrap()
            .is_empty()
    );
    rig.store.finish().await;
}

/// AWS behavioural:
/// overlapping_filters_fan_one_message_to_every_matching_queue_and_the_deleted_topic_refuses_publish_and_listing.
/// py
/// Standard subset of AWS
/// behavioral/sns__sqs/
/// check_fifo_topic_subscription_filter_policy_withholds_non_matching_messages.
/// py FIFO topic admission is excluded; standard fan-out/filter semantics are
/// retained.
#[tokio::test]
async fn given_overlapping_filters_when_published_then_each_queue_gets_its_matches_and_deleted_topic_refuses()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("overlap").await;
    let filters = [
        (
            "control",
            None,
            vec!["only-a", "all-three", "only-c", "none"],
        ),
        (
            "a",
            Some(r#"{"team":["a","shared"]}"#),
            vec!["only-a", "all-three"],
        ),
        ("b", Some(r#"{"team":["b","shared"]}"#), vec!["all-three"]),
        (
            "c",
            Some(r#"{"priority":[{"numeric":[">",5]}]}"#),
            vec!["all-three", "only-c"],
        ),
    ];
    let mut queues = Vec::new();
    for (label, policy, wanted) in &filters {
        let queue = rig.queue(&format!("overlap-{label}")).await;
        let mut attributes = vec![("RawMessageDelivery", "true")];
        attributes.extend(policy.map(|policy| ("FilterPolicy", policy)));
        rig.subscribe(&topic, &queue, &attributes).await;
        queues.push((queue, wanted));
    }
    for (label, team, priority) in [
        ("only-a", "a", "1"),
        ("all-three", "shared", "9"),
        ("only-c", "z", "7"),
        ("none", "z", "5"),
    ] {
        let attributes = vec![("team", string(team)), ("priority", number(priority))];
        rig.publish(&topic, label, attributes).await.unwrap();
    }
    assert_eq!(rig.pump(9).await, 9);
    for (queue, wanted) in &queues {
        assert_eq!(
            rig.texts_set(queue).await,
            expected(wanted),
            "{}",
            queue.name
        );
    }

    rig.manager.delete_topic(topic.clone()).await.unwrap();
    let error = rig.topic_attributes(&topic).await.unwrap_err();
    assert_refused(&error, "NotFound", "Topic does not exist");
    assert_eq!(error.aws_query_status_code(), 404);
    assert!(!rig.topics().await.contains(&topic));
    let error = rig
        .manager
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.clone()),
            next_token: None,
        })
        .await
        .unwrap_err();
    assert_refused(&error, "NotFound", "Topic does not exist");
    assert_eq!(error.aws_query_status_code(), 404);
    let error = rig
        .publish(&topic, "after-delete", vec![])
        .await
        .unwrap_err();
    assert_refused(&error, "NotFound", "Topic does not exist");
    assert_eq!(error.aws_query_status_code(), 404);
    rig.store.finish().await;
}

/// AWS behavioural: filter_policy_operator_vocabulary_round_trip.py (the
/// six-key leg is in the route tests)
#[tokio::test]
async fn given_every_filter_operator_when_subscribed_then_policy_reads_back_byte_exact_and_replaces_and_clears()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("fpops").await;
    let groups = [
        r#"{"event":["order_placed","order_cancelled"],"store":[{"prefix":"sea"}],"region":[{"suffix":"-west-2"}],"customer_tier":[{"anything-but":"free"}],"channel":[{"anything-but":["fax","pager"]}]}"#,
        r#"{"sku":[{"anything-but":{"prefix":"TEST-"}}],"attempt":[{"anything-but":[1,2]}],"price":[{"numeric":[">",0,"<=",100]}],"quantity":[{"numeric":["=",5]}],"coupon":[{"exists":false}]}"#,
        r#"{"order_id":[{"exists":true}],"status":[{"equals-ignore-case":"PENDING"}]}"#,
    ];
    let mut first = None;
    for policy in groups {
        let queue = rig.queue("fpops-q").await;
        let subscription = rig
            .subscribe(&topic, &queue, &[("FilterPolicy", policy)])
            .await;
        let attributes = rig.subscription_attributes(&subscription).await.unwrap();
        assert_eq!(attributes["FilterPolicy"], policy);
        first.get_or_insert(subscription);
    }
    let first = first.unwrap();

    let replacement = r#"{"$or":[{"metric_name":["CPUUtilization"]},{"namespace":["AWS/EC2"],"period":[{"numeric":[">=",60]}]}],"severity":[{"anything-but":{"prefix":"INFO"}}]}"#;
    rig.set_subscription(&first, "FilterPolicy", replacement)
        .await;
    let attributes = rig.subscription_attributes(&first).await.unwrap();
    let replaced = json_of(&attributes["FilterPolicy"]);
    assert_eq!(replaced, json_of(replacement));
    assert!(
        replaced.get("event").is_none(),
        "the previous policy lingers: {replaced}"
    );

    rig.set_subscription(&first, "FilterPolicy", "{}").await;
    let attributes = rig.subscription_attributes(&first).await.unwrap();
    let cleared = attributes.get("FilterPolicy").map_or("{}", String::as_str);
    assert_eq!(json_of(cleared), json!({}));
    rig.store.finish().await;
}

/// AWS behavioural: list_subscriptions_by_topic_reflects_state.py
/// AWS behavioural: resubscribe_after_unsubscribe_mints_a_new_arn.py
#[tokio::test]
async fn given_subscriptions_when_unsubscribed_then_listing_drops_them_and_resubscribing_mints_a_new_arn()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("listsub").await;
    let (queue_one, queue_two) = (rig.queue("listsub-1").await, rig.queue("listsub-2").await);
    let one = rig
        .subscribe(&topic, &queue_one, &[("RawMessageDelivery", "true")])
        .await;
    let two = rig.subscribe(&topic, &queue_two, &[]).await;
    assert_ne!(one, two);
    let arns = |listed: Vec<(SubscriptionArn, String)>| -> HashSet<SubscriptionArn> {
        listed.into_iter().map(|(arn, _)| arn).collect()
    };
    assert_eq!(
        arns(rig.listed(&topic).await),
        HashSet::from([one.clone(), two.clone()])
    );

    // The same endpoint and attributes while live is the same subscription.
    let again = rig
        .subscribe(&topic, &queue_one, &[("RawMessageDelivery", "true")])
        .await;
    assert_eq!(again, one);

    rig.manager.unsubscribe(one.clone()).await.unwrap();
    assert_eq!(arns(rig.listed(&topic).await), HashSet::from([two.clone()]));
    let error = rig.subscription_attributes(&one).await.unwrap_err();
    assert_refused(&error, "NotFound", "Subscription does not exist");

    let second = rig.subscribe(&topic, &queue_one, &[]).await;
    assert_ne!(second, one);
    assert!(
        second.as_str().starts_with(&format!("{topic}:")),
        "{second}"
    );
    let attributes = rig.subscription_attributes(&second).await.unwrap();
    assert_eq!(attributes["RawMessageDelivery"], "false");
    let error = rig.subscription_attributes(&one).await.unwrap_err();
    assert_refused(&error, "NotFound", "Subscription does not exist");
    rig.store.finish().await;
}

fn entry(topic: &TopicArn, id: &str, message: &str) -> PublishBatchEntry {
    PublishBatchEntry {
        message_deduplication_id: None,
        message_group_id: None,
        id: id.to_owned(),
        request: PublishRequest {
            message_group_id: None,
            topic_arn: topic.clone(),
            message: message.to_owned(),
            subject: None,
            message_attributes: HashMap::new(),
        },
        message_structure: None,
    }
}

fn successful_ids(results: &[PublishBatchResult]) -> Vec<&str> {
    results
        .iter()
        .map(|result| match result {
            PublishBatchResult::Successful { id, .. } => id.as_str(),
            PublishBatchResult::Failed { id, error } => panic!("entry {id} failed: {error:?}"),
        })
        .collect()
}

#[tokio::test]
async fn publish_batch_with_large_filter_policies_delivers_only_matching_entries() {
    use std::fmt::Write as _;

    // Six accepted filters fit the catalog. Copying each filter into ten
    // publications would require more than 10 MB in a single transaction.
    let mut policy = String::from(r#"{"kind":["keep",""#);
    for value in 0_u64..13_000 {
        write!(policy, "{:016x}", value.wrapping_mul(0x9e37_79b9_7f4a_7c15)).unwrap();
    }
    policy.push_str(r#""]}"#);
    let rig = Rig::new().await;
    let topic = rig.topic("batch-filters").await;
    let mut queues = Vec::new();
    for _ in 0..6 {
        let queue = rig.queue("filtered").await;
        rig.subscribe(&topic, &queue, &[("FilterPolicy", &policy)])
            .await;
        queues.push(queue);
    }
    let entries = (0..10)
        .map(|i| {
            let id = i.to_string();
            let mut message = entry(&topic, &id, &id);
            message.request.message_attributes.insert(
                "kind".into(),
                string(if i % 2 == 0 { "keep" } else { "skip" }),
            );
            message
        })
        .collect();
    let result = rig.manager.publish_batch(topic, entries).await.unwrap();
    assert_eq!(successful_ids(&result).len(), 10);
    assert_eq!(rig.pump(30).await, 30);
    for queue in queues {
        let mut texts = rig.texts(&queue).await;
        texts.sort();
        assert_eq!(texts, ["0", "2", "4", "6", "8"]);
    }
    rig.store.finish().await;
}

/// AWS behavioural: publish_batch_to_a_deleted_topic_not_found.py
#[tokio::test]
async fn given_deleted_topic_when_batch_published_then_not_found_and_a_live_topic_batch_delivers() {
    let rig = Rig::new().await;
    let (doomed, live) = (
        rig.topic("pbdel-doomed").await,
        rig.topic("pbdel-live").await,
    );
    let queue = rig.queue("pbdel-q").await;
    rig.subscribe(&doomed, &queue, &[]).await;
    rig.subscribe(&live, &queue, &[]).await;

    let before = rig
        .manager
        .publish_batch(
            doomed.clone(),
            vec![entry(&doomed, "before", "before-delete")],
        )
        .await
        .unwrap();
    assert_eq!(successful_ids(&before), ["before"]);
    assert_eq!(rig.pump(1).await, 1);
    assert_eq!(rig.texts(&queue).await, ["before-delete"]);

    rig.manager.delete_topic(doomed.clone()).await.unwrap();
    let refused: Vec<PublishBatchEntry> = (0..3)
        .map(|index| entry(&doomed, &format!("e{index}"), &format!("refused-{index}")))
        .collect();
    let error = rig
        .manager
        .publish_batch(doomed.clone(), refused)
        .await
        .unwrap_err();
    assert_refused(&error, "NotFound", "Topic does not exist");

    let after = rig
        .manager
        .publish_batch(
            live.clone(),
            vec![
                entry(&live, "s0", "sibling-0"),
                entry(&live, "s1", "sibling-1"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(successful_ids(&after), ["s0", "s1"]);
    assert_eq!(rig.pump(2).await, 2);
    let messages = rig.received(&queue).await;
    let texts: HashSet<String> = messages
        .iter()
        .map(|message| published(&message.body))
        .collect();
    assert_eq!(texts, expected(&["sibling-0", "sibling-1"]));
    for message in &messages {
        assert_eq!(json_of(&message.body)["TopicArn"], live.as_str());
    }
    rig.store.finish().await;
}

/// AWS behavioural:
/// subscription_delivery_policy_reads_back_normalized_on_an_sqs_subscription.py
#[tokio::test]
async fn given_delivery_policy_on_sqs_subscription_then_it_reads_back_normalized_and_survives_other_writes()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("delpolicy").await;
    let queue = rig.queue("delpolicy-q").await;
    let subscription = rig.subscribe(&topic, &queue, &[]).await;
    let normalized = json!({
        "healthyRetryPolicy": {
            "minDelayTarget": 1, "maxDelayTarget": 10, "numRetries": 5,
            "numMaxDelayRetries": null, "numNoDelayRetries": null,
            "numMinDelayRetries": null, "backoffFunction": null
        },
        "sicklyRetryPolicy": null, "throttlePolicy": null, "requestPolicy": null,
        "guaranteed": false
    });

    let sent = r#"{"healthyRetryPolicy":{"numRetries":5,"minDelayTarget":1,"maxDelayTarget":10}}"#;
    rig.set_subscription(&subscription, "DeliveryPolicy", sent)
        .await;
    let attributes = rig.subscription_attributes(&subscription).await.unwrap();
    assert_eq!(json_of(&attributes["DeliveryPolicy"]), normalized);
    assert_eq!(attributes["Protocol"], "sqs");

    rig.set_subscription(&subscription, "RawMessageDelivery", "true")
        .await;
    let attributes = rig.subscription_attributes(&subscription).await.unwrap();
    assert_eq!(attributes["RawMessageDelivery"], "true");
    assert_eq!(json_of(&attributes["DeliveryPolicy"]), normalized);
    rig.store.finish().await;
}

async fn counters(rig: &Rig, topic: &TopicArn) -> (String, String, String) {
    let attributes = rig.topic_attributes(topic).await.unwrap();
    (
        attributes["SubscriptionsConfirmed"].clone(),
        attributes["SubscriptionsPending"].clone(),
        attributes["SubscriptionsDeleted"].clone(),
    )
}

/// AWS behavioural: topic_attributes_subscription_counters_track_state.py
/// (`https` stands in for `email` as the pending protocol)
#[tokio::test]
async fn given_subscribe_and_unsubscribe_when_topic_attributes_read_then_counters_follow_state() {
    let rig = Rig::new().await;
    let topic = rig.topic("counters").await;
    let zero = || "0".to_owned();
    assert_eq!(counters(&rig, &topic).await, (zero(), zero(), zero()));

    let queue = rig.queue("counters-q").await;
    let confirmed = rig.subscribe(&topic, &queue, &[]).await;
    assert_eq!(
        counters(&rig, &topic).await,
        ("1".to_owned(), zero(), zero())
    );

    rig.subscribe_pending(&topic).await;
    let pending_arn = rig
        .manager
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: Some(topic.clone()),
            next_token: None,
        })
        .await
        .unwrap()
        .subscriptions
        .into_iter()
        .find(|subscription| subscription.confirmation.pending_confirmation())
        .unwrap()
        .subscription_arn;
    assert!(rig.manager.unsubscribe(pending_arn).await.is_err());
    assert_eq!(counters(&rig, &topic).await.2, "0");
    let (confirmed_count, pending_count, _) = counters(&rig, &topic).await;
    assert_eq!(
        (confirmed_count.as_str(), pending_count.as_str()),
        ("1", "1")
    );

    rig.manager.unsubscribe(confirmed.clone()).await.unwrap();
    assert_eq!(
        counters(&rig, &topic).await,
        ("0".to_owned(), "1".to_owned(), "1".to_owned())
    );
    rig.manager.unsubscribe(confirmed.clone()).await.unwrap();
    assert_eq!(counters(&rig, &topic).await.2, "1");
    let error = rig.subscription_attributes(&confirmed).await.unwrap_err();
    assert_refused(&error, "NotFound", "Subscription does not exist");
    rig.store.finish().await;
}

/// AWS behavioural:
/// topic_subscription_counters_converge_after_concurrent_subscribes_and_unsubscribes.
/// py (`https` stands in for `email` as the pending protocol)
#[tokio::test]
async fn given_concurrent_subscribes_and_unsubscribes_then_counters_match_the_listing() {
    const CONFIRMED: usize = 16;
    const PENDING: usize = 4;
    const REMOVED: usize = 10;
    let rig = Rig::new().await;
    let topic = rig.topic("ctrs").await;
    let queues: Vec<Queue> = {
        let mut queues = Vec::new();
        for index in 0..CONFIRMED {
            queues.push(rig.queue(&format!("ctrs-{index}")).await);
        }
        queues
    };
    let hooks: Vec<String> = (0..PENDING)
        .map(|_| format!("https://example.test/{}", unique("hook")))
        .collect();

    let confirmed = futures::future::join_all(queues.iter().map(|queue| {
        rig.subscribe_to(
            &topic,
            SubscriptionProtocol::Queue,
            queue_arn(&queue.name),
            &[],
        )
    }));
    let pending = futures::future::join_all(
        hooks
            .iter()
            .map(|hook| rig.subscribe_to(&topic, SubscriptionProtocol::Https, hook.clone(), &[])),
    );
    let (confirmed, pending) = futures::future::join(confirmed, pending).await;
    let confirmed: Vec<SubscriptionArn> = confirmed
        .into_iter()
        .map(|arn| SubscriptionArn::new(arn.unwrap()).unwrap())
        .collect();
    assert!(
        pending
            .iter()
            .all(|answer| answer.as_deref().ok() == Some("pending confirmation"))
    );
    assert_eq!(confirmed.iter().collect::<HashSet<_>>().len(), CONFIRMED);

    let (confirmed_count, pending_count, _) = counters(&rig, &topic).await;
    assert_eq!(
        (confirmed_count.as_str(), pending_count.as_str()),
        ("16", "4")
    );
    let mut endpoints: Vec<String> = rig
        .listed(&topic)
        .await
        .into_iter()
        .map(|(_, endpoint)| endpoint)
        .collect();
    let mut wanted: Vec<String> = queues
        .iter()
        .map(|queue| queue_arn(&queue.name))
        .chain(hooks.iter().cloned())
        .collect();
    endpoints.sort();
    wanted.sort();
    assert_eq!(endpoints, wanted);

    let removed = futures::future::join_all(confirmed[..REMOVED].iter().map(|arn| async {
        let mut attempts = 0;
        loop {
            let result = rig.manager.unsubscribe(arn.clone()).await;
            attempts += 1;
            match result {
                Err(error) if attempts < 10 && error.to_string().contains("native conflict") => {}
                other => return other,
            }
        }
    }))
    .await;
    assert!(removed.iter().all(Result::is_ok));
    let (confirmed_count, pending_count, deleted_count) = counters(&rig, &topic).await;
    assert_eq!(deleted_count, REMOVED.to_string());
    assert_eq!(
        (confirmed_count.as_str(), pending_count.as_str()),
        ("6", "4")
    );
    let listed: HashSet<SubscriptionArn> = rig
        .listed(&topic)
        .await
        .into_iter()
        .map(|(arn, _)| arn)
        .collect();
    for arn in &confirmed[..REMOVED] {
        assert!(!listed.contains(arn));
    }
    for arn in &confirmed[REMOVED..] {
        assert!(listed.contains(arn));
    }
    assert_eq!(listed.len(), CONFIRMED - REMOVED + PENDING);
    rig.store.finish().await;
}

#[tokio::test]
async fn given_deleted_subscription_when_retention_passes_or_topic_is_recreated_then_count_is_cleared()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("deleted-retention").await;
    let queue = rig.queue("deleted-retention").await;
    let subscription = rig.subscribe(&topic, &queue, &[]).await;
    rig.manager.unsubscribe(subscription.clone()).await.unwrap();
    assert_eq!(counters(&rig, &topic).await.2, "1");
    rig.store.advance_time(Duration::from_secs(49 * 3600));
    assert_eq!(
        counters(&rig, &topic).await,
        ("0".to_owned(), "0".to_owned(), "0".to_owned())
    );
    let next = rig.subscribe(&topic, &queue, &[]).await;
    rig.manager.unsubscribe(next).await.unwrap();
    assert_eq!(counters(&rig, &topic).await.2, "1");
    rig.manager.delete_topic(topic.clone()).await.unwrap();
    let name = topic.as_str().rsplit(':').next().unwrap().to_owned();
    let recreated = rig.manager.create_topic(name).await.unwrap().topic_arn;
    assert_eq!(recreated, topic);
    assert_eq!(counters(&rig, &topic).await.2, "0");
    rig.manager.unsubscribe(subscription).await.unwrap();
    assert_eq!(counters(&rig, &topic).await.2, "0");
    rig.store.finish().await;
}

#[tokio::test]
async fn given_fresh_topic_and_supported_subscriptions_when_read_then_effective_policies_match_protocol_and_runtime()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("effective-default").await;
    let attributes = rig.topic_attributes(&topic).await.unwrap();
    let effective = json_of(&attributes["EffectiveDeliveryPolicy"]);
    assert!(
        effective["http"]["defaultHealthyRetryPolicy"].is_null(),
        "the retained Aux one-hour fallback cannot be represented as AWS 3x20 retry policy"
    );
    assert_eq!(effective["http"]["disableSubscriptionOverrides"], false);
    let queue = rig.queue("effective-default").await;
    let sqs = rig.subscribe(&topic, &queue, &[]).await;
    assert!(
        !rig.subscription_attributes(&sqs)
            .await
            .unwrap()
            .contains_key("EffectiveDeliveryPolicy")
    );
    let mut http_subscriptions = Vec::new();
    for (protocol, endpoint) in [
        (SubscriptionProtocol::Http, "http://example.test/default"),
        (SubscriptionProtocol::Https, "https://example.test/default"),
    ] {
        rig.subscribe_to(&topic, protocol, endpoint.to_owned(), &[])
            .await
            .unwrap();
        let arn = rig
            .manager
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.clone()),
                next_token: None,
            })
            .await
            .unwrap()
            .subscriptions
            .into_iter()
            .find(|subscription| subscription.endpoint == endpoint)
            .unwrap()
            .subscription_arn;
        let attributes = rig.subscription_attributes(&arn).await.unwrap();
        assert!(json_of(&attributes["EffectiveDeliveryPolicy"])["healthyRetryPolicy"].is_null());
        rig.set_subscription(&arn, "DeliveryPolicy", r#"{"healthyRetryPolicy":{}}"#)
            .await;
        let effective =
            json_of(&rig.subscription_attributes(&arn).await.unwrap()["EffectiveDeliveryPolicy"]);
        assert_eq!(effective["healthyRetryPolicy"]["numRetries"], 3);
        assert_eq!(effective["healthyRetryPolicy"]["minDelayTarget"], 20);
        http_subscriptions.push(arn);
    }
    rig.manager.set_topic_attributes(pubsub_provider::SetTopicAttributesRequest { topic_arn: topic.clone(), attributes: HashMap::from([("DeliveryPolicy".to_owned(), r#"{"http":{"defaultHealthyRetryPolicy":{"numRetries":2},"disableSubscriptionOverrides":true}}"#.to_owned())]) }).await.unwrap();
    let attributes = rig.topic_attributes(&topic).await.unwrap();
    let effective = json_of(&attributes["EffectiveDeliveryPolicy"]);
    assert_eq!(
        effective["http"]["defaultHealthyRetryPolicy"]["numRetries"],
        2
    );
    assert_eq!(effective["http"]["disableSubscriptionOverrides"], true);
    assert!(effective["http"].get("healthyRetryPolicy").is_none());
    for arn in http_subscriptions {
        let attributes = rig.subscription_attributes(&arn).await.unwrap();
        assert_eq!(
            json_of(&attributes["EffectiveDeliveryPolicy"])["healthyRetryPolicy"]["numRetries"],
            2
        );
    }
    rig.store.finish().await;
}

#[derive(serde::Deserialize)]
struct FilterDeliveryCase {
    candidates: Vec<(String, Vec<(String, MessageAttribute)>)>,
    filters: Vec<FilterExpectation>,
}

#[derive(serde::Deserialize)]
struct FilterExpectation {
    name: String,
    policy: String,
    scope: String,
    matches: Vec<bool>,
}

// Each table publishes once to all its subscribers. An unfiltered control
// receives every candidate, making missing filtered deliveries observable.
async fn assert_filter_deliveries(rig: &Rig, case: FilterDeliveryCase) {
    let topic = rig.topic("cross-filter").await;
    let control = rig.queue("cross-control").await;
    rig.subscribe(&topic, &control, &[("RawMessageDelivery", "true")])
        .await;
    let mut deliveries = Vec::new();
    for filter in case.filters {
        eprintln!("SNS filter case: {}", filter.name);
        assert_eq!(filter.matches.len(), case.candidates.len());
        let queue = rig.queue("cross-filtered").await;
        let subscription = rig
            .subscribe(
                &topic,
                &queue,
                &[
                    ("RawMessageDelivery", "true"),
                    ("FilterPolicy", &filter.policy),
                    ("FilterPolicyScope", &filter.scope),
                ],
            )
            .await;
        let attributes = rig.subscription_attributes(&subscription).await.unwrap();
        assert_eq!(
            json_of(&attributes["FilterPolicy"]),
            json_of(&filter.policy)
        );
        assert_eq!(attributes["FilterPolicyScope"], filter.scope);
        let matching = case
            .candidates
            .iter()
            .zip(filter.matches)
            .filter(|(_, matches)| *matches)
            .map(|((body, _), _)| body.clone())
            .collect::<HashSet<_>>();
        deliveries.push((queue, matching));
    }
    let mut all = HashSet::new();
    for (message, attributes) in case.candidates {
        assert!(
            all.insert(message.clone()),
            "candidates must have distinct bodies"
        );
        let attributes = attributes
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        assert!(
            !rig.publish(&topic, &message, attributes)
                .await
                .unwrap()
                .is_empty()
        );
    }
    deliveries.push((control, all));
    let total = deliveries.iter().map(|(_, matching)| matching.len()).sum();
    assert_eq!(rig.pump(total).await, total);
    for (queue, matching) in deliveries {
        rig.assert_delivered_and_empty(&queue, matching).await;
    }
    assert_eq!(rig.pump(0).await, 0);
}

/// AWS SNS-to-SQS filter examples. Each named filter preserves its policy, wire
/// text and expected result. Filters sharing candidates receive the same real
/// publications; every delivery is settled and removed before the next table.
#[tokio::test]
async fn given_aws_filter_candidates_when_published_then_only_matching_deliveries_arrive() {
    let rig = Rig::new().await;
    for fixture in [
        include_str!("../fixtures/sns_filter_deliveries.json"),
        include_str!("../fixtures/sns_filter_type_and_body_deliveries.json"),
    ] {
        let cases: Vec<FilterDeliveryCase> =
            serde_json::from_str(fixture).expect("valid SNS filter fixtures");
        for case in cases {
            assert_filter_deliveries(&rig, case).await;
        }
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_queue_subscribed_after_a_publish_never_receives_that_earlier_notification.
/// py AWS behavioral/sns__sqs/
/// check_a_message_filtered_out_at_publish_time_is_never_redelivered_when_the_policy_is_relaxed.
/// py
/// Also: clearing_a_filter_policy_with_an_empty_value_restores_unfiltered_delivery.py,
/// subscription_created_with_attributes_roundtrip.py and the delivery leg of
/// subscribe_with_an_unknown_attribute_rejected_and_creates_nothing.py.
#[tokio::test]
async fn given_late_and_filtered_subscribers_when_filter_is_relaxed_then_only_later_publications_arrive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("acceptance-filter").await;
    let control = rig.queue("acceptance-control").await;
    let filtered = rig.queue("acceptance-filtered").await;
    rig.publish(&topic, "orphan", vec![("tier", string("gold"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(0).await, 0);
    rig.subscribe(&topic, &control, &[("RawMessageDelivery", "true")])
        .await;
    rig.publish(&topic, "before-subscribe", vec![])
        .await
        .unwrap();
    let subscription = rig
        .subscribe(
            &topic,
            &filtered,
            &[
                ("RawMessageDelivery", "true"),
                ("FilterPolicy", r#"{"tier":["gold"]}"#),
            ],
        )
        .await;
    rig.publish(&topic, "withheld", vec![("tier", string("silver"))])
        .await
        .unwrap();
    rig.publish(&topic, "warm", vec![("tier", string("gold"))])
        .await
        .unwrap();
    let attributes = rig.subscription_attributes(&subscription).await.unwrap();
    assert_eq!(attributes["RawMessageDelivery"], "true");
    assert_eq!(attributes["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(
        json_of(&attributes["FilterPolicy"]),
        json!({"tier":["gold"]})
    );
    assert_eq!(rig.listed(&topic).await.len(), 2);
    // Relax before materialization: acceptance, rather than delivery time, owns
    // filtering.
    rig.set_subscription(
        &subscription,
        "FilterPolicy",
        r#"{"tier":["gold","silver"]}"#,
    )
    .await;
    rig.publish(&topic, "later", vec![("tier", string("silver"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(6).await, 6);
    rig.assert_delivered_and_empty(
        &control,
        expected(&["before-subscribe", "withheld", "warm", "later"]),
    )
    .await;
    rig.assert_delivered_and_empty(&filtered, expected(&["warm", "later"]))
        .await;
    assert_eq!(rig.pump(0).await, 0);
    // Clearing with an empty string removes the declared filter and admits
    // both previously withheld values and messages without attributes.
    rig.set_subscription(&subscription, "FilterPolicy", "")
        .await;
    assert!(
        !rig.subscription_attributes(&subscription)
            .await
            .unwrap()
            .contains_key("FilterPolicy")
    );
    rig.publish(&topic, "after-clear", vec![("tier", string("bronze"))])
        .await
        .unwrap();
    rig.publish(&topic, "no-attributes", vec![]).await.unwrap();
    assert_eq!(rig.pump(4).await, 4);
    for queue in [&control, &filtered] {
        rig.assert_delivered_and_empty(queue, expected(&["after-clear", "no-attributes"]))
            .await;
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_a_subscription_to_a_nonexistent_queue_is_accepted_and_counted.py
/// AWS behavioral/sns__sqs/
/// check_resubscribing_the_same_queue_is_idempotent_and_does_not_inflate_the_count.
/// py AWS behavioral/sns__sqs/
/// check_the_same_queue_subscribed_to_two_topics_is_counted_separately_under_each.
/// py AWS behavioral/sns__sqs/
/// check_unsubscribe_removes_exactly_one_subscriber_and_a_repeat_is_a_no_op.py
/// Standard subset of
/// check_fifo_topic_counts_both_fifo_and_standard_queue_subscribers.py:
/// distinct queue endpoints count separately; FIFO topic and queue creation is
/// excluded.
#[tokio::test]
async fn given_shared_and_missing_queues_when_subscriptions_repeat_and_are_removed_then_counts_remain_per_topic()
 {
    let rig = Rig::new().await;
    let a = rig.topic("count-a").await;
    let b = rig.topic("count-b").await;
    let shared = rig.queue("count-shared").await;
    let a_sub = rig.subscribe(&a, &shared, &[]).await;
    assert_eq!(rig.subscribe(&a, &shared, &[]).await, a_sub);
    let b_sub = rig.subscribe(&b, &shared, &[]).await;
    assert_ne!(a_sub, b_sub);
    let ghost_endpoint = queue_arn(&unique("count-missing"));
    let ghost = rig
        .subscribe_to(&a, SubscriptionProtocol::Queue, ghost_endpoint.clone(), &[])
        .await
        .unwrap();
    let ghost = SubscriptionArn::new(ghost).unwrap();
    let attrs = rig.subscription_attributes(&ghost).await.unwrap();
    assert_eq!(attrs["Endpoint"], ghost_endpoint);
    assert_eq!(attrs["PendingConfirmation"], "false");
    assert_eq!(rig.listed(&a).await.len(), 2);
    assert_eq!(rig.listed(&b).await.len(), 1);
    assert_eq!(counters(&rig, &a).await.0, "2");
    assert_eq!(counters(&rig, &b).await.0, "1");
    rig.manager.unsubscribe(a_sub.clone()).await.unwrap();
    rig.manager.unsubscribe(a_sub.clone()).await.unwrap();
    assert_refused(
        &rig.subscription_attributes(&a_sub).await.unwrap_err(),
        "NotFound",
        "Subscription does not exist",
    );
    assert_eq!(rig.listed(&a).await, vec![(ghost, ghost_endpoint)]);
    assert_eq!(rig.listed(&b).await, vec![(b_sub, queue_arn(&shared.name))]);
    assert_eq!(counters(&rig, &a).await.0, "1");
    assert_eq!(counters(&rig, &b).await.0, "1");
    rig.publish(&b, "still-subscribed", vec![]).await.unwrap();
    assert_eq!(rig.pump(1).await, 1);
    assert_eq!(rig.texts(&shared).await, ["still-subscribed"]);
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_delivery_policy_on_an_sqs_subscription_rejected.py
#[tokio::test]
async fn given_sqs_delivery_policy_when_invalid_retry_count_is_written_then_previous_policy_survives()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("sqs-policy-reject").await;
    let queue = rig.queue("sqs-policy-reject").await;
    let subscription = rig.subscribe(&topic, &queue, &[]).await;
    rig.set_subscription(&subscription, "DeliveryPolicy", r#"{"healthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":3,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"}}"#).await;
    let before =
        rig.subscription_attributes(&subscription).await.unwrap()["DeliveryPolicy"].clone();
    let error = rig.try_set_subscription(&subscription, "DeliveryPolicy", r#"{"healthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":200,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"}}"#).await.unwrap_err();
    assert_refused(
        &error,
        "InvalidParameter",
        "Invalid parameter: DeliveryPolicy: healthyRetryPolicy.numRetries must be less than or \
         equal to 100",
    );
    assert_eq!(
        rig.subscription_attributes(&subscription).await.unwrap()["DeliveryPolicy"],
        before
    );
    rig.set_subscription(&subscription, "DeliveryPolicy", r#"{"healthyRetryPolicy":{"minDelayTarget":20,"maxDelayTarget":20,"numRetries":5,"numMaxDelayRetries":0,"numNoDelayRetries":0,"numMinDelayRetries":0,"backoffFunction":"linear"}}"#).await;
    assert_eq!(
        json_of(&rig.subscription_attributes(&subscription).await.unwrap()["DeliveryPolicy"])
            ["healthyRetryPolicy"]["numRetries"],
        5
    );
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_publish_batch_delivered_message_attributes_never_mix_across_entries.py
/// AWS behavioral/sns__sqs/
/// check_sns_publish_batch_delivers_one_envelope_per_entry_to_the_subscribed_queue.
/// py Standard-origin subset of AWS
/// behavioral/sns__sqs/
/// check_standard_queue_receives_from_a_standard_and_a_fifo_topic.py
/// FIFO-origin ordering, sequence and group assertions are excluded.
/// Also: check_publish_batch_filter_policy_is_evaluated_per_entry.py.
#[tokio::test]
async fn given_batch_entries_when_filtered_and_enveloped_then_matching_entries_keep_their_own_attributes_and_receipts()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("batch-isolation").await;
    let control = rig.queue("batch-isolation-control").await;
    let filtered = rig.queue("batch-isolation-filtered").await;
    rig.subscribe(&topic, &control, &[]).await;
    rig.subscribe(
        &topic,
        &filtered,
        &[
            ("RawMessageDelivery", "true"),
            ("FilterPolicy", r#"{"kind":["keep"]}"#),
        ],
    )
    .await;
    let specifications = [
        (
            "amber",
            vec![
                ("kind", string("keep")),
                ("hue", string("amber-hue")),
                ("level", number("11")),
            ],
        ),
        (
            "slate",
            vec![("kind", string("drop")), ("hue", string("slate-hue"))],
        ),
        (
            "moss",
            vec![
                ("kind", string("keep")),
                ("hue", string("moss-hue")),
                ("level", number("33")),
                ("tone", string("moss-tone")),
            ],
        ),
        ("bare", vec![]),
    ];
    let entries: Vec<_> = specifications
        .into_iter()
        .map(|(label, attributes)| {
            let mut item = entry(&topic, label, label);
            item.request.subject = Some(format!("subject-{label}"));
            item.request.message_attributes = attributes
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect();
            item
        })
        .collect();
    let requests: HashMap<_, _> = entries
        .iter()
        .map(|item| (item.id.clone(), item.request.clone()))
        .collect();
    let result = rig.manager.publish_batch(topic, entries).await.unwrap();
    assert_eq!(successful_ids(&result), ["amber", "slate", "moss", "bare"]);
    let ids: HashMap<_, _> = result
        .into_iter()
        .map(|result| match result {
            PublishBatchResult::Successful { id, message_id } => (id, message_id.to_string()),
            PublishBatchResult::Failed { .. } => unreachable!(),
        })
        .collect();
    assert_eq!(ids.values().collect::<HashSet<_>>().len(), 4);
    assert_eq!(rig.pump(6).await, 6);
    let messages = rig.received(&control).await;
    assert_eq!(messages.len(), requests.len());
    let mut seen = HashSet::new();
    for message in messages {
        let body = published(&message.body);
        assert!(seen.insert(body.clone()));
        assert_envelope(&message, &requests[&body], &ids[&body]);
    }
    rig.assert_delivered_and_empty(&filtered, expected(&["amber", "moss"]))
        .await;
    assert_eq!(rig.pump(0).await, 0);
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_publish_one_byte_over_topic_maximum_message_size_rejected.py
/// AWS behavioral/sns__sqs/
/// check_publish_refused_over_a_lowered_topic_maximum_message_size_until_it_is_raised.
/// py
#[tokio::test]
async fn given_topic_size_limit_when_publish_exceeds_it_then_nothing_arrives_until_limit_is_raised()
{
    for limit in [1024, 2048] {
        let rig = Rig::new().await;
        let topic = rig
            .manager
            .create_topic_with(CreateTopicRequest {
                name: TopicName::new(unique("topic-limit")).unwrap(),
                attributes: HashMap::from([("MaximumMessageSize".to_owned(), limit.to_string())]),
                tags: Default::default(),
            })
            .await
            .unwrap()
            .topic_arn;
        let queue = rig.queue("topic-limit").await;
        rig.subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
            .await;
        assert_eq!(
            rig.topic_attributes(&topic).await.unwrap()["MaximumMessageSize"],
            limit.to_string()
        );
        let fits = "f".repeat(limit);
        let over = "o".repeat(limit + 1);
        rig.publish(&topic, &fits, vec![]).await.unwrap();
        assert_refused(
            &rig.publish(&topic, &over, vec![]).await.unwrap_err(),
            "InvalidParameter",
            "Invalid parameter: Message too long",
        );
        assert_eq!(rig.pump(1).await, 1);
        assert_eq!(rig.texts(&queue).await, [fits]);
        let attributes =
            HashMap::from([("blob".to_owned(), MessageAttribute::Binary(vec![0, 1, 255]))]);
        let mut accepted_bodies = HashSet::new();
        for bytes in [limit - 1, limit, limit + 1] {
            // Four name bytes, six type bytes and three binary bytes are
            // charged.
            let body_bytes = bytes - 13;
            let body = format!(
                "{}{}",
                "é".repeat(body_bytes / 2),
                "a".repeat(body_bytes % 2)
            );
            let result = rig
                .publish(&topic, &body, vec![("blob", attributes["blob"].clone())])
                .await;
            assert_eq!(result.is_ok(), bytes <= limit, "{bytes}");
            if bytes <= limit {
                accepted_bodies.insert(body);
            }
        }
        assert_eq!(rig.pump(2).await, 2);
        let received = rig.received(&queue).await;
        assert_eq!(received.len(), 2);
        for message in received {
            assert!(accepted_bodies.remove(&message.body));
            assert_raw_attributes(&message, &attributes);
        }
        assert!(accepted_bodies.is_empty());
        rig.manager
            .set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
                topic_arn: topic.clone(),
                attributes: HashMap::from([(
                    "MaximumMessageSize".to_owned(),
                    (limit * 2).to_string(),
                )]),
            })
            .await
            .unwrap();
        assert_eq!(
            rig.topic_attributes(&topic).await.unwrap()["MaximumMessageSize"],
            (limit * 2).to_string()
        );
        rig.publish(&topic, &over, vec![]).await.unwrap();
        assert_eq!(rig.pump(1).await, 1);
        assert_eq!(rig.texts(&queue).await, [over]);
        rig.store.finish().await;
    }
}

/// AWS behavioral/sns__sqs/
/// check_publish_batch_total_bounded_by_a_raised_topic_maximum_message_size_rejected.
/// py
#[tokio::test]
async fn given_raised_topic_limit_when_batch_total_crosses_boundary_then_request_is_refused_without_sibling_delivery()
 {
    for limit in [1024, 524288] {
        let rig = Rig::new().await;
        let topic = rig
            .manager
            .create_topic_with(CreateTopicRequest {
                name: TopicName::new(unique("batch-limit")).unwrap(),
                attributes: HashMap::from([("MaximumMessageSize".to_owned(), limit.to_string())]),
                tags: Default::default(),
            })
            .await
            .unwrap()
            .topic_arn;
        let queue = rig.queue("batch-limit").await;
        rig.subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
            .await;
        let sizes: &[usize] = if limit == 1024 {
            &[512, 512]
        } else {
            &[300000, 112144, 112144]
        };
        let fits: Vec<String> = sizes
            .iter()
            .zip(["a", "b", "c"])
            .map(|(bytes, marker)| marker.repeat(*bytes))
            .collect();
        let mut over = fits.clone();
        over.last_mut().unwrap().push('x');
        let entries = |bodies: &[String]| {
            bodies
                .iter()
                .enumerate()
                .map(|(i, body)| entry(&topic, &i.to_string(), body))
                .collect()
        };
        let error = rig
            .manager
            .publish_batch(topic.clone(), entries(&over))
            .await
            .unwrap_err();
        assert_refused(
            &error,
            "BatchRequestTooLong",
            "The length of all the messages put together is more than the limit.",
        );
        assert_eq!(rig.pump(0).await, 0);
        let receipt = rig
            .manager
            .publish_batch(topic.clone(), entries(&fits))
            .await
            .unwrap();
        let ids: Vec<String> = (0..fits.len()).map(|i| i.to_string()).collect();
        assert_eq!(successful_ids(&receipt), ids);
        assert_eq!(rig.pump(fits.len()).await, fits.len());
        let error = rig
            .manager
            .publish_batch(topic.clone(), entries(&over))
            .await
            .unwrap_err();
        assert_eq!(error.aws_query_error_type(), "BatchRequestTooLong");
        assert_eq!(rig.pump(0).await, 0);
        assert_eq!(rig.texts_set(&queue).await, fits.into_iter().collect());
        rig.store.finish().await;
    }
}

/// AWS behavioral/sns__sqs/
/// check_topic_raised_to_one_mib_delivers_a_large_payload_intact.py
#[tokio::test]
async fn given_one_mib_topic_when_large_body_is_published_then_queue_body_and_digest_are_preserved()
{
    let rig = Rig::new().await;
    let topic = rig
        .manager
        .create_topic_with(CreateTopicRequest {
            name: TopicName::new(unique("large-topic")).unwrap(),
            attributes: HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
            tags: Default::default(),
        })
        .await
        .unwrap()
        .topic_arn;
    assert_eq!(
        rig.topic_attributes(&topic).await.unwrap()["MaximumMessageSize"],
        "1048576"
    );
    let queue = rig.queue("large-topic").await;
    rig.subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
        .await;
    let mut body = "large-message-".repeat(60000);
    body.truncate(700 * 1024);
    rig.publish(&topic, &body, vec![]).await.unwrap();
    assert_eq!(rig.pump(1).await, 1);
    let received = rig.received(&queue).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].body, body);
    assert_eq!(received[0].md5_of_body, "895e70df84dc8c4036cfeb50840dca74");
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_sqs_subscriber_count_aggregates_across_topics_and_excludes_other_protocols.
/// py AWS behavioral/sns__sqs/
/// check_sqs_subscriber_count_via_list_subscriptions_by_topic_matches_the_account_listing.
/// py AWS behavioral/sns__sqs/
/// check_e2e_count_sns_topic_sqs_subscribers_lifecycle.py HTTPS substitutes for
/// the excluded Lambda subscription and CloudFormation provisioning.
#[tokio::test]
async fn given_two_topics_and_mixed_protocols_when_listed_then_account_and_topic_queue_counts_agree()
 {
    let rig = Rig::new().await;
    let a = rig.topic("aggregate-a").await;
    let b = rig.topic("aggregate-b").await;
    let mut expected = HashMap::new();
    let mut sinks = Vec::new();
    for topic in [&a, &a, &b] {
        let queue = rig.queue("aggregate-queue").await;
        let arn = rig.subscribe(topic, &queue, &[]).await;
        assert!(arn.as_str().starts_with(&format!("{topic}:")));
        expected.insert(arn.clone(), (topic.clone(), queue_arn(&queue.name)));
        sinks.push(queue);
    }
    rig.subscribe_pending(&a).await;
    let account = rig
        .manager
        .list_subscriptions(ListSubscriptionsRequest {
            topic_arn: None,
            next_token: None,
        })
        .await
        .unwrap();
    let mut actual = HashMap::new();
    for subscription in account.subscriptions {
        if subscription.protocol == SubscriptionProtocol::Queue
            && [&a, &b].contains(&&subscription.topic_arn)
        {
            actual.insert(
                subscription.subscription_arn,
                (subscription.topic_arn, subscription.endpoint),
            );
        }
    }
    assert_eq!(actual, expected);
    let mut by_topic = HashMap::new();
    for topic in [&a, &b] {
        let page = rig
            .manager
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.clone()),
                next_token: None,
            })
            .await
            .unwrap();
        for subscription in page
            .subscriptions
            .into_iter()
            .filter(|subscription| subscription.protocol == SubscriptionProtocol::Queue)
        {
            by_topic.insert(
                subscription.subscription_arn,
                (subscription.topic_arn, subscription.endpoint),
            );
        }
    }
    assert_eq!(by_topic, expected);
    assert_eq!(actual.values().filter(|(topic, _)| topic == &a).count(), 2);
    assert_eq!(actual.values().filter(|(topic, _)| topic == &b).count(), 1);
    for topic in [&a, &b] {
        rig.publish(topic, "aggregate-delivery", vec![])
            .await
            .unwrap();
    }
    // The pending HTTPS confirmation is also settled by the normal runner.
    rig.pump(3).await;
    for sink in sinks {
        assert_eq!(rig.texts(&sink).await, ["aggregate-delivery"]);
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_topic_confirmed_counter_keeps_counting_a_deleted_queues_subscription.
/// py
#[tokio::test]
async fn given_subscribed_queue_when_deleted_then_subscription_and_confirmed_counter_survive_until_unsubscribe()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("deleted-queue-count").await;
    let mut subscriptions = Vec::new();
    let mut queues = Vec::new();
    for _ in 0..3 {
        let queue = rig.queue("deleted-queue-count").await;
        subscriptions.push(rig.subscribe(&topic, &queue, &[]).await);
        queues.push(queue);
    }
    assert_eq!(counters(&rig, &topic).await.0, "3");
    rig.manager
        .unsubscribe(subscriptions[2].clone())
        .await
        .unwrap();
    assert_eq!(counters(&rig, &topic).await.0, "2");
    rig.store
        .queue_operations
        .delete_queue(&queues[1].url)
        .await
        .unwrap();
    for _ in 0..3 {
        assert_eq!(counters(&rig, &topic).await.0, "2");
        rig.store.advance_time(Duration::from_secs(5));
    }
    let attrs = rig
        .subscription_attributes(&subscriptions[1])
        .await
        .unwrap();
    assert_eq!(attrs["Endpoint"], queue_arn(&queues[1].name));
    assert_eq!(attrs["PendingConfirmation"], "false");
    rig.manager
        .unsubscribe(subscriptions[1].clone())
        .await
        .unwrap();
    assert_eq!(counters(&rig, &topic).await.0, "1");
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_sns_filter_policy_message_body_scope_suppresses_non_matching.py
/// AWS behavioral/sns__sqs/
/// check_sns_filter_policy_scope_is_orthogonal_and_message_body_matches_nested_keys.
/// py
/// Also: check_filter_policy_scope_switch_on_a_live_subscription_reroutes_delivery.py.
#[tokio::test]
async fn given_attribute_and_body_scopes_when_policy_is_replaced_then_sources_stay_disjoint_and_nested_bounds_hold()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("scope-disjoint").await;
    let control = rig.queue("scope-control").await;
    let attribute = rig.queue("scope-attribute").await;
    let body = rig.queue("scope-body").await;
    rig.subscribe(&topic, &control, &[("RawMessageDelivery", "true")])
        .await;
    let mut subscriptions = Vec::new();
    for (queue, scope) in [(&attribute, "MessageAttributes"), (&body, "MessageBody")] {
        let sub = rig
            .subscribe(
                &topic,
                queue,
                &[
                    ("RawMessageDelivery", "true"),
                    ("FilterPolicy", r#"{"kind":["wanted"]}"#),
                    ("FilterPolicyScope", scope),
                ],
            )
            .await;
        assert_eq!(
            rig.subscription_attributes(&sub).await.unwrap()["FilterPolicyScope"],
            scope
        );
        subscriptions.push(sub);
    }
    let attribute_only = r#"{"kind":"unwanted","marker":"attribute"}"#;
    let body_only = r#"{"kind":"wanted","marker":"body"}"#;
    rig.publish(&topic, attribute_only, vec![("kind", string("wanted"))])
        .await
        .unwrap();
    rig.publish(&topic, body_only, vec![]).await.unwrap();
    assert_eq!(rig.pump(4).await, 4);
    assert_eq!(
        rig.texts_set(&control).await,
        expected(&[attribute_only, body_only])
    );
    assert_eq!(rig.texts(&attribute).await, [attribute_only]);
    assert_eq!(rig.texts(&body).await, [body_only]);
    rig.set_subscription(&subscriptions[0], "FilterPolicyScope", "MessageBody")
        .await;
    let attributes = rig
        .subscription_attributes(&subscriptions[0])
        .await
        .unwrap();
    assert_eq!(attributes["FilterPolicyScope"], "MessageBody");
    assert_eq!(
        json_of(&attributes["FilterPolicy"]),
        json!({"kind":["wanted"]})
    );
    rig.publish(&topic, attribute_only, vec![("kind", string("wanted"))])
        .await
        .unwrap();
    rig.publish(&topic, body_only, vec![("kind", string("other"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(4).await, 4);
    assert_eq!(
        rig.texts_set(&control).await,
        expected(&[attribute_only, body_only])
    );
    for queue in [&attribute, &body] {
        assert_eq!(rig.texts(queue).await, [body_only]);
    }
    assert_eq!(rig.pump(0).await, 0);
    rig.set_subscription(
        &subscriptions[1],
        "FilterPolicy",
        r#"{"order":{"total":[{"numeric":[">",100]}]}}"#,
    )
    .await;
    assert_eq!(
        rig.subscription_attributes(&subscriptions[1])
            .await
            .unwrap()["FilterPolicyScope"],
        "MessageBody"
    );
    let boundary = r#"{"order":{"total":100}}"#;
    let above = r#"{"order":{"total":150}}"#;
    rig.publish(&topic, boundary, vec![]).await.unwrap();
    rig.publish(&topic, above, vec![]).await.unwrap();
    assert_eq!(rig.pump(3).await, 3);
    assert_eq!(rig.texts_set(&control).await, expected(&[boundary, above]));
    assert_eq!(rig.texts(&body).await, [above]);
    assert!(rig.texts(&attribute).await.is_empty());
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_resubscribing_with_different_attributes_rejected_and_the_original_is_unchanged.
/// py
#[tokio::test]
async fn given_raw_subscription_when_conflicting_resubscribe_is_refused_then_original_still_delivers_raw()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("resubscribe-refusal").await;
    let queue = rig.queue("resubscribe-refusal").await;
    let original = rig
        .subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
        .await;
    let error = rig
        .subscribe_to(
            &topic,
            SubscriptionProtocol::Queue,
            queue_arn(&queue.name),
            &[("RawMessageDelivery", "false")],
        )
        .await
        .unwrap_err();
    assert_refused(
        &error,
        "InvalidParameter",
        "Invalid parameter: Attributes Reason: Subscription already exists with different \
         attributes",
    );
    assert_eq!(
        rig.subscription_attributes(&original).await.unwrap()["RawMessageDelivery"],
        "true"
    );
    rig.publish(&topic, "still-raw-after-the-rejected-call", vec![])
        .await
        .unwrap();
    assert_eq!(rig.pump(1).await, 1);
    assert_eq!(
        rig.received(&queue).await[0].body,
        "still-raw-after-the-rejected-call"
    );
    assert_eq!(
        rig.subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
            .await,
        original
    );
    assert_eq!(rig.subscribe(&topic, &queue, &[]).await, original);
    assert_eq!(rig.listed(&topic).await.len(), 1);
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_sns_to_sqs_envelope_carries_the_subject_and_typed_message_attributes.
/// py AWS behavioral/sns__sqs/
/// check_sqs_envelope_raw_bytes_are_pretty_printed_in_canonical_key_order.py
/// AWS-generated signatures/certificates are excluded; the configured signer
/// contract is retained.
#[tokio::test]
async fn given_bare_and_typed_notifications_when_delivered_then_envelope_fields_bytes_and_attribute_placement_match()
 {
    let mut rig = Rig::new().await;
    rig.manager = PubsubManager::builder()
        .provider(rig.store.pubsub_provider.clone())
        .queue_wake(rig._queues.wake_handle())
        .delivery_config(pubsub::PubsubDeliveryConfig {
            unsubscribe_url_base: Some("https://pubsub.example.test/".to_owned()),
            ..Default::default()
        })
        .build()
        .unwrap();
    let topic = rig.topic("envelope-bytes").await;
    let queue = rig.queue("envelope-bytes").await;
    let subscription = rig.subscribe(&topic, &queue, &[]).await;
    let bare = rig.publish(&topic, "bare", vec![]).await.unwrap();
    let full = rig
        .manager
        .publish(PublishRequest {
            topic_arn: topic.clone(),
            message: "full".to_owned(),
            subject: Some("layout subject".to_owned()),
            message_group_id: None,
            message_attributes: HashMap::from([
                ("tenant".to_owned(), string("Example Corp")),
                ("qty".to_owned(), number("7.25")),
                ("blob".to_owned(), MessageAttribute::Binary(vec![0, 1, 254])),
            ]),
        })
        .await
        .unwrap()
        .message_id
        .to_string();
    assert!(
        rig.received(&queue).await.is_empty(),
        "publish delivered before processing due deliveries"
    );
    assert_eq!(rig.pump(2).await, 2);
    let received = rig.received(&queue).await;
    assert_eq!(received.len(), 2);
    for message in received {
        let doc = json_of(&message.body);
        let is_full = doc["Message"] == "full";
        assert_eq!(doc["Type"], "Notification");
        assert_eq!(doc["TopicArn"], topic.as_str());
        assert_eq!(
            doc["MessageId"].as_str(),
            Some(if is_full {
                full.as_str()
            } else {
                bare.as_str()
            })
        );
        assert_eq!(doc["SignatureVersion"], "1");
        assert_eq!(
            doc["UnsubscribeURL"],
            format!(
                "https://pubsub.example.test/?Action=Unsubscribe&SubscriptionArn={subscription}"
            )
        );
        let timestamp = doc["Timestamp"].as_str().unwrap();
        assert_eq!(timestamp.len(), 24);
        assert_eq!(timestamp.as_bytes()[19], b'.');
        assert!(timestamp.as_bytes()[20..23].iter().all(u8::is_ascii_digit));
        assert!(timestamp.ends_with('Z'));
        let mut keys = vec!["Type", "MessageId", "TopicArn"];
        if is_full {
            keys.push("Subject");
            assert_eq!(doc["Subject"], "layout subject");
        }
        keys.extend([
            "Message",
            "Timestamp",
            "SignatureVersion",
            "Signature",
            "SigningCertURL",
            "UnsubscribeURL",
        ]);
        let mut lines: Vec<String> = keys
            .into_iter()
            .map(|key| {
                format!(
                    "  \"{key}\" : {}",
                    serde_json::to_string(&doc[key]).unwrap()
                )
            })
            .collect();
        if is_full {
            assert_eq!(
                doc["MessageAttributes"],
                json!({"tenant":{"Type":"String","Value":"Example Corp"},"qty":{"Type":"Number","Value":"7.25"},"blob":{"Type":"Binary","Value":"AAH+"}})
            );
            let attributes: Vec<String> = doc["MessageAttributes"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| {
                    format!(
                        "    {} : {}",
                        serde_json::to_string(name).unwrap(),
                        serde_json::to_string(value).unwrap()
                    )
                })
                .collect();
            lines.push(format!(
                "  \"MessageAttributes\" : {{\n{}\n  }}",
                attributes.join(",\n")
            ));
        }
        assert_eq!(message.body, format!("{{\n{}\n}}", lines.join(",\n")));
        assert!(
            message
                .message_attributes
                .as_ref()
                .is_none_or(HashMap::is_empty)
        );
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_sqs_subscription_attributes_round_trip_defaults_and_omit_undeclared_policies.
/// py ConfirmationWasAuthenticated is excluded: Aux does not manufacture an AWS
/// authentication claim.
#[tokio::test]
async fn given_redrive_at_subscribe_when_attributes_are_read_then_identity_defaults_and_declared_policy_are_preserved()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("sub-defaults").await;
    let queue = rig.queue("sub-defaults").await;
    let dlq = rig.queue("sub-defaults-dlq").await;
    let policy = json!({"deadLetterTargetArn":queue_arn(&dlq.name)}).to_string();
    let subscription = rig
        .subscribe(&topic, &queue, &[("RedrivePolicy", &policy)])
        .await;
    let attributes = rig.subscription_attributes(&subscription).await.unwrap();
    assert_eq!(attributes["SubscriptionArn"], subscription.as_str());
    assert_eq!(attributes["TopicArn"], topic.as_str());
    assert_eq!(attributes["Protocol"], "sqs");
    assert_eq!(attributes["Endpoint"], queue_arn(&queue.name));
    assert_eq!(attributes["Owner"], "000000000000");
    assert_eq!(attributes["PendingConfirmation"], "false");
    assert_eq!(attributes["RawMessageDelivery"], "false");
    assert_eq!(json_of(&attributes["RedrivePolicy"]), json_of(&policy));
    for omitted in ["FilterPolicy", "FilterPolicyScope", "DeliveryPolicy"] {
        assert!(!attributes.contains_key(omitted), "{omitted}");
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/check_api_subscribe_leaves_queue_policy_unchanged.py
/// AWS behavioral/sns__sqs/
/// check_queue_with_one_policy_statement_per_topic_receives_from_each_topic.py
/// AWS behavioral/sns__sqs/
/// check_sqs_subscriber_without_a_queue_policy_is_counted_but_delivery_blocked.
/// py AWS behavioral/sns__sqs/
/// check_sns_sqs_queue_policy_deny_suppresses_delivery.py Resource-policy
/// enforcement is excluded; metadata immutability, subscriber counting and
/// ordinary delivery remain part of the standard-service subset.
#[tokio::test]
async fn given_stored_queue_policy_when_two_topics_subscribe_and_deliver_then_policy_metadata_is_unchanged()
 {
    let rig = Rig::new().await;
    let a = rig.topic("policy-a").await;
    let b = rig.topic("policy-b").await;
    let queue = rig.queue("policy-metadata").await;
    let policy = json!({"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"sqs:*","Resource":queue_arn(&queue.name)},
        {"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":queue_arn(&queue.name),"Condition":{"ArnEquals":{"aws:SourceArn":a.as_str()}}},
        {"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":queue_arn(&queue.name),"Condition":{"ArnEquals":{"aws:SourceArn":b.as_str()}}},
    ]}).to_string();
    rig.store
        .queue_operations
        .set_queue_attributes(
            &queue.url,
            HashMap::from([("Policy".to_owned(), policy.clone())]),
        )
        .await
        .unwrap();
    for topic in [&a, &b] {
        let subscription = rig
            .subscribe(topic, &queue, &[("RawMessageDelivery", "true")])
            .await;
        let attrs = rig.subscription_attributes(&subscription).await.unwrap();
        assert_eq!(attrs["PendingConfirmation"], "false");
        assert_eq!(attrs["Endpoint"], queue_arn(&queue.name));
        assert_eq!(rig.listed(topic).await.len(), 1);
        assert_eq!(
            rig.store
                .queue_operations
                .get_queue(&queue.url)
                .await
                .unwrap()
                .unwrap()
                .attributes["Policy"],
            policy
        );
    }
    rig.publish(&a, "from-a", vec![]).await.unwrap();
    rig.publish(&b, "from-b", vec![]).await.unwrap();
    assert_eq!(rig.pump(2).await, 2);
    assert_eq!(rig.texts_set(&queue).await, expected(&["from-a", "from-b"]));
    assert_eq!(
        rig.store
            .queue_operations
            .get_queue(&queue.url)
            .await
            .unwrap()
            .unwrap()
            .attributes["Policy"],
        policy
    );
    rig.store.finish().await;
}

/// AWS behavioral/sns__sqs/
/// check_sqs_subscriber_count_is_region_scoped_a_cross_region_subscription_lists_only_in_the_topics_region.
/// py Cross-region delivery is excluded; each regional store's listing and
/// foreign queue non-aliasing are retained on two real store instances.
#[tokio::test]
async fn given_two_regional_stores_when_subscriptions_are_listed_then_each_lists_only_its_topic_and_foreign_queues_do_not_alias()
 {
    let here = Rig::new().await;
    let mut there = Rig::new().await;
    there.manager = PubsubManager::builder()
        .provider(there.store.pubsub_provider.clone())
        .queue_wake(there._queues.wake_handle())
        .messaging_identity(storage_types::MessagingIdentity {
            region: "us-west-2".to_owned(),
            ..Default::default()
        })
        .build()
        .unwrap();
    let here_topic = here.topic("regional-topic").await;
    let there_topic = there.topic("regional-topic").await;
    let here_queue = here.queue("regional-queue").await;
    let there_url = queue(&there.store, &here_queue.name, &[]).await;
    let there_queue = Queue {
        name: here_queue.name.clone(),
        url: there_url,
    };
    let here_sub = here.subscribe(&here_topic, &here_queue, &[]).await;
    let there_endpoint = queue_arn(&here_queue.name);
    let there_sub = there
        .subscribe_to(
            &there_topic,
            SubscriptionProtocol::Queue,
            there_endpoint.clone(),
            &[],
        )
        .await
        .unwrap();
    assert!(there_sub.starts_with("arn:aws:sns:us-west-2:"));
    for (rig, expected) in [(&here, here_sub.to_string()), (&there, there_sub)] {
        let listed = rig
            .manager
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: None,
                next_token: None,
            })
            .await
            .unwrap();
        assert_eq!(listed.subscriptions.len(), 1);
        assert_eq!(listed.subscriptions[0].subscription_arn.as_str(), expected);
    }
    assert_eq!(there.listed(&there_topic).await[0].1, there_endpoint);
    there
        .publish(&there_topic, "foreign-endpoint", vec![])
        .await
        .unwrap();
    assert_eq!(there.pump(1).await, 1);
    assert!(there.received(&there_queue).await.is_empty());
    assert!(here.received(&here_queue).await.is_empty());
    assert_eq!(here.listed(&here_topic).await.len(), 1);
    here.store.finish().await;
    there.store.finish().await;
}

/// AWS behavioral/sns/
/// check_raw_delivery_normalises_number_attributes_the_envelope_carries_verbatim.
/// py AWS behavioral/sns/
/// check_raw_delivery_to_sqs_drops_a_message_with_more_than_ten_attributes.py
/// AWS behavioral/sns/check_unsubscribe_stops_delivery.py
/// AWS behavioral/sns/
/// check_unsubscribe_stops_delivery_and_attribute_lookup_is_rejected.py
#[tokio::test]
async fn given_raw_and_enveloped_subscribers_when_numbers_limits_and_unsubscribe_are_exercised_then_only_admitted_deliveries_arrive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("raw-number-admission").await;
    let raw = rig.queue("raw-number-admission").await;
    let envelope = rig.queue("envelope-number-admission").await;
    let raw_sub = rig
        .subscribe(&topic, &raw, &[("RawMessageDelivery", "true")])
        .await;
    rig.subscribe(&topic, &envelope, &[]).await;
    let values = [("+5", "5"), (".5", "0.5"), ("1.", "1"), ("1.500", "1.5")];
    let mut ids = HashMap::new();
    for (original, _) in values {
        ids.insert(
            original,
            rig.publish(&topic, original, vec![("n", number(original))])
                .await
                .unwrap(),
        );
    }
    assert_eq!(rig.pump(8).await, 8);
    let raw_messages = rig.drain(&raw).await;
    let envelopes = rig.drain(&envelope).await;
    assert_eq!((raw_messages.len(), envelopes.len()), (4, 4));
    for (original, canonical) in values {
        let message = raw_messages
            .iter()
            .find(|message| message.body == original)
            .unwrap();
        assert_raw_attributes(
            message,
            &HashMap::from([("n".to_owned(), number(canonical))]),
        );
        let request = PublishRequest {
            message_attributes: HashMap::from([("n".to_owned(), number(original))]),
            ..entry(&topic, "", original).request
        };
        let message = envelopes
            .iter()
            .find(|message| published(&message.body) == original)
            .unwrap();
        assert_envelope(message, &request, &ids[original]);
    }
    // A raw endpoint drops eleven attributes without affecting its enveloped
    // sibling. Repairing the count to ten allows both formats.
    for count in [11, 10] {
        let body = count.to_string();
        let attributes: HashMap<_, _> = (0..count)
            .map(|index| (format!("a{index:02}"), string("v")))
            .collect();
        let request = PublishRequest {
            message_attributes: attributes.clone(),
            ..entry(&topic, "", &body).request
        };
        let receipt = rig.manager.publish(request.clone()).await.unwrap();
        assert_eq!(rig.pump(2).await, 2);
        let raw_messages = rig.drain(&raw).await;
        assert_eq!(raw_messages.len(), usize::from(count == 10));
        if let Some(message) = raw_messages.first() {
            assert_eq!(message.body, body);
            assert_raw_attributes(message, &attributes);
        }
        let messages = rig.drain(&envelope).await;
        assert_eq!(messages.len(), 1);
        assert_envelope(&messages[0], &request, receipt.message_id.as_str());
    }
    rig.manager.unsubscribe(raw_sub.clone()).await.unwrap();
    assert_refused(
        &rig.subscription_attributes(&raw_sub).await.unwrap_err(),
        "NotFound",
        "Subscription does not exist",
    );
    assert_eq!(rig.listed(&topic).await.len(), 1);
    for marker in ["after-0", "after-1", "after-2"] {
        rig.publish(&topic, marker, vec![]).await.unwrap();
    }
    assert_eq!(rig.pump(3).await, 3);
    let mut remaining = rig.texts(&envelope).await;
    remaining.sort_unstable();
    assert_eq!(remaining, ["after-0", "after-1", "after-2"]);
    rig.assert_delivered_and_empty(&raw, HashSet::new()).await;
    rig.store.finish().await;
}

/// AWS behavioral/sns: numeric boundary repair and exists/anything-but polarity
/// repair.
#[tokio::test]
async fn given_numeric_and_presence_filters_when_the_boundary_or_polarity_changes_then_previously_withheld_values_arrive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("filter-repair").await;
    let control = rig.queue("filter-repair-control").await;
    let numeric = rig.queue("filter-repair-numeric").await;
    let exists = rig.queue("filter-repair-exists").await;
    let other = rig.queue("filter-repair-other").await;
    rig.subscribe(&topic, &control, &[("RawMessageDelivery", "true")])
        .await;
    let numeric_sub = rig
        .subscribe(
            &topic,
            &numeric,
            &[
                ("RawMessageDelivery", "true"),
                ("FilterPolicy", r#"{"price":[{"numeric":[">",100]}]}"#),
            ],
        )
        .await;
    let exists_sub = rig
        .subscribe(
            &topic,
            &exists,
            &[
                ("RawMessageDelivery", "true"),
                ("FilterPolicy", r#"{"coupon":[{"exists":false}]}"#),
            ],
        )
        .await;
    rig.subscribe(
        &topic,
        &other,
        &[
            ("RawMessageDelivery", "true"),
            (
                "FilterPolicy",
                r#"{"channel":[{"anything-but":["fax","pager"]}]}"#,
            ),
        ],
    )
    .await;
    for (body, price, channel, coupon) in [
        ("boundary", "100", "sms", false),
        ("above", "101", "sms", true),
        ("fax-no-coupon", "0", "fax", false),
        ("fax-coupon", "0", "fax", true),
    ] {
        let mut attributes = vec![
            ("price", MessageAttribute::Number(price.to_owned())),
            ("channel", string(channel)),
        ];
        if coupon {
            attributes.push(("coupon", string("SAVE10")));
        }
        rig.publish(&topic, body, attributes).await.unwrap();
    }
    assert_eq!(rig.pump(9).await, 9);
    for (queue, expected) in [
        (
            &control,
            vec!["boundary", "above", "fax-no-coupon", "fax-coupon"],
        ),
        (&numeric, vec!["above"]),
        (&exists, vec!["boundary", "fax-no-coupon"]),
        (&other, vec!["boundary", "above"]),
    ] {
        rig.assert_delivered_and_empty(queue, expected.into_iter().map(str::to_owned).collect())
            .await;
    }
    rig.set_subscription(
        &numeric_sub,
        "FilterPolicy",
        r#"{"price":[{"numeric":[">=",100]}]}"#,
    )
    .await;
    rig.set_subscription(
        &exists_sub,
        "FilterPolicy",
        r#"{"coupon":[{"exists":true}]}"#,
    )
    .await;
    rig.publish(
        &topic,
        "repaired",
        vec![
            ("price", MessageAttribute::Number("100".to_owned())),
            ("channel", string("sms")),
            ("coupon", string("SAVE10")),
        ],
    )
    .await
    .unwrap();
    assert_eq!(rig.pump(4).await, 4);
    for queue in [&control, &numeric, &exists, &other] {
        let received = rig.received(queue).await;
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].body, "repaired");
    }
    assert_eq!(
        json_of(&rig.subscription_attributes(&numeric_sub).await.unwrap()["FilterPolicy"]),
        json!({"price":[{"numeric":[">=",100]}]})
    );
    assert_eq!(
        json_of(&rig.subscription_attributes(&exists_sub).await.unwrap()["FilterPolicy"]),
        json!({"coupon":[{"exists":true}]})
    );
    rig.store.finish().await;
}

/// AWS behavioral/sns/check_filter_policy_over_150_value_combinations_rejected.
/// py
#[tokio::test]
async fn given_150_combination_policy_when_175_combinations_are_refused_then_prior_policy_and_subscription_list_survive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("filter-combinations").await;
    let queue = rig.queue("filter-combinations").await;
    let second = rig.queue("filter-combinations-second").await;
    let policy = |count: usize| {
        json!({"a":["a0","a1","a2","a3","a4"],"b":["b0","b1","b2","b3","b4"],"c":(0..count).map(|index|format!("c{index}")).collect::<Vec<_>>()}).to_string()
    };
    let at_limit = policy(6);
    let over = policy(7);
    let subscription = rig
        .subscribe(&topic, &queue, &[("FilterPolicy", r#"{"a":["a0","a1"]}"#)])
        .await;
    rig.set_subscription(&subscription, "FilterPolicy", &at_limit)
        .await;
    assert_refused(
        &rig.try_set_subscription(&subscription, "FilterPolicy", &over)
            .await
            .unwrap_err(),
        "InvalidParameter",
        "Invalid parameter: FilterPolicy: Filter policy is too complex",
    );
    assert_eq!(
        json_of(&rig.subscription_attributes(&subscription).await.unwrap()["FilterPolicy"]),
        json_of(&at_limit)
    );
    assert_refused(
        &rig.subscribe_to(
            &topic,
            SubscriptionProtocol::Queue,
            queue_arn(&second.name),
            &[("FilterPolicy", &over)],
        )
        .await
        .unwrap_err(),
        "InvalidParameter",
        "Invalid parameter: Attributes Reason: FilterPolicy: Filter policy is too complex",
    );
    assert_eq!(rig.listed(&topic).await.len(), 1);
    let accepted = rig
        .subscribe(&topic, &second, &[("FilterPolicy", &at_limit)])
        .await;
    assert_eq!(
        json_of(&rig.subscription_attributes(&accepted).await.unwrap()["FilterPolicy"]),
        json_of(&at_limit)
    );
    rig.store.finish().await;
}

/// AWS behavioral/sns/
/// check_string_array_message_attribute_matches_a_member_and_binary_is_ignored.
/// py
#[tokio::test]
async fn given_array_and_binary_attributes_when_filtered_then_only_array_members_match_and_original_types_survive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("array-binary").await;
    let control = rig.queue("array-binary-control").await;
    let filtered = rig.queue("array-binary-filtered").await;
    rig.subscribe(&topic, &control, &[]).await;
    let subscription = rig
        .subscribe(
            &topic,
            &filtered,
            &[("FilterPolicy", r#"{"tags":["billing"]}"#)],
        )
        .await;
    let matching = r#"["billing","audit"]"#;
    let missing = r#"["shipping","audit"]"#;
    for (body, attribute) in [
        ("member", MessageAttribute::StringArray(matching.to_owned())),
        ("missing", MessageAttribute::StringArray(missing.to_owned())),
        (
            "binary",
            MessageAttribute::Binary(matching.as_bytes().to_vec()),
        ),
    ] {
        rig.publish(&topic, body, vec![("tags", attribute)])
            .await
            .unwrap();
    }
    assert_eq!(rig.pump(4).await, 4);
    let received = rig.received(&control).await;
    assert_eq!(received.len(), 3);
    let envelopes: HashMap<String, Value> = received
        .iter()
        .map(|message| {
            let body = json_of(&message.body);
            (body["Message"].as_str().unwrap().to_owned(), body)
        })
        .collect();
    assert_eq!(
        envelopes["member"]["MessageAttributes"]["tags"]["Type"],
        "String.Array"
    );
    assert_eq!(
        json_of(
            envelopes["member"]["MessageAttributes"]["tags"]["Value"]
                .as_str()
                .unwrap()
        ),
        json_of(matching)
    );
    assert_eq!(
        envelopes["binary"]["MessageAttributes"]["tags"]["Type"],
        "Binary"
    );
    assert_eq!(
        STANDARD
            .decode(
                envelopes["binary"]["MessageAttributes"]["tags"]["Value"]
                    .as_str()
                    .unwrap()
            )
            .unwrap(),
        matching.as_bytes()
    );
    let received = rig.received(&filtered).await;
    assert_eq!(received.len(), 1);
    assert_eq!(json_of(&received[0].body)["Message"], "member");
    assert_eq!(rig.pump(0).await, 0);
    assert!(rig.received(&filtered).await.is_empty());
    let (_, counts) = rig
        .store
        .queue_operations
        .get_queue_with_message_counts(&filtered.url)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(counts.visible, 0);
    rig.set_subscription(&subscription, "FilterPolicy", r#"{"tags":["shipping"]}"#)
        .await;
    rig.publish(
        &topic,
        "repaired",
        vec![("tags", MessageAttribute::StringArray(missing.to_owned()))],
    )
    .await
    .unwrap();
    assert_eq!(rig.pump(2).await, 2);
    let received = rig.received(&filtered).await;
    assert_eq!(received.len(), 1);
    assert_eq!(json_of(&received[0].body)["Message"], "repaired");
    rig.store.finish().await;
}

/// AWS behavioral/sns/
/// check_publish_batch_refused_entries_follow_their_ids_and_are_never_delivered.
/// py
#[tokio::test]
async fn given_out_of_order_batch_ids_when_entries_fail_then_errors_keep_ids_and_only_accepted_or_repaired_bodies_arrive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("batch-error-ids").await;
    let queue = rig.queue("batch-error-ids").await;
    rig.subscribe(&topic, &queue, &[]).await;
    let mut long = entry(&topic, "mike-subject", "long-subject");
    long.request.subject = Some("s".repeat(101));
    let mut malformed = entry(&topic, "bravo-structure", "not a JSON object");
    malformed.message_structure = Some("json".to_owned());
    let mut repaired_long = entry(&topic, "mike-subject", "long-subject");
    repaired_long.request.subject = Some("s".repeat(100));
    let mut repaired_json = entry(&topic, "bravo-structure", r#"{"default":"bravo-default"}"#);
    repaired_json.message_structure = Some("json".to_owned());
    for (entries, accepted, rejected) in [
        (
            vec![
                entry(&topic, "zulu-blank", ""),
                entry(&topic, "alpha-kept", "alpha"),
                long,
                entry(&topic, "kilo-kept", "kilo"),
                malformed,
                entry(&topic, "yankee-kept", "yankee"),
            ],
            vec![
                ("alpha-kept", "alpha"),
                ("kilo-kept", "kilo"),
                ("yankee-kept", "yankee"),
            ],
            vec![
                ("zulu-blank", "Invalid parameter: Empty message"),
                ("mike-subject", "Invalid parameter: Subject"),
                (
                    "bravo-structure",
                    "Invalid parameter: Message Structure - JSON message body failed to parse",
                ),
            ],
        ),
        (
            vec![
                entry(&topic, "zulu-blank", "zulu-body"),
                repaired_long,
                repaired_json,
            ],
            vec![
                ("zulu-blank", "zulu-body"),
                ("mike-subject", "long-subject"),
                ("bravo-structure", "bravo-default"),
            ],
            vec![],
        ),
    ] {
        let results = rig
            .manager
            .publish_batch(topic.clone(), entries)
            .await
            .unwrap();
        let success_order: Vec<&str> = results
            .iter()
            .filter_map(|result| match result {
                PublishBatchResult::Successful { id, .. } => Some(id.as_str()),
                PublishBatchResult::Failed { .. } => None,
            })
            .collect();
        assert_eq!(
            success_order,
            accepted.iter().map(|(id, _)| *id).collect::<Vec<_>>()
        );
        let mut rejected: HashMap<_, _> = rejected.into_iter().collect();
        let mut ids = HashMap::new();
        for result in results {
            match result {
                PublishBatchResult::Successful { id, message_id } => {
                    assert!(ids.insert(id, message_id.to_string()).is_none());
                }
                PublishBatchResult::Failed { id, error } => {
                    let expected = rejected
                        .remove(id.as_str())
                        .expect("expected rejected entry");
                    assert_refused(&error, "InvalidParameter", expected);
                }
            }
        }
        assert!(rejected.is_empty());
        assert_eq!(ids.len(), 3);
        assert_eq!(ids.values().collect::<HashSet<_>>().len(), 3);
        assert_eq!(rig.pump(3).await, 3);
        let received = rig.received(&queue).await;
        assert_eq!(received.len(), 3);
        let delivered: HashMap<String, String> = received
            .iter()
            .map(|message| {
                let body = json_of(&message.body);
                (
                    body["Message"].as_str().unwrap().to_owned(),
                    body["MessageId"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        let expected: HashMap<_, _> = accepted
            .into_iter()
            .map(|(id, body)| (body.to_owned(), ids[id].clone()))
            .collect();
        assert_eq!(delivered, expected);
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns: exact 256 KiB body and attribute-name/type/value
/// accounting, excluding Subject.
#[tokio::test]
async fn given_default_size_limit_when_body_and_attribute_bytes_reach_it_then_exact_bodies_arrive_and_subject_is_free()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("exact-size").await;
    assert!(
        !rig.topic_attributes(&topic)
            .await
            .unwrap()
            .contains_key("MaximumMessageSize")
    );
    let queue = rig.queue("exact-size").await;
    rig.subscribe(&topic, &queue, &[("RawMessageDelivery", "true")])
        .await;
    let mut expected_messages = HashMap::new();
    for (marker, name, attribute) in [
        ("p", Some("n"), Some(string("vvvvvvvvvv"))),
        ("q", Some("abc"), Some(number("12345"))),
        ("b", None, None),
    ] {
        let charged = name.map_or(0, str::len)
            + attribute.as_ref().map_or(0, |value| {
                value.data_type().len() + value.wire_value().len()
            });
        let attributes: HashMap<_, _> = name
            .zip(attribute)
            .map(|(name, value)| (name.to_owned(), value))
            .into_iter()
            .collect();
        let body = marker.repeat(262144 - charged);
        let request = PublishRequest {
            topic_arn: topic.clone(),
            message_group_id: None,
            message: format!("{body}{marker}"),
            subject: None,
            message_attributes: attributes.clone(),
        };
        assert_refused(
            &rig.manager.publish(request.clone()).await.unwrap_err(),
            "InvalidParameter",
            "Invalid parameter: Message too long",
        );
        rig.manager
            .publish(PublishRequest {
                message: body.clone(),
                ..request
            })
            .await
            .unwrap();
        expected_messages.insert(marker.to_owned(), (body, attributes));
    }
    let subject_body = "s".repeat(262144);
    rig.manager
        .publish(PublishRequest {
            topic_arn: topic,
            message_group_id: None,
            message: subject_body.clone(),
            subject: Some("t".repeat(100)),
            message_attributes: HashMap::new(),
        })
        .await
        .unwrap();
    expected_messages.insert("s".to_owned(), (subject_body, HashMap::new()));
    assert_eq!(rig.pump(4).await, 4);
    let received = rig.received(&queue).await;
    assert_eq!(received.len(), 4);
    for message in received {
        let (body, attributes) = expected_messages
            .remove(message.body.get(..1).unwrap())
            .unwrap();
        assert_eq!(message.body, body);
        assert_raw_attributes(&message, &attributes);
    }
    assert!(expected_messages.is_empty());
    assert_eq!(rig.pump(0).await, 0);
    assert!(rig.received(&queue).await.is_empty());
    rig.store.finish().await;
}

/// AWS behavioral/sns: structured JSON admission, protocol selection and
/// default fallback in both SQS formats.
#[tokio::test]
async fn given_json_structured_messages_when_published_then_each_sqs_format_receives_only_selected_branch()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("json-selection").await;
    let raw = rig.queue("json-selection-raw").await;
    let envelope = rig.queue("json-selection-envelope").await;
    rig.subscribe(&topic, &raw, &[("RawMessageDelivery", "true")])
        .await;
    rig.subscribe(&topic, &envelope, &[]).await;
    for (message, error) in [
        (
            r#"{"email":"only-email"}"#,
            "Invalid parameter: Message Structure - No default entry in JSON message body",
        ),
        (
            "not-json-at-all",
            "Invalid parameter: Message Structure - JSON message body failed to parse",
        ),
    ] {
        let request = PublishRequest {
            topic_arn: topic.clone(),
            message_group_id: None,
            message: message.to_owned(),
            subject: None,
            message_attributes: HashMap::new(),
        };
        assert_refused(
            &rig.manager
                .publish_with_structure(request, pubsub_provider::MessageStructure::Json)
                .await
                .unwrap_err(),
            "InvalidParameter",
            error,
        );
    }
    let mut ids = HashMap::new();
    for (message, selected) in [
        (json!({"default":"positive-control"}), "positive-control"),
        (
            json!({"default":"discard-default","sqs":"override","email":"discard-email"}),
            "override",
        ),
        (
            json!({"default":"fallback","email":"discard-email"}),
            "fallback",
        ),
        (
            json!({"default":"discard-default-again","sqs":"override-again","not-a-transport-protocol":"discard-bogus"}),
            "override-again",
        ),
    ] {
        let published = rig
            .manager
            .publish_with_structure(
                PublishRequest {
                    topic_arn: topic.clone(),
                    message_group_id: None,
                    message: message.to_string(),
                    subject: None,
                    message_attributes: HashMap::new(),
                },
                pubsub_provider::MessageStructure::Json,
            )
            .await
            .unwrap();
        ids.insert(selected.to_owned(), published.message_id.to_string());
    }
    assert_eq!(rig.pump(8).await, 8);
    let raw_messages = rig.received(&raw).await;
    assert_eq!(raw_messages.len(), 4);
    assert_eq!(
        raw_messages
            .iter()
            .map(|message| message.body.clone())
            .collect::<HashSet<_>>(),
        ids.keys().cloned().collect()
    );
    let messages = rig.received(&envelope).await;
    assert_eq!(messages.len(), 4);
    for message in messages {
        let body = json_of(&message.body);
        let selected = body["Message"].as_str().unwrap();
        assert_eq!(body["MessageId"], ids[selected]);
        assert_eq!(body["Type"], "Notification");
        assert_eq!(body["TopicArn"], topic.as_str());
    }
    assert_eq!(rig.pump(0).await, 0);
    for queue in [&raw, &envelope] {
        assert!(rig.received(queue).await.is_empty());
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns/check_topic_delivery_policy_computes_effective_policy.py
#[tokio::test]
async fn given_topic_delivery_policy_when_overrides_and_invalid_updates_run_then_effective_defaults_and_prior_policy_survive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("delivery-policy-effective").await;
    let baseline = rig.topic_attributes(&topic).await.unwrap();
    let effective = json_of(&baseline["EffectiveDeliveryPolicy"]);
    // N07 retains the one-hour Aux default; no AWS 3-retry policy is advertised
    // for that runtime path.
    assert!(effective["http"]["defaultHealthyRetryPolicy"].is_null());
    let mut policy = json!({"http":{"defaultHealthyRetryPolicy":{"minDelayTarget":5,"maxDelayTarget":60,"numRetries":7,"numMaxDelayRetries":2,"numNoDelayRetries":0,"numMinDelayRetries":1,"backoffFunction":"exponential"},"disableSubscriptionOverrides":false}});
    let set = |policy: &Value| pubsub_provider::SetTopicAttributesRequest {
        topic_arn: topic.clone(),
        attributes: HashMap::from([("DeliveryPolicy".to_owned(), policy.to_string())]),
    };
    rig.manager
        .set_topic_attributes(set(&policy))
        .await
        .unwrap();
    let accepted = rig.topic_attributes(&topic).await.unwrap();
    let stored = json_of(&accepted["DeliveryPolicy"]);
    let effective = json_of(&accepted["EffectiveDeliveryPolicy"]);
    assert_eq!(stored["http"]["defaultHealthyRetryPolicy"]["numRetries"], 7);
    assert_eq!(
        stored["http"]["defaultHealthyRetryPolicy"]["backoffFunction"],
        "exponential"
    );
    assert_eq!(
        effective["http"]["defaultHealthyRetryPolicy"]["numRetries"],
        7
    );
    assert_eq!(
        effective["http"]["defaultHealthyRetryPolicy"]["minDelayTarget"],
        5
    );
    assert!(effective["http"].get("defaultRequestPolicy").is_some());
    let mut invalid = policy.clone();
    invalid["http"]["defaultHealthyRetryPolicy"]["numRetries"] = json!(200);
    assert_refused(
        &rig.manager
            .set_topic_attributes(set(&invalid))
            .await
            .unwrap_err(),
        "InvalidParameter",
        "Invalid parameter: DeliveryPolicy: http.defaultHealthyRetryPolicy.numRetries must be \
         less than or equal to 100",
    );
    invalid = policy.clone();
    invalid["http"]["defaultHealthyRetryPolicy"]["backoffFunction"] = json!("quadratic");
    assert_eq!(
        rig.manager
            .set_topic_attributes(set(&invalid))
            .await
            .unwrap_err()
            .aws_query_error_type(),
        "InvalidParameter"
    );
    let after = rig.topic_attributes(&topic).await.unwrap();
    for name in ["DeliveryPolicy", "EffectiveDeliveryPolicy"] {
        assert_eq!(json_of(&after[name]), json_of(&accepted[name]));
    }
    policy["http"]["defaultHealthyRetryPolicy"]["numRetries"] = json!(3);
    rig.manager
        .set_topic_attributes(set(&policy))
        .await
        .unwrap();
    assert_eq!(
        json_of(&rig.topic_attributes(&topic).await.unwrap()["EffectiveDeliveryPolicy"])["http"]
            ["defaultHealthyRetryPolicy"]["numRetries"],
        3
    );
    rig.store.finish().await;
}

/// AWS behavioral/sns/
/// check_deleted_endpoint_queue_dead_letters_each_subscription_in_its_own_format.
/// py
/// Also: check_filtered_out_message_is_not_dead_lettered_for_a_deleted_endpoint.py,
/// check_refused_queue_delivery_dead_letters_the_notification_its_sibling_received.py
/// and check_sns_subscription_dlq_captures_the_notification_the_endpoint_policy_denied.py.
/// IAM refusal is excluded; deletion supplies the supported permanent failure.
#[tokio::test]
async fn given_deleted_endpoints_when_filtered_notifications_redrive_then_formats_siblings_and_recovery_are_preserved()
 {
    let mut rig = Rig::new().await;
    rig.manager = PubsubManager::builder()
        .provider(rig.store.pubsub_provider.clone())
        .queue_wake(rig._queues.wake_handle())
        .delivery_config(pubsub::PubsubDeliveryConfig {
            unsubscribe_url_base: Some("https://sns.example.com/".to_owned()),
            ..Default::default()
        })
        .build()
        .unwrap();
    let topic = rig.topic("redrive-formats").await;
    let healthy = rig.queue("redrive-healthy").await;
    let raw = rig.queue("redrive-raw").await;
    let envelope = rig.queue("redrive-filtered").await;
    let dlq = rig.queue("redrive-dlq").await;
    let redrive = json!({"deadLetterTargetArn":queue_arn(&dlq.name)}).to_string();
    rig.subscribe(&topic, &healthy, &[]).await;
    let env_sub = rig
        .subscribe(
            &topic,
            &envelope,
            &[
                ("RedrivePolicy", &redrive),
                ("FilterPolicy", r#"{"kind":["keep"]}"#),
            ],
        )
        .await;
    rig.subscribe(
        &topic,
        &raw,
        &[("RawMessageDelivery", "true"), ("RedrivePolicy", &redrive)],
    )
    .await;
    assert_eq!(
        json_of(&rig.subscription_attributes(&env_sub).await.unwrap()["RedrivePolicy"]),
        json_of(&redrive)
    );
    rig.publish(&topic, "healthy", vec![("kind", string("keep"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(3).await, 3);
    for queue in [&healthy, &raw, &envelope] {
        assert_eq!(rig.texts(queue).await, ["healthy"]);
    }
    assert!(rig.received(&dlq).await.is_empty());
    for queue in [&raw, &envelope] {
        rig.store
            .queue_operations
            .delete_queue(&queue.url)
            .await
            .unwrap();
    }
    let retained = rig.subscription_attributes(&env_sub).await.unwrap();
    assert_eq!(retained["PendingConfirmation"], "false");
    assert_eq!(retained["Endpoint"], queue_arn(&envelope.name));
    assert_eq!(rig.listed(&topic).await.len(), 3);
    let mut publications = HashMap::new();
    for (body, kind) in [("dead", "keep"), ("drop", "drop")] {
        let request = PublishRequest {
            topic_arn: topic.clone(),
            message_group_id: None,
            message: body.to_owned(),
            subject: Some("dead-letter".to_owned()),
            message_attributes: HashMap::from([
                ("kind".to_owned(), string(kind)),
                ("n".to_owned(), number("+5")),
            ]),
        };
        let receipt = rig.manager.publish(request.clone()).await.unwrap();
        publications.insert(body, (request, receipt.message_id.to_string()));
    }
    // Healthy sees both; raw redrives both; the filtered endpoint redrives only
    // its accepted notification. The filtered-out message creates no work.
    assert_eq!(rig.pump(5).await, 5);
    let messages = rig.received(&healthy).await;
    assert_eq!(messages.len(), 2);
    let mut seen = HashSet::new();
    for message in messages {
        let body = published(&message.body);
        assert!(seen.insert(body.clone()));
        let (request, id) = &publications[body.as_str()];
        assert_envelope(&message, request, id);
    }
    let dead_letters = rig.drain(&dlq).await;
    assert_eq!(dead_letters.len(), 3);
    let mut raw_bodies = HashSet::new();
    let mut envelope_bodies = HashSet::new();
    for message in dead_letters {
        if let Some((request, _)) = publications.get(message.body.as_str()) {
            assert!(raw_bodies.insert(message.body.clone()));
            let mut attributes = request.message_attributes.clone();
            attributes.insert("n".to_owned(), number("5"));
            assert_raw_attributes(&message, &attributes);
        } else {
            let body = published(&message.body);
            assert!(envelope_bodies.insert(body.clone()));
            let (request, id) = &publications[body.as_str()];
            let body = assert_envelope(&message, request, id);
            let url = http_request::reqwest::Url::parse(body["UnsubscribeURL"].as_str().unwrap())
                .unwrap();
            assert_eq!(
                url.query_pairs()
                    .find(|(name, _)| name == "SubscriptionArn")
                    .unwrap()
                    .1,
                env_sub.as_str()
            );
        }
    }
    assert_eq!(raw_bodies, expected(&["dead", "drop"]));
    assert_eq!(envelope_bodies, expected(&["dead"]));
    assert_eq!(rig.pump(0).await, 0);
    rig.assert_delivered_and_empty(&dlq, HashSet::new()).await;
    // SQS reserves a deleted queue name for sixty seconds. Recreating each
    // destination restores delivery without changing its retained subscription.
    rig.store.advance_time(Duration::from_secs(61));
    for destination in [&raw, &envelope] {
        assert_eq!(
            queue(&rig.store, &destination.name, &[]).await,
            destination.url
        );
    }
    rig.publish(&topic, "restored", vec![("kind", string("keep"))])
        .await
        .unwrap();
    assert_eq!(rig.pump(3).await, 3);
    for queue in [&healthy, &raw, &envelope] {
        assert_eq!(rig.texts(queue).await, ["restored"]);
    }
    assert!(rig.received(&dlq).await.is_empty());
    rig.store.finish().await;
}

/// AWS behavioral: publish_binary_message_attribute_byte_preserved.py,
/// publish_unicode_body_preserved.py,
/// raw_message_delivery_flag_is_case_insensitive_and_reads_back_lowercase.py,
/// check_raw_delivery_maps_ten_typed_publish_attributes_onto_the_sqs_message.
/// py,
/// check_raw_message_delivery_toggled_on_one_subscription_leaves_a_sibling_subscriptions_format_untouched.py.
/// AWS behavioral/sns: custom labels, loose String.Array and live raw delivery
/// toggles with an unchanged sibling.
#[tokio::test]
async fn given_typed_notifications_when_raw_delivery_toggles_then_bytes_types_and_sibling_envelopes_survive()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("typed-toggle").await;
    let switched = rig.queue("typed-toggle").await;
    let sibling = rig.queue("typed-toggle-sibling").await;
    let subscription = rig
        .subscribe(&topic, &switched, &[("RawMessageDelivery", "True")])
        .await;
    let sibling_sub = rig.subscribe(&topic, &sibling, &[]).await;
    assert_eq!(
        rig.subscription_attributes(&subscription).await.unwrap()["RawMessageDelivery"],
        "true"
    );
    let custom = [
        ("price", "Number.float", "3.14"),
        ("document", "String.json", r#"{"colour":"blue"}"#),
        ("tags", "String.Array", r#"["a",1,true,null]"#),
        ("loose", "String.Array", "not-a-json-array"),
        ("icon", "Binary.gif", "R0lGODlh"),
    ]
    .into_iter()
    .map(|(name, kind, value)| {
        (
            name.to_owned(),
            MessageAttribute::try_from_wire(kind, value.to_owned()).unwrap(),
        )
    })
    .collect::<HashMap<_, _>>();
    let ten = [
        ("colour", string("teal")),
        ("note", string("naïve café ✓")),
        ("qty", number("42")),
        ("price", number("-17.25")),
        (
            "sizes",
            MessageAttribute::StringArray(r#"["S","M","L"]"#.to_owned()),
        ),
        (
            "mixed",
            MessageAttribute::StringArray(r#"["x",3,true,null]"#.to_owned()),
        ),
        ("digest", MessageAttribute::Binary((0..=255).collect())),
        ("flag", MessageAttribute::Binary(vec![0, 255])),
        ("region", string("us-east-1")),
        ("weight", number("0.5")),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_owned(), value))
    .collect();
    // Both tables pass through raw and enveloped delivery; every toggle also
    // proves that the untouched sibling keeps its own format.
    for attributes in [ten, custom, HashMap::new()] {
        for raw in ["true", "FALSE", "True"] {
            rig.set_subscription(&subscription, "RawMessageDelivery", raw)
                .await;
            let is_raw = raw.eq_ignore_ascii_case("true");
            assert_eq!(
                rig.subscription_attributes(&subscription).await.unwrap()["RawMessageDelivery"],
                if is_raw { "true" } else { "false" }
            );
            assert_eq!(
                rig.subscription_attributes(&sibling_sub).await.unwrap()["RawMessageDelivery"],
                "false"
            );
            let request = PublishRequest {
                topic_arn: topic.clone(),
                message_group_id: None,
                message: "unicode 日本語 🚀 café élève 中文测试".to_owned(),
                subject: Some("not-an-attribute".to_owned()),
                message_attributes: attributes.clone(),
            };
            let published = rig.manager.publish(request.clone()).await.unwrap();
            assert_eq!(rig.pump(2).await, 2);
            for (queue, raw) in [(&switched, is_raw), (&sibling, false)] {
                let received = rig.received(queue).await;
                assert_eq!(received.len(), 1);
                if raw {
                    assert_eq!(received[0].body, request.message);
                    assert_raw_attributes(&received[0], &attributes);
                } else {
                    assert_envelope(&received[0], &request, published.message_id.as_str());
                }
            }
        }
    }
    rig.store.finish().await;
}

/// AWS behavioral/sns/
/// check_standard_topic_message_group_id_reaches_the_queue_as_its_message_group_id.
/// py
#[tokio::test]
async fn given_standard_publish_and_batch_with_optional_groups_when_both_formats_deliver_then_only_grouped_messages_have_a_group()
 {
    let rig = Rig::new().await;
    let topic = rig.topic("standard-optional-group").await;
    let raw = rig.queue("standard-optional-group-raw").await;
    let envelope = rig.queue("standard-optional-group-env").await;
    rig.subscribe(&topic, &raw, &[("RawMessageDelivery", "true")])
        .await;
    rig.subscribe(&topic, &envelope, &[]).await;
    for (body, group) in [
        ("single-group", Some("single-group-value")),
        ("single-plain", None),
    ] {
        rig.manager
            .publish(PublishRequest {
                topic_arn: topic.clone(),
                message_group_id: group.map(|group| {
                    queue_provider::MessageGroupId::try_from(group.to_owned()).unwrap()
                }),
                message: body.to_owned(),
                subject: None,
                message_attributes: HashMap::new(),
            })
            .await
            .unwrap();
    }
    let mut grouped = entry(&topic, "batch-group", "batch-group");
    grouped.message_group_id = Some("batch-group-value".to_owned());
    let results = rig
        .manager
        .publish_batch(
            topic.clone(),
            vec![grouped, entry(&topic, "batch-plain", "batch-plain")],
        )
        .await
        .unwrap();
    assert_eq!(successful_ids(&results), ["batch-group", "batch-plain"]);
    assert_eq!(rig.pump(8).await, 8);
    for (queue, is_raw) in [(&raw, true), (&envelope, false)] {
        let received = rig.received(queue).await;
        assert_eq!(received.len(), 4);
        let mut seen = HashSet::new();
        for message in received {
            let body = if is_raw {
                message.body
            } else {
                let envelope = json_of(&message.body);
                assert!(envelope.get("SequenceNumber").is_none());
                envelope["Message"].as_str().unwrap().to_owned()
            };
            let group = message
                .attributes
                .as_ref()
                .and_then(|attributes| attributes.get("MessageGroupId"))
                .map(String::as_str);
            assert_eq!(
                group,
                match body.as_str() {
                    "single-group" => Some("single-group-value"),
                    "batch-group" => Some("batch-group-value"),
                    "single-plain" | "batch-plain" => None,
                    _ => panic!("unexpected body"),
                }
            );
            assert!(seen.insert(body));
        }
        assert_eq!(seen.len(), 4);
    }
    assert_eq!(rig.pump(0).await, 0);
    rig.store.finish().await;
}

/// AWS behavioral/sns/
/// check_same_topic_name_in_two_regions_is_two_independent_topics.py
#[tokio::test]
async fn given_same_topic_name_in_two_regions_when_attributes_tags_and_deletion_change_then_only_the_local_twin_changes()
 {
    let here = Rig::new().await;
    let mut there = Rig::new().await;
    there.manager = PubsubManager::builder()
        .provider(there.store.pubsub_provider.clone())
        .queue_wake(there._queues.wake_handle())
        .messaging_identity(storage_types::MessagingIdentity {
            region: "us-west-2".to_owned(),
            ..Default::default()
        })
        .build()
        .unwrap();
    let name = unique("regional-lifecycle");
    let create = |display: &str| CreateTopicRequest {
        name: TopicName::new(name.clone()).unwrap(),
        attributes: HashMap::from([("DisplayName".to_owned(), display.to_owned())]),
        tags: std::collections::BTreeMap::from([("sim2real".to_owned(), "region-test".to_owned())]),
    };
    let a = here
        .manager
        .create_topic_with(create("home twin"))
        .await
        .unwrap()
        .topic_arn;
    let b = there
        .manager
        .create_topic_with(create("away twin"))
        .await
        .unwrap()
        .topic_arn;
    assert_eq!(
        a.to_string().replace(":us-east-1:", ":us-west-2:"),
        b.as_str()
    );
    here.manager
        .set_topic_attributes(pubsub_provider::SetTopicAttributesRequest {
            topic_arn: a.clone(),
            attributes: HashMap::from([("DisplayName".to_owned(), "home changed".to_owned())]),
        })
        .await
        .unwrap();
    let action = pubsub::decode_query_request(
        format!(
            "Action=TagResource&ResourceArn={a}&Tags.member.1.Key=side&Tags.member.1.Value=home"
        )
        .as_bytes(),
    )
    .unwrap();
    here.manager.execute_query_action(action).await.unwrap();
    assert_eq!(
        here.topic_attributes(&a).await.unwrap()["DisplayName"],
        "home changed"
    );
    assert_eq!(
        there.topic_attributes(&b).await.unwrap()["DisplayName"],
        "away twin"
    );
    for (rig, arn, home) in [(&here, &a, true), (&there, &b, false)] {
        let action = pubsub::decode_query_request(
            format!("Action=ListTagsForResource&ResourceArn={arn}").as_bytes(),
        )
        .unwrap();
        let success = rig.manager.execute_query_action(action).await.unwrap();
        let tags = pubsub::render_query_success(&success, "id");
        assert!(tags.contains("<Key>sim2real</Key>"));
        assert_eq!(tags.contains("<Key>side</Key>"), home);
        let listed = rig.topics().await;
        assert!(listed.contains(arn));
        assert!(!listed.contains(if home { &b } else { &a }));
    }
    here.manager.delete_topic(a.clone()).await.unwrap();
    assert_refused(
        &here.topic_attributes(&a).await.unwrap_err(),
        "NotFound",
        "Topic does not exist",
    );
    let survivor = there.topic_attributes(&b).await.unwrap();
    assert_eq!(survivor["TopicArn"], b.as_str());
    assert_eq!(survivor["DisplayName"], "away twin");
    here.store.finish().await;
    there.store.finish().await;
}

#[tokio::test]
#[ignore = "requires STORAGE_TEST_BACKEND=foundationdb"]
async fn batch_to_many_confirmed_endpoints_fits_one_commit() {
    use pubsub_provider::{Subscription, SubscriptionAcceptanceInput, SubscriptionConfirmation};
    let rig = Rig::new().await;
    let topic = rig.topic("wide").await;
    for index in 0..1_200u64 {
        let mut endpoint = String::from("https://example.invalid/");
        for part in 0..80 {
            use std::fmt::Write as _;
            write!(
                endpoint,
                "{:016x}",
                (80 * index + part).wrapping_mul(0x9e37_79b9_7f4a_7c15)
            )
            .unwrap();
        }
        let mut sub = Subscription::try_new(
            SubscribeRequest {
                topic_arn: topic.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint,
                attributes: HashMap::new(),
                extra_json: Value::Null,
            },
            &storage_types::MessagingIdentity::default(),
        )
        .unwrap();
        sub.confirmation = SubscriptionConfirmation::Confirmed;
        rig.store
            .pubsub_provider
            .create_subscription(SubscriptionAcceptanceInput::capture(sub).unwrap())
            .await
            .unwrap();
    }
    let entries = (0..10)
        .map(|i| entry(&topic, &i.to_string(), "body"))
        .collect();
    let result = rig.manager.publish_batch(topic, entries).await.unwrap();
    assert_eq!(successful_ids(&result).len(), 10);
    let page = rig
        .store
        .pubsub_provider
        .materialize_publish_intents(32)
        .await
        .unwrap();
    assert_eq!(page.records, 100);
    assert!(page.more);
    rig.store.finish().await;
}
