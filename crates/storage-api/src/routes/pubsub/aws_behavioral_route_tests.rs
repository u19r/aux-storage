//! AWS emulator behavioural suite ports (query protocol).
//!
//! Every expected code, message and status is what AWS answered in the suite
//! script that the test names. The tests drive the `/pubsub` route with
//! form-encoded requests over in-memory SQLite.

use std::{collections::HashMap, sync::Arc};

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use storage::DatabaseManager;
use tower::ServiceExt;

use crate::{AppState, router::server_router};

const ACCOUNT: &str = "000000000000";
const TOPIC_GONE: &str = "Topic does not exist";
const SUBSCRIPTION_GONE: &str = "Subscription does not exist";
const ARN_TOO_SHORT: &str =
    "Invalid parameter: SubscriptionArn Reason: An ARN must have at least 6 elements, not 1";

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FilterPolicyCases {
    accepted: Vec<String>,
    rejected: Vec<(String, String)>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NumberAttributeCases {
    precision: Vec<String>,
    scale: Vec<String>,
    accepted: Vec<String>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageAttributeCases {
    rejected: Vec<RejectedMessageAttribute>,
    accepted: Vec<MessageAttribute>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RejectedMessageAttribute {
    attribute: MessageAttribute,
    error: String,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MessageAttribute {
    name: String,
    data_type: String,
    value: Option<(String, String)>,
}

impl MessageAttribute {
    fn encode_query_pairs(&self, scope: &str, index: usize) -> Vec<(String, String)> {
        attribute(
            scope,
            index,
            &self.name,
            &self.data_type,
            self.value
                .as_ref()
                .map(|(field, value)| (field.as_str(), value.as_str())),
        )
    }
}

struct Reply {
    status: StatusCode,
    body: String,
}

impl Reply {
    fn expect_ok(&self) -> &Self {
        assert_eq!(self.status, StatusCode::OK, "{}", self.body);
        self
    }

    /// The text of the first `<name>` element, unescaped.
    fn tag(&self, name: &str) -> String {
        scalars(&self.body)
            .into_iter()
            .find(|(element, _)| element == name)
            .unwrap_or_else(|| panic!("no <{name}> in {}", self.body))
            .1
    }

    fn token(&self) -> Option<String> {
        scalars(&self.body)
            .into_iter()
            .find(|(element, _)| element == "NextToken")
            .map(|(_, value)| value)
    }

    fn error(&self) -> (String, String) {
        assert!(
            self.status.is_client_error(),
            "expected an error, got {}: {}",
            self.status,
            self.body
        );
        (self.tag("Code"), self.tag("Message"))
    }

    fn assert_error(&self, code: &str, message: &str) {
        assert_eq!(
            self.error(),
            (code.to_owned(), message.to_owned()),
            "{}",
            self.body
        );
    }

    fn assert_invalid(&self, message: &str) {
        self.assert_error("InvalidParameter", message);
    }

    /// `NotFound` with HTTP 404 (suite script
    /// `overlapping_filters_fan_one_message…`).
    fn assert_not_found(&self, message: &str) {
        self.assert_error("NotFound", message);
        assert_eq!(self.status, StatusCode::NOT_FOUND, "{}", self.body);
    }
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// Every element without children, in document order, as (name, unescaped
/// text).
fn scalars(xml: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(open) = rest.find('<') {
        rest = rest.get(open + 1..).unwrap_or_default();
        let Some(end) = rest.find('>') else { break };
        let element = rest.get(..end).unwrap_or_default();
        let after = rest.get(end + 1..).unwrap_or_default();
        if element.starts_with('/') || element.starts_with('?') || element.ends_with('/') {
            rest = after;
            continue;
        }
        let name = element.split_whitespace().next().unwrap_or(element);
        let closing = format!("</{name}>");
        match after.find('<') {
            Some(text_end)
                if after
                    .get(text_end..)
                    .unwrap_or_default()
                    .starts_with(&closing) =>
            {
                let text = after.get(..text_end).unwrap_or_default();
                found.push((name.to_owned(), unescape(text)));
                rest = after.get(text_end + closing.len()..).unwrap_or_default();
            }
            _ => rest = after,
        }
    }
    found
}

/// The `<entry><key>…</key><value>…</value></entry>` pairs of an attribute map.
fn entries(xml: &str) -> HashMap<String, String> {
    xml.split("<entry>")
        .skip(1)
        .map(|segment| {
            let fields: HashMap<String, String> = scalars(segment).into_iter().collect();
            (fields["key"].clone(), fields["value"].clone())
        })
        .collect()
}

/// The children of every `<member>`.
fn members(xml: &str) -> Vec<HashMap<String, String>> {
    xml.split("<member>")
        .skip(1)
        .map(|segment| {
            scalars(segment.split("</member>").next().unwrap_or_default())
                .into_iter()
                .collect()
        })
        .collect()
}

fn tag_values(xml: &str) -> HashMap<String, String> {
    members(xml)
        .into_iter()
        .map(|row| {
            (
                row["Key"].clone(),
                row.get("Value").cloned().unwrap_or_default(),
            )
        })
        .collect()
}

async fn call_owned(
    app: &Router,
    pairs: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
) -> Reply {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/pubsub")
                .header("content-type", "application/x-www-form-urlencoded")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.headers()["content-type"],
        "text/xml; charset=utf-8"
    );
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    Reply {
        status,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

async fn call(app: &Router, pairs: &[(&str, &str)]) -> Reply {
    call_owned(app, pairs.iter().copied()).await
}

async fn sqs(app: &Router, action: &str, body: Value) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/queue")
                .header("content-type", "application/x-amz-json-1.0")
                .header("x-amz-target", format!("AmazonSQS.{action}"))
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{action}");
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

/// Queue creation uses the same public route as every delivery assertion.
async fn create_queue(app: &Router, name: &str) -> Value {
    sqs(app, "CreateQueue", json!({"QueueName": name})).await
}

async fn receive(app: &Router, url: &str) -> Value {
    sqs(
        app,
        "ReceiveMessage",
        json!({
            "QueueUrl": url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 0
        }),
    )
    .await
}

async fn receive_attributes(app: &Router, url: &str) -> Value {
    sqs(
        app,
        "ReceiveMessage",
        json!({
            "QueueUrl": url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 0,
            "MessageAttributeNames": ["All"]
        }),
    )
    .await
}

async fn deliver(state: &AppState, limit: usize) -> usize {
    state
        .pubsub_manager
        .as_ref()
        .unwrap()
        .process_due_deliveries(limit)
        .await
        .unwrap()
}

async fn fixture() -> (Router, Arc<AppState>) {
    let database = Arc::new(DatabaseManager::new_for_test().await.unwrap());
    let mut root = config::RootConfig::default();
    root.queue.enabled = true;
    root.pubsub.enabled = true;
    let state = Arc::new(
        crate::service_setup::prepare_app_state(database, &root, "127.0.0.1:3000").unwrap(),
    );
    state.publish_startup_readiness();
    (server_router(Arc::clone(&state), false), state)
}

#[tokio::test]
async fn given_oversized_sns_body_when_posted_then_returns_query_xml_error() {
    let (app, _state) = fixture().await;
    let message = "x".repeat(crate::constants::AUXILIARY_JSON_BODY_LIMIT_BYTES);
    let reply = call_owned(&app, [("Action", "Publish"), ("Message", &message)]).await;
    assert_eq!(reply.status, StatusCode::PAYLOAD_TOO_LARGE);
    reply.assert_invalid("The request body is too large.");
    assert!(!reply.tag("RequestId").is_empty());
}

fn queue_arn(name: &str) -> String {
    format!("arn:aws:sqs:us-east-1:{ACCOUNT}:{name}")
}

/// The SNS Query map representation shared by topic and subscription
/// attributes.
fn append_attributes(pairs: &mut Vec<(String, String)>, attributes: &[(&str, &str)]) {
    for (index, (key, value)) in attributes.iter().enumerate() {
        pairs.push((
            format!("Attributes.entry.{}.key", index + 1),
            (*key).to_owned(),
        ));
        pairs.push((
            format!("Attributes.entry.{}.value", index + 1),
            (*value).to_owned(),
        ));
    }
}

async fn create_topic(app: &Router, name: &str, attributes: &[(&str, &str)]) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "CreateTopic".to_owned()),
        ("Name".to_owned(), name.to_owned()),
    ];
    append_attributes(&mut pairs, attributes);
    call_owned(app, pairs).await
}

async fn topic(app: &Router, name: &str) -> String {
    let reply = create_topic(app, name, &[]).await;
    reply.expect_ok().tag("TopicArn")
}

async fn subscribe(
    app: &Router,
    topic: &str,
    protocol: &str,
    endpoint: &str,
    attributes: &[(&str, &str)],
    return_arn: bool,
) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "Subscribe".to_owned()),
        ("TopicArn".to_owned(), topic.to_owned()),
        ("Protocol".to_owned(), protocol.to_owned()),
        ("Endpoint".to_owned(), endpoint.to_owned()),
    ];
    if return_arn {
        pairs.push(("ReturnSubscriptionArn".to_owned(), "true".to_owned()));
    }
    append_attributes(&mut pairs, attributes);
    call_owned(app, pairs).await
}

/// A confirmed `sqs` subscription of a queue that need not exist.
async fn sqs_subscription(
    app: &Router,
    topic: &str,
    queue: &str,
    attributes: &[(&str, &str)],
) -> String {
    let reply = subscribe(app, topic, "sqs", &queue_arn(queue), attributes, true).await;
    reply.expect_ok().tag("SubscriptionArn")
}

/// A topic with one real queue subscriber, created through the public routes.
async fn create_subscribed_queue(
    app: &Router,
    name: &str,
    attributes: &[(&str, &str)],
) -> (String, String) {
    let arn = topic(app, name).await;
    let created = create_queue(app, name).await;
    let url = created["QueueUrl"].as_str().unwrap().to_owned();
    sqs_subscription(app, &arn, name, attributes).await;
    (arn, url)
}

async fn set_subscription(app: &Router, arn: &str, name: &str, value: &str) -> Reply {
    call(
        app,
        &[
            ("Action", "SetSubscriptionAttributes"),
            ("SubscriptionArn", arn),
            ("AttributeName", name),
            ("AttributeValue", value),
        ],
    )
    .await
}

async fn get_subscription(app: &Router, arn: &str) -> Reply {
    call(
        app,
        &[
            ("Action", "GetSubscriptionAttributes"),
            ("SubscriptionArn", arn),
        ],
    )
    .await
}

async fn subscription_attributes(app: &Router, arn: &str) -> HashMap<String, String> {
    entries(&get_subscription(app, arn).await.expect_ok().body)
}

async fn delete_topic(app: &Router, arn: &str) -> Reply {
    call(app, &[("Action", "DeleteTopic"), ("TopicArn", arn)]).await
}

async fn set_topic(app: &Router, arn: &str, name: &str, value: &str) -> Reply {
    call(
        app,
        &[
            ("Action", "SetTopicAttributes"),
            ("TopicArn", arn),
            ("AttributeName", name),
            ("AttributeValue", value),
        ],
    )
    .await
}

async fn get_topic(app: &Router, arn: &str) -> Reply {
    call(app, &[("Action", "GetTopicAttributes"), ("TopicArn", arn)]).await
}

async fn list_tags(app: &Router, arn: &str) -> Reply {
    call(
        app,
        &[("Action", "ListTagsForResource"), ("ResourceArn", arn)],
    )
    .await
}

async fn unsubscribe(app: &Router, arn: &str) -> Reply {
    call(app, &[("Action", "Unsubscribe"), ("SubscriptionArn", arn)]).await
}

async fn tag_topic(app: &Router, arn: &str, tags: &[(&str, &str)]) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "TagResource".to_owned()),
        ("ResourceArn".to_owned(), arn.to_owned()),
    ];
    for (index, (key, value)) in tags.iter().enumerate() {
        pairs.push((format!("Tags.member.{}.Key", index + 1), (*key).to_owned()));
        pairs.push((
            format!("Tags.member.{}.Value", index + 1),
            (*value).to_owned(),
        ));
    }
    call_owned(app, pairs).await
}

async fn untag_topic(app: &Router, arn: &str, keys: &[&str]) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "UntagResource".to_owned()),
        ("ResourceArn".to_owned(), arn.to_owned()),
    ];
    for (index, key) in keys.iter().enumerate() {
        pairs.push((format!("TagKeys.member.{}", index + 1), (*key).to_owned()));
    }
    call_owned(app, pairs).await
}

async fn topic_attributes(app: &Router, arn: &str) -> HashMap<String, String> {
    let reply = get_topic(app, arn).await;
    entries(&reply.expect_ok().body)
}

async fn subscriptions_of(app: &Router, topic: &str) -> Vec<HashMap<String, String>> {
    let reply = call(
        app,
        &[("Action", "ListSubscriptionsByTopic"), ("TopicArn", topic)],
    )
    .await;
    members(&reply.expect_ok().body)
}

/// `MessageAttributes.entry.<index>` pairs of one attribute; `scope` is a batch
/// member prefix.
fn attribute(
    scope: &str,
    index: usize,
    name: &str,
    data_type: &str,
    value: Option<(&str, &str)>,
) -> Vec<(String, String)> {
    let prefix = format!("{scope}MessageAttributes.entry.{index}");
    let mut pairs = vec![
        (format!("{prefix}.Name"), name.to_owned()),
        (format!("{prefix}.Value.DataType"), data_type.to_owned()),
    ];
    if let Some((field, value)) = value {
        pairs.push((format!("{prefix}.Value.{field}"), value.to_owned()));
    }
    pairs
}

async fn publish(
    app: &Router,
    topic: &str,
    message: &str,
    attributes: Vec<Vec<(String, String)>>,
) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "Publish".to_owned()),
        ("TopicArn".to_owned(), topic.to_owned()),
        ("Message".to_owned(), message.to_owned()),
    ];
    pairs.extend(attributes.into_iter().flatten());
    call_owned(app, pairs).await
}

/// An entry is (id, message, attribute pairs built with the member prefix
/// `scope(position)`).
type BatchEntry<'a> = (&'a str, &'a str, Vec<(String, String)>);

async fn publish_batch(app: &Router, topic: &str, entries: &[BatchEntry<'_>]) -> Reply {
    let mut pairs = vec![
        ("Action".to_owned(), "PublishBatch".to_owned()),
        ("TopicArn".to_owned(), topic.to_owned()),
    ];
    for (position, (id, message, attributes)) in entries.iter().enumerate() {
        let prefix = batch_scope(position + 1);
        pairs.push((format!("{prefix}Id"), (*id).to_owned()));
        pairs.push((format!("{prefix}Message"), (*message).to_owned()));
        pairs.extend(attributes.iter().cloned());
    }
    call_owned(app, pairs).await
}

fn batch_scope(position: usize) -> String {
    format!("PublishBatchRequestEntries.member.{position}.")
}

fn json_of(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

/// AWS behavioural: create_topic_with_different_tags_rejected.py
#[tokio::test]
async fn given_existing_topic_when_created_with_different_tags_then_invalid_parameter_and_tags_kept()
 {
    let (app, _state) = fixture().await;
    let create = |team: Option<&'static str>| {
        let app = app.clone();
        async move {
            let mut pairs = vec![("Action", "CreateTopic"), ("Name", "tagconf")];
            if let Some(team) = team {
                pairs.extend([
                    ("Tags.member.1.Key", "sim2real"),
                    ("Tags.member.1.Value", "check"),
                    ("Tags.member.2.Key", "team"),
                    ("Tags.member.2.Value", team),
                ]);
            }
            call(&app, &pairs).await
        }
    };
    let arn = create(Some("alpha")).await.expect_ok().tag("TopicArn");
    assert_eq!(create(Some("alpha")).await.expect_ok().tag("TopicArn"), arn);
    assert_eq!(create(None).await.expect_ok().tag("TopicArn"), arn);

    create(Some("beta"))
        .await
        .assert_invalid("Invalid parameter: Tags Reason: Topic already exists with different tags");

    let listed = list_tags(&app, &arn).await;
    let stored = tag_values(&listed.expect_ok().body);
    assert_eq!(
        stored,
        HashMap::from([
            ("sim2real".to_owned(), "check".to_owned()),
            ("team".to_owned(), "alpha".to_owned()),
        ])
    );
}

/// AWS behavioural: display_name_over_100_characters_rejected.py
/// AWS behavioural: set_topic_attributes_unknown_name_fails.py
/// AWS behavioural: topic_mutable_attributes_round_trip_and_clear.py
/// (DisplayName)
#[tokio::test]
async fn given_topic_attributes_when_set_then_name_and_length_errors_preserve_the_display_name() {
    let (app, _) = fixture().await;
    let arn = topic(&app, "attrs").await;
    assert_eq!(topic_attributes(&app, &arn).await["DisplayName"], "");
    let created = create_topic(&app, "initial-display", &[("DisplayName", "before")]).await;
    assert_eq!(
        topic_attributes(&app, &created.expect_ok().tag("TopicArn")).await["DisplayName"],
        "before"
    );
    let limit = "d".repeat(100);
    let too_long = "d".repeat(101);
    for (name, value, error, stored) in [
        (
            "NotARealAttribute",
            "x",
            Some("Invalid parameter: AttributeName"),
            "",
        ),
        ("DisplayName", "before", None, "before"),
        (
            "DisplayName",
            too_long.as_str(),
            Some("Invalid parameter: DisplayName"),
            "before",
        ),
        ("DisplayName", limit.as_str(), None, limit.as_str()),
        ("DisplayName", "Alerts", None, "Alerts"),
        ("DisplayName", "", None, ""),
    ] {
        let reply = set_topic(&app, &arn, name, value).await;
        if let Some(error) = error {
            reply.assert_invalid(error);
        } else {
            reply.expect_ok();
        }
        assert_eq!(topic_attributes(&app, &arn).await["DisplayName"], stored);
    }
}

/// The SNS API makes AttributeValue optional on both attribute setters.
#[tokio::test]
async fn given_omitted_attribute_values_when_set_then_clearable_values_clear_and_invalid_values_keep_state()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "optional-value").await;
    set_topic(&app, &arn, "DisplayName", "Alerts")
        .await
        .expect_ok();
    call(
        &app,
        &[
            ("Action", "SetTopicAttributes"),
            ("TopicArn", &arn),
            ("AttributeName", "DisplayName"),
        ],
    )
    .await
    .expect_ok();
    assert_eq!(topic_attributes(&app, &arn).await["DisplayName"], "");

    let subscription = sqs_subscription(
        &app,
        &arn,
        "optional-value",
        &[
            ("RawMessageDelivery", "true"),
            ("FilterPolicy", r#"{"event":["created"]}"#),
        ],
    )
    .await;
    call(
        &app,
        &[
            ("Action", "SetSubscriptionAttributes"),
            ("SubscriptionArn", &subscription),
            ("AttributeName", "FilterPolicy"),
        ],
    )
    .await
    .expect_ok();
    let attributes = subscription_attributes(&app, &subscription).await;
    assert!(!attributes.contains_key("FilterPolicy"));
    assert_eq!(attributes["RawMessageDelivery"], "true");

    call(
        &app,
        &[
            ("Action", "SetSubscriptionAttributes"),
            ("SubscriptionArn", &subscription),
            ("AttributeName", "RawMessageDelivery"),
        ],
    )
    .await
    .assert_invalid(
        "Invalid parameter: RawMessageDelivery: Invalid value []. Must be true or false.",
    );
    assert_eq!(
        subscription_attributes(&app, &subscription).await["RawMessageDelivery"],
        "true"
    );
}

/// AWS documents $or as an ordinary property unless it names valid branches.
#[tokio::test]
async fn given_or_body_property_when_published_then_ordinary_conditions_filter_real_deliveries() {
    let (app, state) = fixture().await;
    let policy = r#"{"$or":[{"prefix":"cre"},{"suffix":"ted"}]}"#;
    let (arn, url) = create_subscribed_queue(
        &app,
        "or-property",
        &[
            ("RawMessageDelivery", "true"),
            ("FilterPolicyScope", "MessageBody"),
            ("FilterPolicy", policy),
        ],
    )
    .await;
    for body in [
        r#"{"$or":"created"}"#,
        r#"{"$or":"ignored"}"#,
        r#"{"prefix":"created"}"#,
    ] {
        publish(&app, &arn, body, Vec::new()).await.expect_ok();
    }
    assert_eq!(deliver(&state, 10).await, 1);
    let received = receive(&app, &url).await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["Body"], r#"{"$or":"created"}"#);
}

/// AWS behavioural: topic_delete_lifecycle_and_idempotent_delete.py
/// AWS behavioural:
/// topic_policy_round_trips_and_deleted_topic_set_attributes_not_found.py
/// AWS behavioural: subscribe_to_nonexistent_topic_fails.py
/// AWS behavioural: publish_batch_to_a_deleted_topic_not_found.py
/// AWS behavioural:
/// overlapping_filters_fan_one_message_to_every_matching_queue_and_the_deleted_topic_refuses_publish_and_listing.
/// py AWS behavioural: e2e_topic_fanout_filter_teardown_flow.py
#[tokio::test]
async fn given_deleted_topic_when_used_then_not_found_404_and_delete_is_idempotent() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "doomed").await;
    sqs_subscription(&app, &arn, "doomed-q", &[]).await;
    get_topic(&app, &arn).await.expect_ok();

    delete_topic(&app, &arn).await.expect_ok();
    let get = get_topic(&app, &arn).await;
    get.assert_not_found(TOPIC_GONE);
    delete_topic(&app, &arn).await.expect_ok();
    let get = get_topic(&app, &arn).await;
    get.assert_not_found(TOPIC_GONE);

    set_topic(&app, &arn, "DisplayName", "x")
        .await
        .assert_not_found(TOPIC_GONE);
    publish(&app, &arn, "after-delete", vec![])
        .await
        .assert_not_found(TOPIC_GONE);
    let entries: Vec<_> = (0..3)
        .map(|index| (["e0", "e1", "e2"][index], "refused", Vec::new()))
        .collect();
    publish_batch(&app, &arn, &entries)
        .await
        .assert_not_found(TOPIC_GONE);
    call(
        &app,
        &[("Action", "ListSubscriptionsByTopic"), ("TopicArn", &arn)],
    )
    .await
    .assert_not_found(TOPIC_GONE);
    subscribe(&app, &arn, "sqs", &queue_arn("again"), &[], true)
        .await
        .assert_not_found(TOPIC_GONE);
    let listed = call(&app, &[("Action", "ListTopics")]).await;
    assert!(!listed.expect_ok().body.contains(&arn), "{}", listed.body);

    let control = topic(&app, "deleted-topic-control").await;
    publish(&app, &control, "still-live", vec![])
        .await
        .expect_ok();
    // Recreating the name reuses the ARN and accepts a subscription again.
    assert_eq!(topic(&app, "doomed").await, arn);
    subscribe(&app, &arn, "sqs", &queue_arn("again"), &[], true)
        .await
        .expect_ok();
}

/// AWS behavioural: list_tags_for_nonexistent_topic_fails.py
#[tokio::test]
async fn given_deleted_topic_when_tags_listed_then_resource_not_found() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "tags-gone").await;
    list_tags(&app, &arn).await.expect_ok();
    call(&app, &[("Action", "DeleteTopic"), ("TopicArn", &arn)])
        .await
        .expect_ok();
    list_tags(&app, &arn)
        .await
        .assert_error("ResourceNotFound", "Resource does not exist");
}

/// AWS behavioural: publish_batch_validation_is_request_level.py
/// AWS behavioural: empty_vs_absent_message_attribute_rejected.py
/// AWS behavioural:
/// message_attribute_value_in_the_wrong_field_for_its_data_type_rejected.py AWS
/// behavioural: message_attribute_name_length_and_period_rules_rejected.py
/// AWS behavioral/sns__sqs/
/// check_an_invalid_message_attribute_type_prefix_rejects_publish_and_publish_batch_alike.
/// py AWS behavioral/sns__sqs/
/// check_message_attribute_name_outside_the_allowed_charset_rejected.py
/// AWS behavioral/sns/
/// check_publish_with_a_reserved_attribute_name_prefix_rejected.py
#[tokio::test]
async fn given_message_attribute_cases_when_published_then_errors_are_atomic_and_controls_keep_wire_values()
 {
    let (app, state) = fixture().await;
    let (arn, wrapped) = create_subscribed_queue(&app, "attribute-cases", &[]).await;
    // SNS permits Unicode letters in names. Only the envelope can carry
    // them because a raw SQS attribute name is restricted to ASCII.
    publish(
        &app,
        &arn,
        "unicode",
        vec![attribute(
            "",
            1,
            "café",
            "String",
            Some(("StringValue", "letter")),
        )],
    )
    .await
    .expect_ok();
    assert_eq!(deliver(&state, 10).await, 1);
    let received = receive(&app, &wrapped).await;
    let envelope = json_of(received["Messages"][0]["Body"].as_str().unwrap());
    assert_eq!(envelope["Message"], "unicode");
    assert_eq!(
        envelope["MessageAttributes"],
        json!({"café":{"Type":"String","Value":"letter"}})
    );
    let raw = create_queue(&app, "attribute-raw").await;
    sqs_subscription(
        &app,
        &arn,
        "attribute-raw",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    let cases: MessageAttributeCases = serde_json::from_str(include_str!(
        "../../../fixtures/aws-sns-message-attribute-cases.json"
    ))
    .unwrap();
    for rejected in &cases.rejected {
        publish(
            &app,
            &arn,
            "refused",
            vec![rejected.attribute.encode_query_pairs("", 1)],
        )
        .await
        .assert_error("ParameterValueInvalid", &rejected.error);
        publish_batch(
            &app,
            &arn,
            &[
                ("first", "first-refused", vec![]),
                (
                    "bad",
                    "bad-refused",
                    rejected.attribute.encode_query_pairs(&batch_scope(2), 1),
                ),
                ("last", "last-refused", vec![]),
            ],
        )
        .await
        .assert_error("ParameterValueInvalid", &rejected.error);
    }
    assert_eq!(deliver(&state, 10).await, 0);

    let attributes = |scope: &str| {
        cases
            .accepted
            .iter()
            .enumerate()
            .map(|(index, attribute)| attribute.encode_query_pairs(scope, index + 1))
            .collect::<Vec<_>>()
    };
    let solo_id = publish(&app, &arn, "solo-control", attributes(""))
        .await
        .expect_ok()
        .tag("MessageId");
    let accepted = publish_batch(
        &app,
        &arn,
        &[
            ("a", "first", vec![]),
            (
                "custom",
                "batch-control",
                attributes(&batch_scope(2)).into_iter().flatten().collect(),
            ),
            ("c", "last", vec![]),
        ],
    )
    .await;
    let successful = members(&accepted.expect_ok().body);
    assert_eq!(
        successful
            .iter()
            .map(|entry| entry["Id"].as_str())
            .collect::<Vec<_>>(),
        ["a", "custom", "c"]
    );
    assert!(!accepted.body.contains("<Failed>"));
    let message_ids: std::collections::HashSet<_> = successful
        .iter()
        .map(|entry| entry["MessageId"].as_str())
        .collect();
    assert_eq!(message_ids.len(), 3);
    assert!(message_ids.iter().all(|id| !id.is_empty()));
    assert_eq!(deliver(&state, 10).await, 8);
    for (url, is_raw) in [
        (raw["QueueUrl"].as_str().unwrap(), true),
        (wrapped.as_str(), false),
    ] {
        let received = receive_attributes(&app, url).await;
        let messages = received["Messages"].as_array().unwrap();
        assert_eq!(messages.len(), 4);
        let expected: serde_json::Map<String, Value> = cases
            .accepted
            .iter()
            .map(|attribute| {
                let (field, value) = attribute.value.as_ref().unwrap();
                let value = if is_raw {
                    json!({"DataType": attribute.data_type, (field): value})
                } else {
                    json!({"Type": attribute.data_type, "Value": value})
                };
                (attribute.name.clone(), value)
            })
            .collect();
        let expected = Value::Object(expected);
        let mut bodies = Vec::new();
        for message in messages {
            let envelope = (!is_raw).then(|| json_of(message["Body"].as_str().unwrap()));
            let notification = envelope.as_ref().unwrap_or(message);
            let body = notification[if is_raw { "Body" } else { "Message" }]
                .as_str()
                .unwrap();
            bodies.push(body.to_owned());
            if body == "solo-control" || body == "batch-control" {
                assert_eq!(notification["MessageAttributes"], expected);
                if !is_raw && body == "solo-control" {
                    assert_eq!(notification["MessageId"], solo_id);
                }
            }
        }
        bodies.sort_unstable();
        assert_eq!(bodies, ["batch-control", "first", "last", "solo-control"]);
    }
}

/// AWS behavioural: publish_batch_empty_fails.py
///
/// An SDK sends an empty entry list as the bare `PublishBatchRequestEntries`
/// parameter, which the suite script sees as `EmptyBatchRequest`. Probe A7
/// (`docs/sqs-sns-aws-probes.md`) recorded `ValidationError` for a request
/// without the parameter; both stay.
#[tokio::test]
async fn given_batch_without_entries_when_published_then_empty_batch_request() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "batch-empty").await;
    call(
        &app,
        &[
            ("Action", "PublishBatch"),
            ("TopicArn", &arn),
            ("PublishBatchRequestEntries", ""),
        ],
    )
    .await
    .assert_error(
        "EmptyBatchRequest",
        "The batch request doesn't contain any entries.",
    );
    call(&app, &[("Action", "PublishBatch"), ("TopicArn", &arn)])
        .await
        .assert_error(
            "ValidationError",
            "1 validation error detected: Value null at 'publishBatchRequestEntries' failed to \
             satisfy constraint: Member must not be null",
        );

    let control = publish_batch(&app, &arn, &[("e0", "positive-control", vec![])]).await;
    let successful = members(&control.expect_ok().body);
    assert_eq!(successful.len(), 1);
    assert_eq!(successful[0]["Id"], "e0");
    assert!(!control.body.contains("<Failed>"), "{}", control.body);
}

/// AWS behavioural: publish_without_target_fails.py
#[tokio::test]
async fn given_publish_without_target_when_sent_then_invalid_parameter_and_topic_publish_succeeds()
{
    let (app, _state) = fixture().await;
    let arn = topic(&app, "no-target").await;
    call(
        &app,
        &[("Action", "Publish"), ("Message", "no target specified")],
    )
    .await
    .assert_invalid(
        "Invalid parameter: TopicArn or TargetArn Reason: no value for required parameter",
    );
    publish(&app, &arn, "control", vec![]).await.expect_ok();
}

/// AWS behavioural: publish_message_size_limit_enforced.py
/// AWS behavioural: publish_size_limit_counts_message_attributes.py
#[tokio::test]
async fn given_body_and_attributes_over_262144_bytes_when_published_then_message_too_long() {
    const LIMIT: usize = 262_144;
    let (app, _state) = fixture().await;
    let arn = topic(&app, "too-big").await;
    let too_long = "Invalid parameter: Message too long";

    publish(&app, &arn, &"x".repeat(LIMIT + 1024), vec![])
        .await
        .assert_invalid(too_long);
    publish(&app, &arn, &"y".repeat(LIMIT - 1024), vec![])
        .await
        .expect_ok();

    let body = "b".repeat(LIMIT - 8192);
    let bulk = |value: String| {
        vec![attribute(
            "",
            1,
            "bulk",
            "String",
            Some(("StringValue", &value)),
        )]
    };
    publish(&app, &arn, &body, vec![]).await.expect_ok();
    publish(&app, &arn, "tiny", bulk("a".repeat(12_288)))
        .await
        .expect_ok();
    publish(&app, &arn, &body, bulk("a".repeat(12_288)))
        .await
        .assert_invalid(too_long);

    let many = (0..40)
        .map(|index| {
            attribute(
                "",
                index + 1,
                &format!("k{index:02}"),
                "String",
                Some(("StringValue", &"c".repeat(8192))),
            )
        })
        .collect();
    publish(&app, &arn, "small", many)
        .await
        .assert_invalid(too_long);
    publish(&app, &arn, "after-rejections", bulk("small".to_owned()))
        .await
        .expect_ok();
}

/// AWS behavioural: op_confirm_subscription_invalid_token_rejected.py
///
/// Conflict, kept as recorded: the AWS fixture
/// `crates/pubsub/tests/fixtures/aws/query-errors.json` (`invalid_token`,
/// `sns_parity.md` row "Invalid confirmation token") answers an unissued token
/// with `Invalid token`; the script expects `Invalid parameter: Token`. The
/// fixture does not keep its request, so the requests cannot be told apart and
/// Aux keeps the recorded text.
#[tokio::test]
async fn given_unissued_token_when_confirming_then_invalid_parameter_token_and_nothing_created() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "confirm").await;
    call(
        &app,
        &[
            ("Action", "ConfirmSubscription"),
            ("TopicArn", &arn),
            ("Token", &"a".repeat(64)),
        ],
    )
    .await
    .assert_invalid("Invalid token");
    assert!(subscriptions_of(&app, &arn).await.is_empty());
}

/// AWS behavioural: pending_subscription_arn_placeholder_not_resolvable.py (an
/// `https` endpoint stands in for `email`, which Aux does not implement)
#[tokio::test]
async fn given_pending_subscription_when_placeholder_arn_used_then_invalid_parameter() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "pending").await;
    let confirmed = sqs_subscription(&app, &arn, "pending-q", &[]).await;
    assert!(confirmed.starts_with(&format!("{arn}:")), "{confirmed}");

    let endpoint = "https://example.test/pending-hook";
    let pending = subscribe(&app, &arn, "https", endpoint, &[], false).await;
    assert_eq!(
        pending.expect_ok().tag("SubscriptionArn"),
        "pending confirmation"
    );

    let listed = subscriptions_of(&app, &arn).await;
    let entry: Vec<_> = listed
        .iter()
        .filter(|entry| entry["Protocol"] == "https")
        .collect();
    assert_eq!(entry.len(), 1);
    assert_eq!(entry[0]["SubscriptionArn"], "PendingConfirmation");
    assert_eq!(entry[0]["TopicArn"], arn);
    assert_eq!(entry[0]["Endpoint"], endpoint);

    get_subscription(&app, "PendingConfirmation")
        .await
        .assert_invalid(ARN_TOO_SHORT);
    set_subscription(&app, "PendingConfirmation", "RawMessageDelivery", "true")
        .await
        .assert_invalid(ARN_TOO_SHORT);
    let after = subscriptions_of(&app, &arn).await;
    assert_eq!(
        after
            .iter()
            .filter(|entry| entry["SubscriptionArn"] == "PendingConfirmation")
            .count(),
        1
    );
    let attributes = subscription_attributes(&app, &confirmed).await;
    assert_eq!(attributes["PendingConfirmation"], "false");
    assert_eq!(attributes["TopicArn"], arn);
}

/// AWS behavioural: unsubscribe_malformed_arn_fails.py
/// AWS behavioural: unsubscribe_nonexistent_is_idempotent.py
/// AWS behavioural: unsubscribe_removes_subscription.py
/// AWS behavioural: set_subscription_attributes_nonexistent_fails.py
#[tokio::test]
async fn given_subscriptions_when_unsubscribe_is_invalid_or_repeated_then_only_the_requested_subscription_is_removed()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "unsubscribe").await;
    let unknown = format!("{arn}:{}", uuid::Uuid::new_v4());
    for _ in 0..2 {
        unsubscribe(&app, &unknown).await.expect_ok();
    }
    assert!(subscriptions_of(&app, &arn).await.is_empty());
    let removed = sqs_subscription(&app, &arn, "removed", &[]).await;
    let real = sqs_subscription(&app, &arn, "survivor", &[]).await;
    set_subscription(&app, &real, "RawMessageDelivery", "true")
        .await
        .expect_ok();
    unsubscribe(&app, "not-an-arn")
        .await
        .assert_invalid(ARN_TOO_SHORT);
    assert_eq!(
        subscription_attributes(&app, &removed).await["SubscriptionArn"],
        removed
    );
    unsubscribe(&app, &removed).await.expect_ok();
    for missing in [&removed, &unknown] {
        get_subscription(&app, missing)
            .await
            .assert_error("NotFound", SUBSCRIPTION_GONE);
        set_subscription(&app, missing, "RawMessageDelivery", "true")
            .await
            .assert_error("NotFound", SUBSCRIPTION_GONE);
    }
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["SubscriptionArn"], real);
    assert_eq!(
        subscription_attributes(&app, &real).await["RawMessageDelivery"],
        "true"
    );
}

/// AWS behavioural: unsubscribe_pending_subscription_rejected.py (`https`
/// stands in for `email`)
#[tokio::test]
async fn given_pending_subscription_when_unsubscribed_then_invalid_parameter_and_it_stays_pending()
{
    let (app, _state) = fixture().await;
    let arn = topic(&app, "unsub-pending").await;
    let pending = subscribe(&app, &arn, "https", "https://example.test/pend", &[], true)
        .await
        .expect_ok()
        .tag("SubscriptionArn");
    assert!(pending.starts_with(&format!("{arn}:")), "{pending}");
    let confirmed = sqs_subscription(&app, &arn, "unsub-pending-q", &[]).await;

    unsubscribe(&app, &pending).await.assert_invalid(
        "Invalid parameter: SubscriptionArn Reason: Cannot unsubscribe a subscription that is \
         pending confirmation",
    );
    assert_eq!(
        subscription_attributes(&app, &pending).await["PendingConfirmation"],
        "true"
    );

    unsubscribe(&app, &confirmed).await.expect_ok();
    get_subscription(&app, &confirmed)
        .await
        .assert_error("NotFound", SUBSCRIPTION_GONE);
}

/// AWS behavioural: list_topics_and_subscriptions_forged_next_token_rejected.py
/// AWS behavioural: list_subscriptions_by_topic_pagination_exactness.py
/// (garbage token leg)
#[tokio::test]
async fn given_unissued_next_token_when_listing_then_invalid_parameter_next_token() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "forged").await;
    assert!(subscriptions_of(&app, &arn).await.is_empty());
    let forged = "c2ltMnJlYWwtbm90LWEtcmVhbC10b2tlbg==";
    for action in ["ListTopics", "ListSubscriptions"] {
        call(&app, &[("Action", action), ("NextToken", forged)])
            .await
            .assert_invalid("Invalid parameter: NextToken");
    }
    call(
        &app,
        &[
            ("Action", "ListSubscriptionsByTopic"),
            ("TopicArn", &arn),
            ("NextToken", "sim2real-behav-not-a-real-token"),
        ],
    )
    .await
    .assert_invalid("Invalid parameter: NextToken");

    assert!(subscriptions_of(&app, &arn).await.is_empty());
    let subscription = sqs_subscription(&app, &arn, "forged-q", &[]).await;
    assert!(
        call(&app, &[("Action", "ListTopics")])
            .await
            .expect_ok()
            .body
            .contains(&arn)
    );
    let listed = call(&app, &[("Action", "ListSubscriptions")]).await;
    assert!(
        listed.expect_ok().body.contains(&subscription),
        "{}",
        listed.body
    );
}

/// One page walk over `action` with the fixed `form` pairs.
async fn walk(app: &Router, form: &[(&str, &str)]) -> Vec<Vec<HashMap<String, String>>> {
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut pairs: Vec<(String, String)> = form
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        if let Some(token) = &token {
            pairs.push(("NextToken".to_owned(), token.clone()));
        }
        let reply = call_owned(app, pairs).await;
        reply.expect_ok();
        pages.push(members(&reply.body));
        token = reply.token();
        if token.is_none() {
            return pages;
        }
        assert!(pages.len() < 10, "the walk did not end");
    }
}

/// AWS behavioural: list_subscriptions_by_topic_pagination_exactness.py
/// AWS behavioural: list_subscriptions_paginates_and_drops_unsubscribed.py
#[tokio::test]
async fn given_105_subscriptions_when_listed_then_pages_hold_each_once_with_fields_and_drop_unsubscribed()
 {
    const COUNT: usize = 105;
    const PAGE_MAX: usize = 100;
    let (app, _state) = fixture().await;
    let arn = topic(&app, "paging").await;
    let mut endpoints = HashMap::new();
    for index in 0..COUNT {
        let queue = format!("paging-q-{index:03}");
        let subscription = sqs_subscription(&app, &arn, &queue, &[]).await;
        endpoints.insert(subscription, queue_arn(&queue));
    }
    assert_eq!(endpoints.len(), COUNT);
    let mine: Vec<&String> = endpoints.keys().collect();

    let by_topic = walk(
        &app,
        &[("Action", "ListSubscriptionsByTopic"), ("TopicArn", &arn)],
    )
    .await;
    assert!(by_topic.len() >= 2, "{} page(s)", by_topic.len());
    let flat: Vec<&str> = by_topic
        .iter()
        .flatten()
        .map(|entry| entry["SubscriptionArn"].as_str())
        .collect();
    assert_eq!(
        flat.len(),
        COUNT,
        "page sizes {:?}",
        by_topic.iter().map(Vec::len).collect::<Vec<_>>()
    );
    assert_eq!(
        flat.iter().collect::<std::collections::HashSet<_>>().len(),
        COUNT
    );
    for subscription in &mine {
        assert!(flat.contains(&subscription.as_str()));
    }
    let first_again = call(
        &app,
        &[("Action", "ListSubscriptionsByTopic"), ("TopicArn", &arn)],
    )
    .await;
    assert_eq!(
        members(&first_again.expect_ok().body).len(),
        by_topic[0].len()
    );

    let all = walk(&app, &[("Action", "ListSubscriptions")]).await;
    assert_eq!(all.iter().map(Vec::len).sum::<usize>(), COUNT);
    assert!(all.len() >= 2, "{} page(s)", all.len());
    assert!(all.iter().all(|page| page.len() <= PAGE_MAX));
    let listed: Vec<&HashMap<String, String>> = all
        .iter()
        .flatten()
        .filter(|entry| endpoints.contains_key(&entry["SubscriptionArn"]))
        .collect();
    assert_eq!(listed.len(), COUNT);
    for entry in &listed {
        assert_eq!(entry["TopicArn"], arn);
        assert_eq!(entry["Protocol"], "sqs");
        assert_eq!(entry["Owner"], ACCOUNT);
        assert_eq!(entry["Endpoint"], endpoints[&entry["SubscriptionArn"]]);
    }

    let gone = mine.iter().min().unwrap().to_string();
    unsubscribe(&app, &gone).await.expect_ok();
    let after = walk(&app, &[("Action", "ListSubscriptions")]).await;
    assert_eq!(after.iter().map(Vec::len).sum::<usize>(), COUNT - 1);
    let remaining: Vec<&str> = after
        .iter()
        .flatten()
        .map(|entry| entry["SubscriptionArn"].as_str())
        .filter(|subscription| endpoints.contains_key(*subscription))
        .collect();
    assert_eq!(remaining.len(), COUNT - 1);
    assert!(!remaining.contains(&gone.as_str()));
}

/// AWS behavioural: filter_policy_scope_constrains_policy_shape.py (the
/// vocabulary leg) AWS behavioural:
/// Conflict, kept as recorded: the scripts refuse a nested policy under
/// `MessageAttributes` scope (`Filter policy scope MessageAttributes does not
/// support nested filter policy`). Probe A3 (`docs/sqs-sns-aws-probes.md`,
/// "nested object ... with `MessageAttributes` scope", `sns_parity.md` row 24)
/// recorded `200` for the same policy and scope, so Aux accepts it and
/// this test follows the probe.
#[tokio::test]
async fn given_filter_policy_scope_when_unknown_value_set_then_refused_and_nested_policy_follows_the_probe()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "fpscope").await;
    let baseline = r#"{"event":["created"]}"#;
    let nested = r#"{"store":{"city":["seattle"]}}"#;
    let subscription =
        sqs_subscription(&app, &arn, "fpscope-q", &[("FilterPolicy", baseline)]).await;
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(baseline));
    assert_eq!(attributes["FilterPolicyScope"], "MessageAttributes");

    set_subscription(&app, &subscription, "FilterPolicyScope", "MessageHeaders")
        .await
        .assert_invalid(
            "Invalid parameter: FilterPolicyScope: Invalid value [MessageHeaders]. Please use \
             either MessageBody or MessageAttributes",
        );
    assert_eq!(
        subscription_attributes(&app, &subscription).await["FilterPolicyScope"],
        "MessageAttributes"
    );

    set_subscription(&app, &subscription, "FilterPolicyScope", "MessageBody")
        .await
        .expect_ok();
    set_subscription(&app, &subscription, "FilterPolicy", nested)
        .await
        .expect_ok();
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(attributes["FilterPolicyScope"], "MessageBody");
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(nested));

    set_subscription(&app, &subscription, "FilterPolicy", baseline)
        .await
        .expect_ok();
    set_subscription(
        &app,
        &subscription,
        "FilterPolicyScope",
        "MessageAttributes",
    )
    .await
    .expect_ok();
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(attributes["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(baseline));
}

/// AWS behavioural: filter_policy_unknown_operator_rejected.py
#[tokio::test]
async fn given_filter_policy_operators_when_set_then_known_ones_round_trip_and_unknown_ones_are_refused()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "fpops").await;
    let baseline = r#"{"price":[{"numeric":[">",5]}]}"#;
    let subscription = sqs_subscription(&app, &arn, "fpops-q", &[("FilterPolicy", baseline)]).await;

    let cases: FilterPolicyCases = serde_json::from_str(include_str!(
        "../../../fixtures/aws-sns-filter-policy-cases.json"
    ))
    .unwrap();
    for accepted in &cases.accepted {
        set_subscription(&app, &subscription, "FilterPolicy", accepted)
            .await
            .expect_ok();
        let attributes = subscription_attributes(&app, &subscription).await;
        assert_eq!(&attributes["FilterPolicy"], accepted);
    }
    set_subscription(&app, &subscription, "FilterPolicy", baseline)
        .await
        .expect_ok();

    for (policy, message) in &cases.rejected {
        set_subscription(&app, &subscription, "FilterPolicy", policy)
            .await
            .assert_invalid(message);
        let attributes = subscription_attributes(&app, &subscription).await;
        assert_eq!(attributes["FilterPolicy"], baseline);
    }

    let control = r#"{"price":[{"numeric":[">=",10,"<",20]}],"event":["ship"]}"#;
    set_subscription(&app, &subscription, "FilterPolicy", control)
        .await
        .expect_ok();
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(control));
}

/// AWS behavioural:
/// filter_policy_message_body_scope_counts_nested_leaf_keys_toward_the_key_limit.
/// py AWS behavioural: filter_policy_operator_vocabulary_round_trip.py (six-key
/// Subscribe leg) AWS behavioural:
/// subscription_filter_policy_update_and_validation.py
#[tokio::test]
async fn given_filter_policies_when_over_five_keys_or_malformed_then_refused_and_stored_policy_kept()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "fpkeys").await;
    let five = r#"{"order":{"customer":{"tier":["gold"],"region":["eu"]},"total":[{"numeric":[">",0]}]},"source":["web"],"kind":["created"]}"#;
    let six = r#"{"order":{"customer":{"tier":["gold"],"region":["eu"],"vip":["yes"]},"total":[{"numeric":[">",0]}]},"source":["web"],"kind":["created"]}"#;
    let subscription = sqs_subscription(
        &app,
        &arn,
        "fpkeys-q",
        &[("FilterPolicyScope", "MessageBody"), ("FilterPolicy", five)],
    )
    .await;
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(attributes["FilterPolicyScope"], "MessageBody");
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(five));
    set_subscription(&app, &subscription, "FilterPolicy", six)
        .await
        .assert_invalid(
            "Invalid parameter: FilterPolicy: Filter policy can not have more than 5 keys",
        );
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(five));

    let six_flat = r#"{"event":["a"],"store":[{"prefix":"sea"}],"region":[{"suffix":"-west-2"}],"customer_tier":[{"anything-but":"free"}],"channel":[{"anything-but":["fax","pager"]}],"overflow":["anything"]}"#;
    subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("fpkeys-six"),
        &[("FilterPolicy", six_flat)],
        true,
    )
    .await
    .assert_invalid(
        "Invalid parameter: Attributes Reason: FilterPolicy: Filter policy can not have more than \
         5 keys",
    );

    let plain = sqs_subscription(
        &app,
        &arn,
        "fpkeys-plain",
        &[("FilterPolicy", r#"{"event":["created"]}"#)],
    )
    .await;
    set_subscription(
        &app,
        &plain,
        "FilterPolicy",
        r#"{"event":["updated","deleted"]}"#,
    )
    .await
    .expect_ok();
    let updated = subscription_attributes(&app, &plain).await;
    assert_eq!(
        json_of(&updated["FilterPolicy"]),
        json!({"event": ["updated", "deleted"]})
    );
    set_subscription(
        &app,
        &plain,
        "FilterPolicy",
        r#"{"event":"must-be-a-list"}"#,
    )
    .await
    .assert_invalid(
        "Invalid parameter: FilterPolicy: \"event\" must be an object or an array\n at [Source: \
         (String)\"{\"event\":\"must-be-a-list\"}\"; line: 1, column: 11]",
    );
    let kept = subscription_attributes(&app, &plain).await;
    assert_eq!(
        json_of(&kept["FilterPolicy"]),
        json!({"event": ["updated", "deleted"]})
    );
}

/// AWS behavioural:
/// subscribe_with_an_unknown_attribute_rejected_and_creates_nothing.py (the
/// refusal and the empty listing; delivery is in
/// `aws_behavioral_pubsub_tests.rs`)
#[tokio::test]
async fn given_subscribe_with_misspelt_attribute_when_sent_then_invalid_parameter_and_nothing_created()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "unknown-attr").await;
    let policy = r#"{"tier":["gold"]}"#;
    subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("unknown-attr-q"),
        &[("FilterPolicy", policy), ("RawMessgeDelivery", "true")],
        true,
    )
    .await
    .assert_invalid("Invalid parameter: Attributes Reason: Unknown attribute RawMessgeDelivery");
    assert!(subscriptions_of(&app, &arn).await.is_empty());

    let corrected = sqs_subscription(
        &app,
        &arn,
        "unknown-attr-q",
        &[("FilterPolicy", policy), ("RawMessageDelivery", "true")],
    )
    .await;
    let attributes = subscription_attributes(&app, &corrected).await;
    assert_eq!(json_of(&attributes["FilterPolicy"]), json_of(policy));
    assert_eq!(attributes["RawMessageDelivery"], "true");
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["SubscriptionArn"], corrected);
}

/// AWS behavioural: subscribe_same_endpoint_is_idempotent.py
#[tokio::test]
async fn given_repeated_subscribe_when_attributes_differ_then_refused_else_same_arn() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "idempotent").await;
    let first = sqs_subscription(&app, &arn, "idem-q", &[]).await;
    assert_eq!(sqs_subscription(&app, &arn, "idem-q", &[]).await, first);
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);

    let policy = r#"{"event":["created"]}"#;
    subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("idem-q"),
        &[("FilterPolicy", policy)],
        false,
    )
    .await
    .assert_invalid(
        "Invalid parameter: Attributes Reason: Subscription already exists with different \
         attributes",
    );
    assert_eq!(subscriptions_of(&app, &arn).await.len(), 1);
    assert!(
        !subscription_attributes(&app, &first)
            .await
            .contains_key("FilterPolicy")
    );

    let with_policy = sqs_subscription(&app, &arn, "idem-q3", &[("FilterPolicy", policy)]).await;
    assert_eq!(
        sqs_subscription(&app, &arn, "idem-q3", &[("FilterPolicy", policy)]).await,
        with_policy
    );
    // A repeat that omits Attributes is not a difference.
    assert_eq!(
        sqs_subscription(&app, &arn, "idem-q3", &[]).await,
        with_policy
    );
    let attributes = subscription_attributes(&app, &with_policy).await;
    assert_eq!(attributes["FilterPolicy"], policy);

    let other = sqs_subscription(&app, &arn, "idem-q2", &[]).await;
    assert_ne!(other, first);
    assert_ne!(other, with_policy);
    assert_eq!(subscriptions_of(&app, &arn).await.len(), 3);
}

/// AWS behavioural:
/// raw_message_delivery_flag_is_case_insensitive_and_reads_back_lowercase.py
/// (the flag legs; the delivered format is in `aws_behavioral_pubsub_tests.rs`)
/// AWS behavioral/sns__sqs/
/// check_raw_message_delivery_with_a_non_boolean_value_rejected.py
#[tokio::test]
async fn given_raw_message_delivery_flag_when_set_with_other_case_then_lowercase_and_yes_is_refused()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "rawcase").await;
    let subscription = sqs_subscription(&app, &arn, "rawcase-q", &[]).await;
    assert_eq!(
        subscription_attributes(&app, &subscription).await["RawMessageDelivery"],
        "false"
    );
    for (value, error, expected) in [
        ("True", None, "true"),
        ("FALSE", None, "false"),
        (
            "yes",
            Some(
                "Invalid parameter: RawMessageDelivery: Invalid value [yes]. Must be true or \
                 false.",
            ),
            "false",
        ),
    ] {
        let reply = set_subscription(&app, &subscription, "RawMessageDelivery", value).await;
        match error {
            Some(message) => reply.assert_invalid(message),
            None => {
                reply.expect_ok();
            }
        }
        assert_eq!(
            subscription_attributes(&app, &subscription).await["RawMessageDelivery"],
            expected
        );
    }
}

/// AWS behavioural: subscription_redrive_policy_non_sqs_target_rejected.py
/// AWS behavioural: subscription_redrive_policy_round_trip_and_replace.py
#[tokio::test]
async fn given_redrive_policy_when_set_then_queue_targets_replace_and_other_values_are_refused() {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "redrive").await;
    let subscription =
        sqs_subscription(&app, &arn, "redrive-q", &[("RawMessageDelivery", "true")]).await;
    assert!(
        !subscription_attributes(&app, &subscription)
            .await
            .contains_key("RedrivePolicy")
    );

    let policy = |target: &str| json!({"deadLetterTargetArn": target}).to_string();
    set_subscription(&app, &subscription, "RedrivePolicy", &policy(&arn))
        .await
        .assert_invalid(
            "Invalid parameter: RedrivePolicy: deadLetterTargetArn must be a SQS queue",
        );
    assert!(
        !subscription_attributes(&app, &subscription)
            .await
            .contains_key("RedrivePolicy")
    );

    for target in ["redrive-dlq1", "redrive-dlq2"] {
        set_subscription(
            &app,
            &subscription,
            "RedrivePolicy",
            &policy(&queue_arn(target)),
        )
        .await
        .expect_ok();
        let attributes = subscription_attributes(&app, &subscription).await;
        assert_eq!(
            json_of(&attributes["RedrivePolicy"]),
            json!({"deadLetterTargetArn": queue_arn(target)})
        );
    }
    set_subscription(&app, &subscription, "RedrivePolicy", "")
        .await
        .assert_invalid("Invalid parameter: RedrivePolicy: missing required value");
    let attributes = subscription_attributes(&app, &subscription).await;
    assert_eq!(
        json_of(&attributes["RedrivePolicy"]),
        json!({"deadLetterTargetArn": queue_arn("redrive-dlq2")})
    );
    assert_eq!(attributes["RawMessageDelivery"], "true");
}

/// AWS behavioral/sns__sqs/check_subscribe_queue_arn_without_name_rejected.py
/// AWS behavioral/sns__sqs/
/// check_subscribe_with_a_queue_url_instead_of_its_arn_rejected.py
/// AWS behavioral/sns__sqs/
/// check_subscribe_with_an_unsupported_protocol_rejected.py AWS behavioral/
/// sns__sqs/check_subscribe_to_a_nonexistent_topic_rejected.py AWS behavioral/
/// sns__sqs/check_list_subscriptions_by_topic_on_a_nonexistent_topic_rejected.
/// py
#[tokio::test]
async fn given_invalid_queue_subscriptions_when_refused_then_lists_stay_empty_and_control_delivers()
{
    let (app, state) = fixture().await;
    let arn = topic(&app, "cross-subscribe-invalid").await;
    let created = create_queue(&app, "cross-subscribe-invalid").await;
    let url = created["QueueUrl"].as_str().unwrap();
    for endpoint in [url, "arn:aws:sqs:us-east-1:000000000000:"] {
        subscribe(&app, &arn, "sqs", endpoint, &[], true)
            .await
            .assert_invalid("Invalid parameter: SQS endpoint ARN");
        assert!(subscriptions_of(&app, &arn).await.is_empty());
    }
    subscribe(
        &app,
        &arn,
        "bogus",
        &queue_arn("cross-subscribe-invalid"),
        &[],
        true,
    )
    .await
    .assert_invalid("Invalid parameter: Amazon SNS does not support this protocol string: bogus");
    assert!(subscriptions_of(&app, &arn).await.is_empty());
    let absent = format!("arn:aws:sns:us-east-1:{ACCOUNT}:cross-subscribe-absent");
    subscribe(
        &app,
        &absent,
        "sqs",
        &queue_arn("cross-subscribe-invalid"),
        &[],
        true,
    )
    .await
    .assert_not_found(TOPIC_GONE);
    call(
        &app,
        &[
            ("Action", "ListSubscriptionsByTopic"),
            ("TopicArn", &absent),
        ],
    )
    .await
    .assert_not_found(TOPIC_GONE);
    assert!(subscriptions_of(&app, &arn).await.is_empty());
    let sub = sqs_subscription(
        &app,
        &arn,
        "cross-subscribe-invalid",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    assert_eq!(
        subscriptions_of(&app, &arn).await[0]["SubscriptionArn"],
        sub
    );
    publish(&app, &arn, "control", vec![]).await.expect_ok();
    assert_eq!(deliver(&state, 10).await, 1);
    let received = sqs(
        &app,
        "ReceiveMessage",
        json!({"QueueUrl":url,"WaitTimeSeconds":1}),
    )
    .await;
    assert_eq!(received["Messages"][0]["Body"], "control");
}

/// AWS behavioral/sns__sqs/
/// check_protocol_string_is_case_insensitive_and_resolves_to_the_existing_subscription.
/// py
#[tokio::test]
async fn given_existing_sqs_subscription_when_uppercase_protocol_subscribes_then_same_arn_and_lowercase_protocol_are_returned()
 {
    let (app, _state) = fixture().await;
    let arn = topic(&app, "cross-protocol-case").await;
    let original = sqs_subscription(&app, &arn, "cross-protocol-case", &[]).await;
    let repeated = subscribe(
        &app,
        &arn,
        "SQS",
        &queue_arn("cross-protocol-case"),
        &[],
        false,
    )
    .await;
    assert_eq!(repeated.expect_ok().tag("SubscriptionArn"), original);
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["SubscriptionArn"], original);
    assert_eq!(listed[0]["Protocol"], "sqs");
    assert_eq!(
        subscription_attributes(&app, &original).await["Protocol"],
        "sqs"
    );
}

/// AWS behavioral/sns__sqs/
/// check_attribute_cidr_filter_with_prefix_length_32_is_rejected_and_31_delivers_its_pair.
/// py
#[tokio::test]
async fn given_host_cidr_policy_when_subscribe_and_update_are_refused_then_pair_policy_survives_and_only_pair_delivers()
 {
    let (app, state) = fixture().await;
    let arn = topic(&app, "cross-cidr").await;
    for name in ["cross-cidr-control", "cross-cidr-filtered"] {
        create_queue(&app, name).await;
    }
    let control = sqs_subscription(
        &app,
        &arn,
        "cross-cidr-control",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    let host = r#"{"origin":[{"cidr":"192.168.40.7/32"}]}"#;
    let pair = r#"{"origin":[{"cidr":"192.168.40.6/31"}]}"#;
    subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("cross-cidr-filtered"),
        &[("FilterPolicy", host)],
        true,
    )
    .await
    .assert_invalid(
        "Invalid parameter: Attributes Reason: FilterPolicy: IPv4 mask bits must be < 32",
    );
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["SubscriptionArn"], control);
    let filtered = sqs_subscription(
        &app,
        &arn,
        "cross-cidr-filtered",
        &[("RawMessageDelivery", "true"), ("FilterPolicy", pair)],
    )
    .await;
    set_subscription(&app, &filtered, "FilterPolicy", host)
        .await
        .assert_invalid("Invalid parameter: FilterPolicy: IPv4 mask bits must be < 32");
    assert_eq!(
        json_of(&subscription_attributes(&app, &filtered).await["FilterPolicy"]),
        json_of(pair)
    );
    for (label, origin) in [
        ("low", "192.168.40.6"),
        ("high", "192.168.40.7"),
        ("after", "192.168.40.8"),
        ("before", "192.168.40.5"),
    ] {
        publish(
            &app,
            &arn,
            label,
            vec![attribute(
                "",
                1,
                "origin",
                "String",
                Some(("StringValue", origin)),
            )],
        )
        .await
        .expect_ok();
    }
    assert_eq!(deliver(&state, 10).await, 6);
    for (name, wanted) in [
        ("cross-cidr-control", vec!["after", "before", "high", "low"]),
        ("cross-cidr-filtered", vec!["high", "low"]),
    ] {
        let url = sqs(&app, "GetQueueUrl", json!({"QueueName":name})).await;
        let received = sqs(
            &app,
            "ReceiveMessage",
            json!({"QueueUrl":url["QueueUrl"],"MaxNumberOfMessages":10,"WaitTimeSeconds":1}),
        )
        .await;
        let mut bodies: Vec<&str> = received["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["Body"].as_str().unwrap())
            .collect();
        bodies.sort_unstable();
        assert_eq!(bodies, wanted);
    }
}

/// AWS behavioral/sns/
/// check_publish_batch_malformed_group_id_on_a_standard_topic_fails_only_its_entry.
/// py AWS behavioral/sns/
/// check_publish_batch_dedup_id_on_a_standard_topic_fails_only_its_entry_while_publish_refuses_the_call.
/// py AWS behavioral/sns/
/// check_publish_batch_entry_subject_over_100_characters_fails_alone_and_its_sibling_is_delivered.
/// py
#[tokio::test]
async fn given_standard_topic_when_batch_groups_dedup_and_subjects_are_invalid_then_only_valid_siblings_deliver()
 {
    let (app, state) = fixture().await;
    let (arn, url) = create_subscribed_queue(&app, "batch-member-rules", &[]).await;
    let subject = "é".repeat(100);
    let long_group = "g".repeat(128);
    let reply = publish_batch(
        &app,
        &arn,
        &[
            (
                "short",
                "short",
                vec![(format!("{}MessageGroupId", batch_scope(1)), "g".into())],
            ),
            (
                "spaced",
                "refused-space",
                vec![(
                    format!("{}MessageGroupId", batch_scope(2)),
                    "two words".into(),
                )],
            ),
            (
                "longest",
                "longest",
                vec![(
                    format!("{}MessageGroupId", batch_scope(3)),
                    long_group.clone(),
                )],
            ),
            (
                "too-long",
                "refused-length",
                vec![(
                    format!("{}MessageGroupId", batch_scope(4)),
                    format!("{long_group}g"),
                )],
            ),
            (
                "dedup",
                "refused-dedup",
                vec![(
                    format!("{}MessageDeduplicationId", batch_scope(5)),
                    "id".into(),
                )],
            ),
            (
                "fits",
                "fits",
                vec![(format!("{}Subject", batch_scope(6)), subject.clone())],
            ),
            (
                "overlong",
                "refused-subject",
                vec![(format!("{}Subject", batch_scope(7)), format!("{subject}x"))],
            ),
        ],
    )
    .await;
    reply.expect_ok();
    let rows = members(&reply.body);
    let accepted: Vec<_> = rows
        .iter()
        .filter(|r| r.contains_key("MessageId"))
        .collect();
    assert_eq!(
        accepted
            .iter()
            .map(|r| r["Id"].as_str())
            .collect::<Vec<_>>(),
        ["short", "longest", "fits"]
    );
    let failed: Vec<_> = rows.iter().filter(|r| r.contains_key("Code")).collect();
    assert_eq!(failed.len(), 4, "{}", reply.body);
    for row in failed {
        assert_eq!(row["Code"], "InvalidParameter");
        assert_eq!(row["SenderFault"], "true");
        let expected = match row["Id"].as_str() {
            "spaced" | "too-long" => {
                "Invalid parameter: The MessageGroupId parameter can only include alphanumeric and \
                 punctuation characters. 1 to 128 in length"
            }
            "dedup" => {
                "Invalid parameter: MessageDeduplicationId Reason: The request includes \
                 MessageDeduplicationId parameter that is not valid for this topic type"
            }
            "overlong" => "Invalid parameter: Subject",
            other => panic!("unexpected failed id {other}"),
        };
        assert_eq!(row["Message"], expected);
    }
    let mut ids = std::collections::HashSet::new();
    for row in &accepted {
        assert_eq!(
            uuid::Uuid::parse_str(&row["MessageId"])
                .unwrap()
                .to_string(),
            row["MessageId"]
        );
        assert!(ids.insert(row["MessageId"].clone()));
    }
    call(
        &app,
        &[
            ("Action", "Publish"),
            ("TopicArn", &arn),
            ("Message", "refused-single"),
            ("MessageDeduplicationId", "id"),
        ],
    )
    .await
    .assert_invalid(
        "Invalid parameter: MessageDeduplicationId Reason: The request includes \
         MessageDeduplicationId parameter that is not valid for this topic type",
    );
    assert_eq!(deliver(&state, 10).await, 3);
    let received = receive(&app, &url).await;
    let messages = received["Messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    for message in messages {
        let envelope = json_of(message["Body"].as_str().unwrap());
        assert!(ids.contains(envelope["MessageId"].as_str().unwrap()));
        assert!(["short", "longest", "fits"].contains(&envelope["Message"].as_str().unwrap()));
        if envelope["Message"] == "fits" {
            assert_eq!(envelope["Subject"], subject);
        }
        sqs(
            &app,
            "DeleteMessage",
            json!({"QueueUrl":url,"ReceiptHandle":message["ReceiptHandle"]}),
        )
        .await;
    }
    assert_eq!(deliver(&state, 10).await, 0);
    let empty = sqs(
        &app,
        "ReceiveMessage",
        json!({"QueueUrl":url,"WaitTimeSeconds":0}),
    )
    .await;
    assert!(
        empty
            .get("Messages")
            .is_none_or(|m| m.as_array().is_some_and(Vec::is_empty))
    );
}

/// AWS behavioral/sns/check_tag_resource_lifecycle_and_limit.py
/// AWS behavioral/sns/check_tag_resource_reserved_aws_prefix_rejected.py
/// AWS behavioral/sns/check_tag_key_over_128_characters_rejected.py
/// AWS behavioral/sns/
/// check_topic_tags_at_create_overwrite_and_untag_absent_key.py
#[tokio::test]
async fn given_topic_tags_when_rejected_updates_and_legal_replacements_run_then_only_legal_changes_are_stored()
 {
    let (app, _) = fixture().await;
    let arn = call(
        &app,
        &[
            ("Action", "CreateTopic"),
            ("Name", "tag-rules"),
            ("Tags.member.1.Key", "env"),
            ("Tags.member.1.Value", "dev"),
            ("Tags.member.2.Key", "owner"),
            ("Tags.member.2.Value", "team"),
        ],
    )
    .await
    .expect_ok()
    .tag("TopicArn");
    let before = list_tags(&app, &arn).await;
    let mut over_quota = vec![
        ("Action".into(), "TagResource".into()),
        ("ResourceArn".into(), arn.clone()),
    ];
    for i in 1..=50 {
        over_quota.push((format!("Tags.member.{i}.Key"), format!("k{i}")));
        over_quota.push((format!("Tags.member.{i}.Value"), "v".into()));
    }
    call_owned(&app, over_quota).await.assert_error(
        "TagLimitExceeded",
        "Could not complete request: tag quota of per resource exceeded",
    );
    assert_eq!(
        tag_values(&list_tags(&app, &arn).await.body),
        tag_values(&before.body)
    );
    tag_topic(&app, &arn, &[("aws:system", "x"), ("legal", "y")])
        .await
        .assert_invalid(
            "Invalid parameter: Tags Reason: Caller is an end user and not allowed to mutate \
             system tags",
        );
    assert_eq!(
        tag_values(&list_tags(&app, &arn).await.body),
        tag_values(&before.body)
    );
    let too_long = "k".repeat(129);
    let error = tag_topic(&app, &arn, &[(&too_long, "v")]).await;
    error.assert_error(
        "ValidationError",
        &format!(
            "1 validation error detected: Value '{too_long}' at 'tags.1.member.key' failed to \
             satisfy constraint: Member must have length less than or equal to 128"
        ),
    );
    assert_eq!(
        tag_values(&list_tags(&app, &arn).await.body),
        tag_values(&before.body)
    );
    let at_limit = "k".repeat(128);
    tag_topic(
        &app,
        &arn,
        &[("env", "prod"), ("empty", ""), (&at_limit, "v")],
    )
    .await
    .expect_ok();
    untag_topic(&app, &arn, &["owner", "absent"])
        .await
        .expect_ok();
    let listed = list_tags(&app, &arn).await;
    let tags = tag_values(&listed.expect_ok().body);
    assert_eq!(
        tags,
        HashMap::from([
            ("env".into(), "prod".into()),
            ("empty".into(), "".into()),
            (at_limit, "v".into())
        ])
    );
}

/// AWS behavioral/sns/
/// check_publish_by_target_arn_naming_a_topic_delivers_like_topic_arn.py
#[tokio::test]
async fn given_topic_target_arn_when_published_then_notification_matches_the_topic_arn_control() {
    let (app, state) = fixture().await;
    let arn = topic(&app, "target-topic").await;
    let queue = create_queue(&app, "target-topic").await;
    let url = queue["QueueUrl"].as_str().unwrap();
    sqs_subscription(&app, &arn, "target-topic", &[]).await;
    let target = call(
        &app,
        &[
            ("Action", "Publish"),
            ("TargetArn", &arn),
            ("Message", "target"),
        ],
    )
    .await;
    let target_id = target.expect_ok().tag("MessageId");
    call(
        &app,
        &[
            ("Action", "Publish"),
            ("TopicArn", &arn),
            ("TargetArn", &arn),
            ("Message", "refused-both"),
        ],
    )
    .await
    .assert_invalid(
        "Invalid parameter: TopicArn Reason: Both TopicArn and TargetArn specified. Use only one \
         or the other.",
    );
    let control_id = publish(&app, &arn, "control", vec![])
        .await
        .expect_ok()
        .tag("MessageId");
    assert_ne!(target_id, control_id);
    assert_eq!(deliver(&state, 10).await, 2);
    let received = receive(&app, url).await;
    let envelopes: Vec<Value> = received["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| json_of(m["Body"].as_str().unwrap()))
        .collect();
    assert_eq!(envelopes.len(), 2);
    for envelope in envelopes {
        assert_eq!(envelope["TopicArn"], arn);
        assert_eq!(envelope["Type"], "Notification");
        match envelope["Message"].as_str().unwrap() {
            "target" => assert_eq!(envelope["MessageId"], target_id),
            "control" => assert_eq!(envelope["MessageId"], control_id),
            other => panic!("unexpected delivered message {other}"),
        }
    }
}

/// AWS behavioral/sns/
/// check_subject_with_a_line_break_or_control_character_rejected.py
/// AWS behavioral/sns/
/// check_subject_over_100_characters_rejected_and_the_limit_counts_characters.
/// py
#[tokio::test]
async fn given_subject_boundaries_when_published_then_tabs_and_unicode_survive_and_invalid_subjects_never_arrive()
 {
    let (app, state) = fixture().await;
    let (arn, url) = create_subscribed_queue(&app, "subject-characters", &[]).await;
    let wide = "é".repeat(100);
    let over = format!("{wide}é");
    for subject in [
        "",
        "   ",
        "line\nbreak",
        "line\rbreak",
        "ctrl\u{1}x",
        "del\u{7f}x",
        &over,
    ] {
        call(
            &app,
            &[
                ("Action", "Publish"),
                ("TopicArn", &arn),
                ("Message", "refused"),
                ("Subject", subject),
            ],
        )
        .await
        .assert_invalid("Invalid parameter: Subject");
    }
    let mut ids = HashMap::new();
    for subject in ["with\ttab", " leading and trailing ", &wide] {
        let reply = call(
            &app,
            &[
                ("Action", "Publish"),
                ("TopicArn", &arn),
                ("Message", "accepted"),
                ("Subject", subject),
            ],
        )
        .await;
        ids.insert(reply.expect_ok().tag("MessageId"), subject);
    }
    assert_eq!(deliver(&state, 10).await, 3);
    let received = receive(&app, &url).await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 3);
    for message in received["Messages"].as_array().unwrap() {
        let envelope = json_of(message["Body"].as_str().unwrap());
        assert_eq!(envelope["Message"], "accepted");
        assert_eq!(
            envelope["Subject"],
            *ids.get(envelope["MessageId"].as_str().unwrap()).unwrap()
        );
    }
}

/// AWS behavioral/sns/
/// check_confirm_subscription_token_confirms_only_its_own_subscription_whatever_the_topic_arn.
/// py AWS behavioral/sns/
/// check_confirm_subscription_token_is_reusable_until_unsubscribe_then_not_found.
/// py
#[tokio::test]
async fn given_http_confirmation_delivery_when_token_is_replayed_under_another_topic_then_only_its_subscription_changes()
 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/hook", listener.local_addr().unwrap());
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let sink = Router::new()
        .route(
            "/hook",
            axum::routing::post(
                |axum::extract::State(sender): axum::extract::State<
                    tokio::sync::mpsc::UnboundedSender<Value>,
                >,
                 body: String| async move {
                    sender.send(json_of(&body)).unwrap();
                    StatusCode::OK
                },
            ),
        )
        .with_state(sender);
    let server = tokio::spawn(async move { axum::serve(listener, sink).await.unwrap() });
    let (app, state) = fixture().await;
    let a = topic(&app, "confirm-route-a").await;
    let b = topic(&app, "confirm-route-b").await;
    let first = subscribe(&app, &a, "http", &endpoint, &[], true)
        .await
        .expect_ok()
        .tag("SubscriptionArn");
    let second = subscribe(&app, &b, "http", &endpoint, &[], true)
        .await
        .expect_ok()
        .tag("SubscriptionArn");
    publish(&app, &a, "while-pending", vec![]).await.expect_ok();
    let manager = state.pubsub_manager.as_ref().unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 2);
    let mut tokens = HashMap::new();
    for _ in 0..2 {
        let confirmation = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(confirmation["Type"], "SubscriptionConfirmation");
        tokens.insert(
            confirmation["TopicArn"].as_str().unwrap().to_owned(),
            confirmation["Token"].as_str().unwrap().to_owned(),
        );
    }
    assert_ne!(tokens[&a], tokens[&b]);
    for _ in 0..2 {
        let confirmed = call(
            &app,
            &[
                ("Action", "ConfirmSubscription"),
                ("TopicArn", &b),
                ("Token", &tokens[&a]),
            ],
        )
        .await;
        assert_eq!(confirmed.expect_ok().tag("SubscriptionArn"), first);
    }
    assert_eq!(
        subscription_attributes(&app, &first).await["PendingConfirmation"],
        "false"
    );
    assert_eq!(
        subscription_attributes(&app, &second).await["PendingConfirmation"],
        "true"
    );
    assert_eq!(subscriptions_of(&app, &a).await.len(), 1);
    publish(&app, &a, "after-confirm", vec![]).await.expect_ok();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let notification = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(notification["Type"], "Notification");
    assert_eq!(notification["Message"], "after-confirm");
    unsubscribe(&app, &first).await.expect_ok();
    call(
        &app,
        &[
            ("Action", "ConfirmSubscription"),
            ("TopicArn", &a),
            ("Token", &tokens[&a]),
        ],
    )
    .await
    .assert_not_found(SUBSCRIPTION_GONE);
    assert!(subscriptions_of(&app, &a).await.is_empty());
    assert_eq!(
        subscription_attributes(&app, &second).await["PendingConfirmation"],
        "true"
    );
    server.abort();
}

/// AWS behavioral/sns/
/// check_create_topic_maximum_message_size_outside_range_rejected.py
/// AWS behavioral/sns/
/// check_topic_maximum_message_size_round_trip_and_bounds_rejected.py
#[tokio::test]
async fn given_topic_size_boundaries_when_create_or_update_is_refused_then_prior_settings_and_absent_names_are_preserved()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "maximum-state").await;
    assert!(
        !topic_attributes(&app, &arn)
            .await
            .contains_key("MaximumMessageSize")
    );
    set_topic(&app, &arn, "DisplayName", "kept")
        .await
        .expect_ok();
    for good in ["1024", "1048576"] {
        set_topic(&app, &arn, "MaximumMessageSize", good)
            .await
            .expect_ok();
        assert_eq!(
            topic_attributes(&app, &arn).await["MaximumMessageSize"],
            good
        );
    }
    for bad in ["1023", "1048577", "1.5", "abc", "-1"] {
        set_topic(&app, &arn, "MaximumMessageSize", bad)
            .await
            .assert_invalid(&format!(
                "Invalid parameter: MaximumMessageSize: {bad} is not an integer between 1024 and \
                 1048576 bytes"
            ));
        let attributes = topic_attributes(&app, &arn).await;
        assert_eq!(attributes["MaximumMessageSize"], "1048576");
        assert_eq!(attributes["DisplayName"], "kept");
    }
    for bad in ["1023", "1048577"] {
        let name = format!("maximum-refused-{bad}");
        create_topic(&app, &name, &[("MaximumMessageSize", bad)])
            .await
            .assert_invalid(&format!(
                "Invalid parameter: Attributes Reason: MaximumMessageSize: {bad} is not an \
                 integer between 1024 and 1048576 bytes"
            ));
        let absent = format!("arn:aws:sns:us-east-1:{ACCOUNT}:{name}");
        get_topic(&app, &absent).await.assert_not_found(TOPIC_GONE);
        let made = create_topic(&app, &name, &[("MaximumMessageSize", "1024")]).await;
        assert_eq!(made.expect_ok().tag("TopicArn"), absent);
    }
}

/// AWS behavioral/sns/check_create_topic_idempotent_and_conflict.py
/// AWS behavioral/sns/
/// check_create_topic_with_an_unheld_attribute_is_refused_and_leaves_the_topic_unchanged.
/// py AWS behavioral/sns/check_topic_create_idempotent_by_name.py
/// AWS behavioral/sns/check_delete_topic_cascades_subscriptions.py
/// AWS behavioral/sns/check_delete_topic_then_recreate_starts_fresh.py
#[tokio::test]
async fn given_topic_lifecycle_when_conflicting_create_and_delete_recreate_run_then_identity_and_fresh_state_are_preserved()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "topic-lifecycle").await;
    assert_eq!(topic(&app, "topic-lifecycle").await, arn);
    create_topic(&app, "topic-lifecycle", &[("DisplayName", "different")])
        .await
        .assert_invalid(
            "Invalid parameter: Attributes Reason: Topic already exists with different attributes",
        );
    assert_eq!(topic_attributes(&app, &arn).await["DisplayName"], "");
    let first = sqs_subscription(&app, &arn, "topic-lifecycle-one", &[]).await;
    let second = sqs_subscription(&app, &arn, "topic-lifecycle-two", &[]).await;
    set_topic(&app, &arn, "DisplayName", "original")
        .await
        .expect_ok();
    let same = create_topic(&app, "topic-lifecycle", &[("DisplayName", "original")]).await;
    assert_eq!(same.expect_ok().tag("TopicArn"), arn);
    create_topic(&app, "topic-lifecycle", &[("DisplayName", "different")])
        .await
        .assert_invalid(
            "Invalid parameter: Attributes Reason: Topic already exists with different attributes",
        );
    assert_eq!(
        topic_attributes(&app, &arn).await["DisplayName"],
        "original"
    );
    delete_topic(&app, &arn).await.expect_ok();
    for sub in [&first, &second] {
        get_subscription(&app, sub)
            .await
            .assert_not_found(SUBSCRIPTION_GONE);
    }
    let listed = call(&app, &[("Action", "ListSubscriptions")]).await;
    assert!(members(&listed.expect_ok().body).is_empty());
    delete_topic(&app, &arn).await.expect_ok();
    get_topic(&app, &arn).await.assert_not_found(TOPIC_GONE);
    let recreated = create_topic(&app, "topic-lifecycle", &[("DisplayName", "different")]).await;
    assert_eq!(recreated.expect_ok().tag("TopicArn"), arn);
    assert_eq!(
        topic_attributes(&app, &arn).await["DisplayName"],
        "different"
    );
    assert!(subscriptions_of(&app, &arn).await.is_empty());
    for sub in [&first, &second] {
        get_subscription(&app, sub)
            .await
            .assert_not_found(SUBSCRIPTION_GONE);
    }
    let fresh = sqs_subscription(&app, &arn, "topic-lifecycle-one", &[]).await;
    assert_ne!(fresh, first);
}

/// AWS behavioral/sns/check_tag_resource_nonexistent_topic_fails.py
/// AWS behavioral/sns/check_untag_resource_nonexistent_topic_fails.py
/// AWS behavioral/sns/check_concurrent_tag_resource_distinct_keys_all_retained.
/// py
#[tokio::test]
async fn given_topic_tags_when_writers_race_and_topic_is_recreated_then_keys_survive_and_missing_resources_are_distinct()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "tag-lifecycle").await;
    let mut writers = tokio::task::JoinSet::new();
    for index in 0..12 {
        let app = app.clone();
        let arn = arn.clone();
        writers.spawn(async move {
            tag_topic(&app, &arn, &[(&format!("key-{index}"), &index.to_string())])
                .await
                .expect_ok();
        });
    }
    while let Some(result) = writers.join_next().await {
        result.unwrap();
    }
    let listed = list_tags(&app, &arn).await;
    let tags = tag_values(&listed.expect_ok().body);
    assert_eq!(
        tags,
        (0..12)
            .map(|i| (format!("key-{i}"), i.to_string()))
            .collect()
    );
    untag_topic(&app, &arn, &["key-0"]).await.expect_ok();
    let listed = list_tags(&app, &arn).await;
    assert!(!tag_values(&listed.expect_ok().body).contains_key("key-0"));
    delete_topic(&app, &arn).await.expect_ok();
    for action in ["TagResource", "UntagResource", "ListTagsForResource"] {
        let reply = call(
            &app,
            &[
                ("Action", action),
                ("ResourceArn", &arn),
                ("Tags.member.1.Key", "new"),
                ("Tags.member.1.Value", "v"),
                ("TagKeys.member.1", "key-1"),
            ],
        )
        .await;
        reply.assert_error("ResourceNotFound", "Resource does not exist");
        assert_eq!(reply.status, StatusCode::NOT_FOUND);
    }
    assert_eq!(topic(&app, "tag-lifecycle").await, arn);
    assert!(tag_values(&list_tags(&app, &arn).await.expect_ok().body).is_empty());
    tag_topic(&app, &arn, &[("new", "v")]).await.expect_ok();
    untag_topic(&app, &arn, &["new"]).await.expect_ok();
    assert!(tag_values(&list_tags(&app, &arn).await.expect_ok().body).is_empty());
}

/// AWS behavioral/sns/check_get_subscription_attributes_malformed_id_rejected.
/// py AWS behavioral/sns/check_get_topic_attributes_malformed_arn_rejected.py
/// AWS behavioral/sns/check_list_subscriptions_by_topic_malformed_arn_rejected.
/// py AWS behavioral/sns/check_op_create_topic_invalid_name_rejected.py
/// AWS behavioral/sns/
/// check_op_set_subscription_attributes_invalid_name_rejected.py
/// AWS behavioral/sns/check_topic_set_attribute_immutable_rejected.py
#[tokio::test]
async fn given_management_resources_when_names_arns_and_read_only_attributes_are_refused_then_lists_and_settings_stay_unchanged()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "management-invalid").await;
    let sub = sqs_subscription(
        &app,
        &arn,
        "management-invalid",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    let topic_before = topic_attributes(&app, &arn).await;
    let sub_before = subscription_attributes(&app, &sub).await;
    for action in ["GetTopicAttributes", "ListSubscriptionsByTopic"] {
        call(&app, &[("Action", action), ("TopicArn", "not-an-arn")])
            .await
            .assert_invalid(
                "Invalid parameter: TopicArn Reason: An ARN must have at least 6 elements, not 1",
            );
    }
    get_subscription(&app, "not-an-arn")
        .await
        .assert_invalid(ARN_TOO_SHORT);
    set_subscription(&app, &sub, "TopicArn", "changed")
        .await
        .assert_invalid("Invalid parameter: AttributeName");
    set_topic(&app, &arn, "FifoTopic", "true")
        .await
        .assert_invalid("Invalid parameter: AttributeName");
    assert_eq!(topic_attributes(&app, &arn).await, topic_before);
    assert_eq!(subscription_attributes(&app, &sub).await, sub_before);
    for name in ["invalid.name".to_owned(), "n".repeat(257)] {
        call(&app, &[("Action", "CreateTopic"), ("Name", &name)])
            .await
            .assert_invalid("Invalid parameter: Topic Name");
    }
    let listed = call(&app, &[("Action", "ListTopics")]).await;
    assert_eq!(members(&listed.expect_ok().body).len(), 1);
    assert_eq!(subscriptions_of(&app, &arn).await.len(), 1);
    set_topic(&app, &arn, "DisplayName", "control")
        .await
        .expect_ok();
    assert_eq!(topic_attributes(&app, &arn).await["DisplayName"], "control");
}

/// AWS behavioral/sns/
/// check_number_attribute_beyond_the_precision_or_scale_bounds_rejected.py
#[tokio::test]
async fn given_number_attribute_extremes_when_published_then_precision_and_scale_errors_precede_verbatim_delivery()
 {
    let (app, state) = fixture().await;
    let (arn, url) = create_subscribed_queue(&app, "number-extremes", &[]).await;
    let cases: NumberAttributeCases = serde_json::from_str(include_str!(
        "../../../fixtures/aws-sns-number-attribute-cases.json"
    ))
    .unwrap();
    for (values, requirement) in [
        (&cases.precision, "must have less than 38 precision digits."),
        (&cases.scale, "scale must be 10^-128 and 10^126."),
    ] {
        for value in values {
            publish(
                &app,
                &arn,
                "refused",
                vec![attribute(
                    "",
                    1,
                    "n",
                    "Number",
                    Some(("StringValue", value)),
                )],
            )
            .await
            .assert_error(
                "ParameterValueInvalid",
                &format!("Message attribute 'n' number value [{value}] {requirement}"),
            );
        }
    }
    let accepted = &cases.accepted;
    for value in accepted {
        publish(
            &app,
            &arn,
            value,
            vec![attribute(
                "",
                1,
                "n",
                "Number",
                Some(("StringValue", value)),
            )],
        )
        .await
        .expect_ok();
    }
    assert_eq!(deliver(&state, 20).await, accepted.len());
    let mut messages = Vec::new();
    while messages.len() < accepted.len() {
        let received = receive(&app, &url).await;
        let batch = received["Messages"].as_array().unwrap();
        assert!(!batch.is_empty());
        messages.extend(batch.iter().cloned());
    }
    assert_eq!(messages.len(), accepted.len());
    let mut seen = std::collections::HashSet::new();
    for message in messages {
        let envelope = json_of(message["Body"].as_str().unwrap());
        let value = envelope["Message"].as_str().unwrap();
        assert!(accepted.iter().any(|accepted| accepted == value));
        assert!(seen.insert(value.to_owned()));
        assert_eq!(
            envelope["MessageAttributes"]["n"],
            json!({"Type":"Number","Value":value})
        );
    }
}

/// AWS behavioral/sns/check_publish_batch_duplicate_ids_rejected.py
/// AWS behavioral/sns/
/// check_publish_batch_entry_id_over_80_characters_or_with_invalid_characters_rejected.
/// py AWS behavioral/sns/check_publish_batch_too_many_entries_rejected.py
/// AWS behavioral/sns/
/// check_publish_batch_aggregate_size_at_the_exact_262144_byte_boundary.py
/// AWS behavioral/sns/
/// check_publish_batch_too_long_in_aggregate_rejected_and_nothing_delivered.py
/// AWS behavioral/sns/
/// check_publish_batch_empty_message_entries_fail_per_entry_even_when_no_entry_succeeds.
/// py AWS behavioral/sns/check_publish_batch_success_delivery.py
#[tokio::test]
async fn given_batch_envelope_and_entry_boundaries_when_rejected_then_only_the_repaired_batches_reach_the_queue()
 {
    let (app, state) = fixture().await;
    let (arn, url) =
        create_subscribed_queue(&app, "batch-boundaries", &[("RawMessageDelivery", "true")]).await;
    publish_batch(
        &app,
        &arn,
        &[
            ("same", "refused-duplicate-a", vec![]),
            ("same", "refused-duplicate-b", vec![]),
        ],
    )
    .await
    .assert_error(
        "BatchEntryIdsNotDistinct",
        "Two or more batch entries in the request have the same Id.",
    );
    let long = "a".repeat(81);
    publish_batch(
        &app,
        &arn,
        &[
            ("good", "refused-id-sibling", vec![]),
            (&long, "refused-id", vec![]),
        ],
    )
    .await
    .assert_error(
        "InvalidBatchEntryId",
        &format!("The Id of a batch entry in the batch request is too long: {long}"),
    );
    publish_batch(
        &app,
        &arn,
        &[
            ("good", "refused-character-sibling", vec![]),
            ("has.period", "refused-character", vec![]),
        ],
    )
    .await
    .assert_error(
        "InvalidBatchEntryId",
        "The Id of a batch entry in the batch request contains an impermissible character: \
         has.period",
    );
    let ids: Vec<_> = (0..11).map(|i| format!("entry-{i}")).collect();
    let too_many: Vec<BatchEntry<'_>> = ids
        .iter()
        .map(|id| (id.as_str(), "refused-count", vec![]))
        .collect();
    publish_batch(&app, &arn, &too_many).await.assert_error(
        "TooManyEntriesInBatchRequest",
        "The batch request contains more entries than permissible.",
    );
    let half = "x".repeat(131072);
    let over = format!("{half}x");
    publish_batch(&app, &arn, &[("a", &half, vec![]), ("b", &over, vec![])])
        .await
        .assert_error(
            "BatchRequestTooLong",
            "The length of all the messages put together is more than the limit.",
        );
    let all_empty = publish_batch(
        &app,
        &arn,
        &[("blank-a", "", vec![]), ("blank-b", "", vec![])],
    )
    .await;
    assert!(all_empty.expect_ok().body.contains("<Successful/>"));
    let rows = members(&all_empty.body);
    assert_eq!(
        rows.iter().map(|r| r["Id"].as_str()).collect::<Vec<_>>(),
        ["blank-a", "blank-b"]
    );
    for row in rows {
        assert_eq!(row["Code"], "InvalidParameter");
        assert_eq!(row["Message"], "Invalid parameter: Empty message");
        assert_eq!(row["SenderFault"], "true");
    }
    let manager = state.pubsub_manager.as_ref().unwrap();
    assert_eq!(manager.process_due_deliveries(32).await.unwrap(), 0);
    let accepted_ids = [
        format!("{}-", "a".repeat(79)),
        format!("{}_", "b".repeat(79)),
    ];
    let repaired_ids = publish_batch(
        &app,
        &arn,
        &[
            (&accepted_ids[0], "accepted-long-id-a", vec![]),
            (&accepted_ids[1], "accepted-long-id-b", vec![]),
        ],
    )
    .await;
    assert_eq!(
        members(&repaired_ids.expect_ok().body)
            .iter()
            .map(|r| r["Id"].as_str())
            .collect::<Vec<_>>(),
        accepted_ids.iter().map(String::as_str).collect::<Vec<_>>()
    );
    let exact = publish_batch(&app, &arn, &[("a", &half, vec![]), ("b", &half, vec![])]).await;
    assert_eq!(members(&exact.expect_ok().body).len(), 2);
    let markers: Vec<_> = (0..10).map(|i| format!("accepted-{i}")).collect();
    let ten: Vec<BatchEntry<'_>> = ids
        .iter()
        .zip(&markers)
        .map(|(id, body)| (id.as_str(), body.as_str(), vec![]))
        .collect();
    let ten_reply = publish_batch(&app, &arn, &ten).await;
    assert_eq!(members(&ten_reply.expect_ok().body).len(), 10);
    let mixed = publish_batch(
        &app,
        &arn,
        &[
            ("blank-c", "", vec![]),
            ("filled", "accepted-filled", vec![]),
        ],
    )
    .await;
    let mixed_rows = members(&mixed.expect_ok().body);
    assert_eq!(
        mixed_rows
            .iter()
            .filter(|r| r.contains_key("MessageId"))
            .map(|r| r["Id"].as_str())
            .collect::<Vec<_>>(),
        ["filled"]
    );
    assert_eq!(
        mixed_rows
            .iter()
            .filter(|r| r.contains_key("Code"))
            .map(|r| r["Id"].as_str())
            .collect::<Vec<_>>(),
        ["blank-c"]
    );
    let mut message_ids = std::collections::HashSet::new();
    for reply in [&repaired_ids, &exact, &ten_reply, &mixed] {
        for row in members(&reply.body)
            .into_iter()
            .filter(|row| row.contains_key("MessageId"))
        {
            assert_eq!(
                uuid::Uuid::parse_str(&row["MessageId"])
                    .unwrap()
                    .to_string(),
                row["MessageId"]
            );
            assert!(message_ids.insert(row["MessageId"].clone()));
        }
    }
    assert_eq!(message_ids.len(), 15);
    assert_eq!(manager.process_due_deliveries(32).await.unwrap(), 15);
    let mut bodies = Vec::new();
    while bodies.len() < 15 {
        let received = receive(&app, &url).await;
        let messages = received["Messages"].as_array().unwrap();
        assert!(!messages.is_empty());
        for message in messages {
            bodies.push(message["Body"].as_str().unwrap().to_owned());
            sqs(
                &app,
                "DeleteMessage",
                json!({"QueueUrl":url,"ReceiptHandle":message["ReceiptHandle"]}),
            )
            .await;
        }
    }
    let mut expected = markers;
    expected.extend([
        "accepted-long-id-a".into(),
        "accepted-long-id-b".into(),
        half.clone(),
        half,
        "accepted-filled".into(),
    ]);
    bodies.sort_unstable();
    expected.sort_unstable();
    assert_eq!(bodies, expected);
    assert_eq!(manager.process_due_deliveries(32).await.unwrap(), 0);
    let empty = sqs(
        &app,
        "ReceiveMessage",
        json!({"QueueUrl":url,"WaitTimeSeconds":0}),
    )
    .await;
    assert!(
        empty
            .get("Messages")
            .is_none_or(|messages| messages.as_array().is_some_and(Vec::is_empty))
    );
}

/// AWS behavioral/sns/check_publish_non_bmp_message_attribute_value_rejected.py
/// AWS behavioral/sns/check_publish_empty_message_fails.py
#[tokio::test]
async fn given_astral_attribute_and_empty_message_when_refused_then_unicode_body_and_bmp_attribute_control_arrive_unchanged()
 {
    let (app, state) = fixture().await;
    let (arn, url) = create_subscribed_queue(&app, "unicode-admission", &[]).await;
    let refused = publish(
        &app,
        &arn,
        "refused-astral",
        vec![attribute(
            "",
            1,
            "tag",
            "String",
            Some(("StringValue", "bad-😀")),
        )],
    )
    .await;
    assert_eq!(refused.status, StatusCode::BAD_REQUEST);
    assert_eq!(refused.error().0, "InvalidParameter");
    publish(&app, &arn, "", vec![])
        .await
        .assert_invalid("Invalid parameter: Empty message");
    let body = "control-😀-雪";
    let reply = publish(
        &app,
        &arn,
        body,
        vec![attribute(
            "",
            1,
            "tag",
            "String",
            Some(("StringValue", "ok-雪")),
        )],
    )
    .await;
    let id = reply.expect_ok().tag("MessageId");
    assert_eq!(deliver(&state, 10).await, 1);
    let received = receive(&app, &url).await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
    let envelope = json_of(received["Messages"][0]["Body"].as_str().unwrap());
    assert_eq!(envelope["MessageId"], id);
    assert_eq!(envelope["Message"], body);
    assert_eq!(
        envelope["MessageAttributes"]["tag"],
        json!({"Type":"String","Value":"ok-雪"})
    );
}

/// AWS behavioral/sns/
/// check_topic_arn_of_another_region_rejected_by_a_regional_endpoint.py
/// AWS behavioral/sns__sqs/
/// check_list_subscriptions_by_topic_with_another_regions_topic_arn_rejected.py
#[tokio::test]
async fn given_foreign_region_topic_arn_when_read_publish_and_subscribe_are_refused_then_local_topic_remains_usable()
 {
    let (app, _) = fixture().await;
    let local = topic(&app, "regional-topic").await;
    let foreign = local.replace(":us-east-1:", ":us-west-2:");
    call(
        &app,
        &[
            ("Action", "ListSubscriptionsByTopic"),
            ("TopicArn", &foreign),
        ],
    )
    .await
    .assert_invalid("Invalid parameter: TopicArn");
    get_topic(&app, &foreign)
        .await
        .assert_invalid("Invalid parameter: TopicArn");
    publish(&app, &foreign, "refused-foreign", vec![])
        .await
        .assert_invalid("Invalid parameter: TopicArn");
    subscribe(
        &app,
        &foreign,
        "sqs",
        &queue_arn("regional-topic"),
        &[],
        true,
    )
    .await
    .assert_invalid("Invalid parameter: TopicArn");
    assert!(subscriptions_of(&app, &local).await.is_empty());
    assert_eq!(topic_attributes(&app, &local).await["TopicArn"], local);
    publish(&app, &local, "local-control", vec![])
        .await
        .expect_ok();
    let sub = sqs_subscription(&app, &local, "regional-topic", &[]).await;
    call(
        &app,
        &[
            ("Action", "ListSubscriptionsByTopic"),
            ("TopicArn", &foreign),
        ],
    )
    .await
    .assert_invalid("Invalid parameter: TopicArn");
    assert_eq!(subscriptions_of(&app, &local).await.len(), 1);
    assert_eq!(
        subscriptions_of(&app, &local).await[0]["SubscriptionArn"],
        sub
    );
}

/// AWS behavioral/sns/
/// check_filter_policy_scope_switch_away_from_message_body_rejected_while_policy_is_nested.
/// py Direct policy assignment under MessageAttributes remains the captured A3
/// contract.
#[tokio::test]
async fn given_nested_body_policy_when_scope_switch_is_refused_then_policy_and_scope_stay_until_a_flat_replacement()
 {
    let (app, state) = fixture().await;
    let arn = topic(&app, "nested-scope-transition").await;
    let queue = create_queue(&app, "nested-scope-transition").await;
    let url = queue["QueueUrl"].as_str().unwrap();
    let nested = r#"{"store":{"city":["seattle"]}}"#;
    let flat = r#"{"event":["created"]}"#;
    let sub = sqs_subscription(
        &app,
        &arn,
        "nested-scope-transition",
        &[
            ("FilterPolicyScope", "MessageBody"),
            ("FilterPolicy", nested),
        ],
    )
    .await;
    let before = subscription_attributes(&app, &sub).await;
    set_subscription(&app, &sub, "FilterPolicyScope", "MessageAttributes")
        .await
        .assert_invalid(
            "Invalid parameter: Filter policy scope MessageAttributes does not support nested \
             filter policy",
        );
    assert_eq!(subscription_attributes(&app, &sub).await, before);
    set_subscription(&app, &sub, "FilterPolicy", flat)
        .await
        .expect_ok();
    set_subscription(&app, &sub, "FilterPolicyScope", "MessageAttributes")
        .await
        .expect_ok();
    let after = subscription_attributes(&app, &sub).await;
    assert_eq!(after["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(json_of(&after["FilterPolicy"]), json_of(flat));
    set_subscription(&app, &sub, "FilterPolicy", nested)
        .await
        .expect_ok();
    let assigned = subscription_attributes(&app, &sub).await;
    assert_eq!(assigned["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(json_of(&assigned["FilterPolicy"]), json_of(nested));
    let body = r#"{"store":{"city":"seattle"}}"#;
    publish(
        &app,
        &arn,
        body,
        vec![attribute(
            "",
            1,
            "store",
            "String",
            Some(("StringValue", r#"{"city":"seattle"}"#)),
        )],
    )
    .await
    .expect_ok();
    let manager = state.pubsub_manager.as_ref().unwrap();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 0);
    set_subscription(&app, &sub, "FilterPolicyScope", "MessageBody")
        .await
        .expect_ok();
    publish(&app, &arn, body, vec![]).await.expect_ok();
    assert_eq!(manager.process_due_deliveries(10).await.unwrap(), 1);
    let received = sqs(
        &app,
        "ReceiveMessage",
        json!({"QueueUrl":url,"WaitTimeSeconds":0}),
    )
    .await;
    assert_eq!(
        json_of(received["Messages"][0]["Body"].as_str().unwrap())["Message"],
        body
    );
}

/// AWS behavioral/sns/
/// check_confirmed_sqs_subscription_attributes_and_listing_agree_field_for_field.
/// py AWS behavioral/sns/check_subscribe_sqs_auto_confirms.py
/// AWS behavioral/sns/
/// check_op_set_subscription_attributes_filter_policy_roundtrip.py Trusted AWS
/// principal/authentication claims are excluded.
#[tokio::test]
async fn given_auto_confirmed_subscriptions_when_read_and_filtered_then_supported_attributes_and_listing_fields_agree()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "subscription-fields").await;
    let plain = subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("subscription-fields-plain"),
        &[],
        false,
    )
    .await
    .expect_ok()
    .tag("SubscriptionArn");
    assert!(plain.starts_with(&format!("{arn}:")));
    let raw = sqs_subscription(
        &app,
        &arn,
        "subscription-fields-raw",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    let base = HashMap::from([
        ("SubscriptionArn".into(), plain.clone()),
        ("TopicArn".into(), arn.clone()),
        ("Endpoint".into(), queue_arn("subscription-fields-plain")),
        ("Protocol".into(), "sqs".into()),
        ("Owner".into(), ACCOUNT.into()),
        ("PendingConfirmation".into(), "false".into()),
        ("RawMessageDelivery".into(), "false".into()),
    ]);
    assert_eq!(subscription_attributes(&app, &plain).await, base);
    let mut raw_expected = base.clone();
    raw_expected.extend([
        ("SubscriptionArn".into(), raw.clone()),
        ("Endpoint".into(), queue_arn("subscription-fields-raw")),
        ("RawMessageDelivery".into(), "true".into()),
    ]);
    assert_eq!(subscription_attributes(&app, &raw).await, raw_expected);
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 2);
    for row in listed {
        let attributes = if row["SubscriptionArn"] == plain {
            &base
        } else {
            assert_eq!(row["SubscriptionArn"], raw);
            &raw_expected
        };
        let expected: HashMap<_, _> = [
            "SubscriptionArn",
            "TopicArn",
            "Endpoint",
            "Protocol",
            "Owner",
        ]
        .into_iter()
        .map(|key| (key.to_owned(), attributes[key].clone()))
        .collect();
        assert_eq!(row, expected);
    }
    let policy = r#"{"kind":["wanted"]}"#;
    set_subscription(&app, &plain, "FilterPolicy", policy)
        .await
        .expect_ok();
    let stored = subscription_attributes(&app, &plain).await;
    assert_eq!(stored.len(), base.len() + 2);
    assert_eq!(stored["FilterPolicyScope"], "MessageAttributes");
    assert_eq!(json_of(&stored["FilterPolicy"]), json_of(policy));
    set_subscription(&app, &plain, "FilterPolicy", "")
        .await
        .expect_ok();
    assert_eq!(subscription_attributes(&app, &plain).await, base);
}

/// AWS behavioral/sns/
/// check_filter_policy_scope_set_without_a_policy_is_hidden_until_a_policy_is_set.
/// py
#[tokio::test]
async fn given_scope_without_a_policy_when_a_policy_is_added_later_then_hidden_scope_controls_real_body_delivery()
 {
    let (app, state) = fixture().await;
    let arn = topic(&app, "hidden-filter-scope").await;
    let mut queues = Vec::new();
    for name in [
        "hidden-filter-later",
        "hidden-filter-early",
        "hidden-filter-twin",
    ] {
        let created = create_queue(&app, name).await;
        queues.push(created["QueueUrl"].as_str().unwrap().to_owned());
    }
    let later = sqs_subscription(
        &app,
        &arn,
        "hidden-filter-later",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    let early = sqs_subscription(
        &app,
        &arn,
        "hidden-filter-early",
        &[
            ("RawMessageDelivery", "true"),
            ("FilterPolicyScope", "MessageBody"),
        ],
    )
    .await;
    sqs_subscription(
        &app,
        &arn,
        "hidden-filter-twin",
        &[("RawMessageDelivery", "true")],
    )
    .await;
    set_subscription(&app, &later, "FilterPolicyScope", "MessageBody")
        .await
        .expect_ok();
    let policy = r#"{"kind":["wanted"]}"#;
    for sub in [&later, &early] {
        assert!(
            !subscription_attributes(&app, sub)
                .await
                .keys()
                .any(|key| key.starts_with("Filter"))
        );
        set_subscription(&app, sub, "FilterPolicy", policy)
            .await
            .expect_ok();
        let stored = subscription_attributes(&app, sub).await;
        assert_eq!(stored["FilterPolicyScope"], "MessageBody");
        assert_eq!(json_of(&stored["FilterPolicy"]), json_of(policy));
    }
    let by_attribute = r#"{"kind":"unwanted","id":"by-attribute"}"#;
    let by_body = r#"{"kind":"wanted","id":"by-body"}"#;
    publish(
        &app,
        &arn,
        by_attribute,
        vec![attribute(
            "",
            1,
            "kind",
            "String",
            Some(("StringValue", "wanted")),
        )],
    )
    .await
    .expect_ok();
    publish(&app, &arn, by_body, vec![]).await.expect_ok();
    assert_eq!(deliver(&state, 10).await, 4);
    for (index, url) in queues.iter().enumerate() {
        let received = receive(&app, url).await;
        let mut bodies: Vec<_> = received["Messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["Body"].as_str().unwrap())
            .collect();
        bodies.sort_unstable();
        if index < 2 {
            assert_eq!(bodies, [by_body]);
        } else {
            let mut expected = [by_attribute, by_body];
            expected.sort_unstable();
            assert_eq!(bodies, expected);
        }
    }
}

/// AWS behavioral/sns/check_subscribe_invalid_filter_policy_fails.py
#[tokio::test]
async fn given_valid_filter_subscription_when_malformed_json_subscribe_is_refused_then_its_exact_error_and_old_state_survive()
 {
    let (app, _) = fixture().await;
    let arn = topic(&app, "invalid-filter-json").await;
    let policy = r#"{"event":["created"]}"#;
    let sub = sqs_subscription(
        &app,
        &arn,
        "invalid-filter-json",
        &[("FilterPolicy", policy)],
    )
    .await;
    let before = subscription_attributes(&app, &sub).await;
    let rejected = subscribe(
        &app,
        &arn,
        "sqs",
        &queue_arn("invalid-filter-json"),
        &[("FilterPolicy", "this-is-not-json")],
        true,
    )
    .await;
    rejected.assert_invalid(
        "Invalid parameter: Attributes Reason: FilterPolicy: failed to parse JSON. Unrecognized \
         token 'this': was expecting (JSON String, Number, Array, Object or token 'null', 'true' \
         or 'false')\n at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` \
         disabled); line: 1, column: 1]",
    );
    assert_eq!(rejected.status, StatusCode::BAD_REQUEST);
    for (bad, message) in [
        (
            "{nope",
            "Invalid parameter: FilterPolicy: failed to parse JSON. Unexpected character ('n' \
             (code 110)): was expecting double-quote to start field name\n at [Source: REDACTED \
             (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 2]",
        ),
        (
            "[1]",
            "Invalid parameter: FilterPolicy: Filter is not an object\n at [Source: \
             (String)\"[1]\"; line: 1, column: 2]",
        ),
    ] {
        set_subscription(&app, &sub, "FilterPolicy", bad)
            .await
            .assert_invalid(message);
        assert_eq!(subscription_attributes(&app, &sub).await, before);
    }
    assert_eq!(subscription_attributes(&app, &sub).await, before);
    let listed = subscriptions_of(&app, &arn).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["SubscriptionArn"], sub);
}
