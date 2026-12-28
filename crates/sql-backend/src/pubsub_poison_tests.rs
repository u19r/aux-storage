//! Review D4 and W3S (iv) on SQLite: a state row or a payload that does not
//! decode is set aside one hour in the claim with its bytes unchanged, and a
//! node that decodes it later claims it once.

use std::collections::{BTreeMap, HashMap};

use pubsub_provider::{
    AskMode, ClaimTerms, ClaimedDelivery, CreateTopicRequest, DeliveryClaimRequest,
    DeliveryRecordId, DestinationAsk, DestinationKey, PublishRequest, PubsubMessageId, PubsubPort,
    PubsubProvider, SubscribeRequest, Subscription, SubscriptionProtocol, Topic, TopicName,
};
use storage_types::{AttemptMode, AttemptPlan, Clock, DeadlineClass, MessagingIdentity};

use crate::{SqlAttempt, SqlLayout, SqlStatement, SqlValue};

#[tokio::test]
async fn given_undecodable_state_and_payload_when_claimed_then_due_moves_and_later_delivers() {
    let backend = crate::sqlite::SqliteBackend::initialize(
        ":memory:",
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store = crate::SqlStore::initialize_schema(
        backend,
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    let identity = MessagingIdentity::default();
    let topic = store
        .create_topic(
            Topic::try_new(
                CreateTopicRequest {
                    name: TopicName::new("poison").unwrap(),
                    attributes: HashMap::new(),
                    tags: BTreeMap::new(),
                },
                &identity,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let subscription = store
        .create_subscription(
            pubsub_provider::SubscriptionAcceptanceInput::capture(
                Subscription::try_new(
                    SubscribeRequest {
                        topic_arn: topic.topic_arn.clone(),
                        protocol: SubscriptionProtocol::Queue,
                        endpoint: "arn:aws:sqs:us-east-1:000000000000:poison".to_owned(),
                        attributes: HashMap::new(),
                        extra_json: serde_json::Value::Null,
                    },
                    &identity,
                )
                .unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut ids = Vec::new();
    for message in ["first", "second"] {
        let id = PubsubMessageId::new();
        store
            .accept_publish(
                PublishRequest {
                    message_group_id: None,
                    topic_arn: topic.topic_arn.clone(),
                    message: message.to_owned(),
                    subject: None,
                    message_attributes: HashMap::new(),
                },
                id.clone(),
                false,
            )
            .await
            .unwrap();
        ids.push(format!("{}:{id}", subscription.subscription_arn));
    }
    // Damaged cursor bytes defer the intent without discarding its message.
    for id in &ids {
        let message = id.rsplit(':').next().unwrap();
        execute(
            &store,
            "UPDATE sys_pubsub_publish_intents SET after_position = {2} WHERE message_id = {1}",
            message,
            Some(vec![0]),
        )
        .await;
    }
    assert_eq!(
        store.materialize_publish_intents(32).await.unwrap().records,
        0
    );
    for id in &ids {
        let message = id.rsplit(':').next().unwrap();
        execute(
            &store,
            "UPDATE sys_pubsub_publish_intents SET after_position = {2}, due_at = due_at - \
             3600000 WHERE message_id = {1}",
            message,
            Some(0_u64.to_be_bytes().to_vec()),
        )
        .await;
    }
    // The audience page is shared by both accepted messages. Damage defers
    // both; restoring its bytes lets the original intents finish.
    let message = ids[0].rsplit(':').next().unwrap();
    let good_audience = execute(
        &store,
        "SELECT row_blob FROM sys_pubsub_audience_members WHERE incarnation = (SELECT incarnation \
         FROM sys_pubsub_publish_intents WHERE message_id = {1})",
        message,
        None,
    )
    .await;
    execute(
        &store,
        "UPDATE sys_pubsub_audience_members SET row_blob = {2} WHERE incarnation = (SELECT \
         incarnation FROM sys_pubsub_publish_intents WHERE message_id = {1})",
        message,
        Some(vec![0]),
    )
    .await;
    assert_eq!(
        store.materialize_publish_intents(32).await.unwrap().records,
        0
    );
    let Some(SqlValue::Blob(bytes)) = good_audience else {
        panic!("audience")
    };
    execute(
        &store,
        "UPDATE sys_pubsub_audience_members SET row_blob = {2} WHERE incarnation = (SELECT \
         incarnation FROM sys_pubsub_publish_intents WHERE message_id = {1})",
        message,
        Some(bytes),
    )
    .await;
    for id in &ids {
        execute(
            &store,
            "UPDATE sys_pubsub_publish_intents SET due_at = due_at - 3600000 WHERE message_id = \
             {1}",
            id.rsplit(':').next().unwrap(),
            None,
        )
        .await;
    }
    // Finding 2: an intent whose `due_at` column disagrees with its blob is
    // decoded (the column is the only due source), not set aside.
    let message = ids[0].rsplit(':').next().unwrap().to_owned();
    execute(
        &store,
        "UPDATE sys_pubsub_publish_intents SET due_at = due_at - 1000 WHERE message_id = {1}",
        &message,
        None,
    )
    .await;
    assert_eq!(
        store.materialize_publish_intents(32).await.unwrap().records,
        2
    );
    // (iv): the state of the first record does not decode (its failure
    // column is unknown to this node); the payload of the second does not.
    let (first, _) = store
        .get_delivery(&DeliveryRecordId(ids[0].clone()))
        .await
        .unwrap()
        .unwrap();
    let (second, _) = store
        .get_delivery(&DeliveryRecordId(ids[1].clone()))
        .await
        .unwrap()
        .unwrap();
    // W3S review finding 2: a head whose key text does not parse still
    // names its destination in the sweep.
    execute(
        &store,
        "UPDATE {state} SET destination_key = 'bad' || destination_key WHERE record_id = {1}",
        &ids[0],
        None,
    )
    .await;
    assert_eq!(
        sweep_destinations(&store).await,
        vec![first.destination.clone()]
    );
    execute(
        &store,
        "UPDATE {state} SET destination_key = substr(destination_key, 4) WHERE record_id = {1}",
        &ids[0],
        None,
    )
    .await;
    let bad_payload = vec![0_u8];
    let good_payload = execute(
        &store,
        "SELECT row_blob FROM {payload} WHERE record_id = {1}",
        &ids[1],
        None,
    )
    .await;
    execute(
        &store,
        "UPDATE {state} SET last_failure = 'future_code' WHERE record_id = {1}",
        &ids[0],
        None,
    )
    .await;
    execute(
        &store,
        "UPDATE {payload} SET row_blob = {2} WHERE record_id = {1}",
        &ids[1],
        Some(bad_payload),
    )
    .await;

    let now = Clock::now(&store).max(first.due_at);
    assert!(
        claim(&store, &first.destination, now).await.is_empty(),
        "both are set aside"
    );
    for id in &ids {
        let due = execute(
            &store,
            "SELECT due_at FROM {state} WHERE record_id = {1}",
            id,
            None,
        )
        .await;
        let Some(SqlValue::Integer(due)) = due else {
            panic!("due")
        };
        assert_eq!(
            due,
            now.timestamp_millis() + 3_600_000,
            "set aside one hour"
        );
    }
    // Later, both decode: each is claimed once after T + 1 h, attempts 0.
    execute(
        &store,
        "UPDATE {state} SET last_failure = NULL WHERE record_id = {1}",
        &ids[0],
        None,
    )
    .await;
    let Some(SqlValue::Blob(good)) = good_payload else {
        panic!("payload")
    };
    execute(
        &store,
        "UPDATE {payload} SET row_blob = {2} WHERE record_id = {1}",
        &ids[1],
        Some(good),
    )
    .await;
    assert!(
        claim(&store, &first.destination, now + 3_599_999)
            .await
            .is_empty()
    );
    let later = claim(&store, &second.destination, now + 3_600_000).await;
    assert_eq!(later.len(), 2);
    assert!(later.iter().all(|claimed| claimed.state.attempts == 0));

    // W3S review finding 6: a missing payload is not moved forever; after
    // the retry deadline (23 days for a queue) the state row is deleted.
    execute(
        &store,
        "DELETE FROM {payload} WHERE record_id = {1}",
        &ids[0],
        None,
    )
    .await;
    let past_deadline = now + 24 * 86_400_000;
    let last = claim(&store, &first.destination, past_deadline).await;
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].state.id.0, ids[1]);
    assert!(
        store
            .get_delivery(&DeliveryRecordId(ids[0].clone()))
            .await
            .unwrap()
            .is_none(),
        "the undeliverable row is dropped"
    );
}

async fn sweep_destinations(
    store: &crate::SqlStore<crate::sqlite::SqliteBackend>,
) -> Vec<DestinationKey> {
    store
        .sweep_destination_heads(
            pubsub_provider::SweepCursor(vec![pubsub_provider::SweepLane::After(None)]),
            std::num::NonZeroU32::new(16).unwrap(),
        )
        .await
        .unwrap()
        .heads
        .into_iter()
        .map(|head| head.destination)
        .collect()
}

async fn claim(
    store: &crate::SqlStore<crate::sqlite::SqliteBackend>,
    destination: &DestinationKey,
    now: storage_types::TimestampMillis,
) -> Vec<ClaimedDelivery> {
    store
        .claim_deliveries(DeliveryClaimRequest {
            terms: ClaimTerms {
                owner: "poison-test".to_owned(),
                now,
                lease_until: now + 30_000,
            },
            asks: vec![DestinationAsk {
                destination: destination.clone(),
                take: std::num::NonZeroU32::new(2).unwrap(),
                mode: AskMode::Due,
            }],
        })
        .await
        .unwrap()
        .remove(0)
        .claimed
}

/// One raw statement: `{state}`, `{payload}`, `{1}` (the id) and `{2}` (a
/// blob) are replaced; a query returns its first value.
async fn execute(
    store: &crate::SqlStore<crate::sqlite::SqliteBackend>,
    template: &'static str,
    id: &str,
    blob: Option<Vec<u8>>,
) -> Option<SqlValue> {
    let id = id.to_owned();
    PubsubPort::with_attempt(
        store,
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(store),
        ),
        move |attempt| {
            Box::pin(async move {
                let sql = template
                    .replace(
                        "{state}",
                        &attempt.engine.relation_name("sys_pubsub_delivery_state"),
                    )
                    .replace(
                        "{payload}",
                        &attempt.engine.relation_name("sys_pubsub_delivery_payload"),
                    )
                    .replace("{1}", &attempt.engine.engine().placeholder(1))
                    .replace("{2}", &attempt.engine.engine().placeholder(2));
                let mut binds = vec![SqlValue::Text(id)];
                binds.extend(blob.map(SqlValue::Blob));
                if !sql.starts_with("SELECT") {
                    let changed = attempt
                        .attempt
                        .execute(SqlStatement::new(sql, binds))
                        .await?;
                    assert_eq!(changed, 1);
                    return Ok(None);
                }
                let page = attempt
                    .attempt
                    .query(
                        SqlStatement::new(sql, binds),
                        storage_types::ReadProtection::Snapshot,
                        crate::constants::PUBSUB_CATALOG_READ_BYTES,
                    )
                    .await?;
                Ok(page
                    .rows
                    .into_iter()
                    .next()
                    .and_then(|row| row.into_values().into_iter().next()))
            })
        },
    )
    .await
    .unwrap()
}

/// Records the work of each acquisition; its permits do nothing.
#[derive(Default)]
struct RecordingAdmission {
    works: std::sync::Mutex<Vec<&'static str>>,
}

struct NoPermit;

impl storage_common::native_admission::NativeAdmissionPermit for NoPermit {
    fn complete(
        self: Box<Self>,
        _outcome: storage_common::native_admission::NativeAdmissionOutcome<'_>,
        _elapsed: std::time::Duration,
    ) {
    }
}

impl storage_common::native_admission::NativeAdmission for RecordingAdmission {
    fn connection_id(&self) -> &str {
        "test"
    }

    fn require_reserved_attempts(
        &self,
        _required: std::num::NonZeroUsize,
    ) -> storage_types::StorageResult<()> {
        Ok(())
    }

    fn acquire(
        &self,
        work: storage_types::NativeWork,
    ) -> storage_common::native_admission::NativeAdmissionFuture<'_> {
        use storage_types::NativeWork;
        self.works.lock().unwrap().push(match work {
            NativeWork::Recovery => "recovery",
            NativeWork::PointRead => "point_read",
            NativeWork::RangeRead => "range_read",
            NativeWork::Write => "write",
            NativeWork::Background => "background",
        });
        Box::pin(async {
            Ok(Box::new(NoPermit)
                as Box<
                    dyn storage_common::native_admission::NativeAdmissionPermit,
                >)
        })
    }

    fn drain_native(
        &self,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = storage_types::StorageResult<()>> + Send + '_>,
    > {
        Box::pin(async { Ok(()) })
    }
}

fn lane_binding(
    admission: &std::sync::Arc<RecordingAdmission>,
) -> std::sync::Arc<storage_common::native_admission::NativeAdmissionBinding> {
    std::sync::Arc::new(
        storage_common::native_admission::NativeAdmissionBinding::bound(admission.clone()),
    )
}

#[tokio::test]
async fn given_admitted_store_when_pubsub_operations_run_then_each_attempt_takes_the_lane_work() {
    use storage_common::native_admission::{AdmittedStore, AttemptAdmission};

    let backend = crate::sqlite::SqliteBackend::initialize(
        ":memory:",
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store = crate::SqlStore::initialize_schema(
        backend,
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    let topic = Topic::try_new(
        CreateTopicRequest {
            name: TopicName::new("lanes").unwrap(),
            attributes: HashMap::new(),
            tags: BTreeMap::new(),
        },
        &MessagingIdentity::default(),
    )
    .unwrap();
    let background_admission = std::sync::Arc::new(RecordingAdmission::default());
    let foreground_admission = std::sync::Arc::new(RecordingAdmission::default());
    let background = store.admitted(AttemptAdmission::Background(lane_binding(
        &background_admission,
    )));
    let foreground = store.admitted(AttemptAdmission::Foreground(lane_binding(
        &foreground_admission,
    )));

    let created = background.create_topic(topic.clone()).await.unwrap();
    let read = foreground.get_topic(&created.topic_arn).await.unwrap();
    foreground
        .list_topics(pubsub_provider::ListTopicsRequest { next_token: None })
        .await
        .unwrap();
    foreground.create_topic(topic).await.unwrap();

    assert_eq!(*background_admission.works.lock().unwrap(), ["background"]);
    assert_eq!(
        *foreground_admission.works.lock().unwrap(),
        ["point_read", "range_read", "write"]
    );
    assert_eq!(read, Some(created));
}

type SqliteStore = crate::SqlStore<crate::sqlite::SqliteBackend>;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

struct ManualClock(std::sync::atomic::AtomicI64);

impl ManualClock {
    fn advance(&self, millis: i64) {
        self.0
            .fetch_add(millis, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> storage_types::TimestampMillis {
        storage_types::TimestampMillis::from_timestamp(
            self.0.load(std::sync::atomic::Ordering::SeqCst),
        )
    }
}

async fn sqlite_store() -> SqliteStore {
    let backend = crate::sqlite::SqliteBackend::initialize(
        ":memory:",
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    crate::SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::ONE, true)
        .await
        .unwrap()
}

/// A topic with one queue subscription.
async fn subscribed_topic(store: &SqliteStore) -> (Topic, Subscription) {
    let identity = MessagingIdentity::default();
    let topic = store
        .create_topic(
            Topic::try_new(
                CreateTopicRequest {
                    name: TopicName::new("damaged").unwrap(),
                    attributes: HashMap::new(),
                    tags: BTreeMap::new(),
                },
                &identity,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let subscription = Subscription::try_new(
        SubscribeRequest {
            topic_arn: topic.topic_arn.clone(),
            protocol: SubscriptionProtocol::Queue,
            endpoint: "arn:aws:sqs:us-east-1:000000000000:damaged".to_owned(),
            attributes: HashMap::new(),
            extra_json: serde_json::Value::Null,
        },
        &identity,
    )
    .unwrap();
    let subscription = store
        .create_subscription(
            pubsub_provider::SubscriptionAcceptanceInput::capture(subscription).unwrap(),
        )
        .await
        .unwrap();
    (topic, subscription)
}

async fn accept(store: &SqliteStore, topic: &Topic) -> PubsubMessageId {
    let id = PubsubMessageId::new();
    store
        .accept_publish(
            PublishRequest {
                message_group_id: None,
                topic_arn: topic.topic_arn.clone(),
                message: "damaged".to_owned(),
                subject: None,
                message_attributes: HashMap::new(),
            },
            id.clone(),
            false,
        )
        .await
        .unwrap();
    id
}

/// `count` materialized deliveries of one queue subscription, in due order.
async fn delivery_store(
    count: usize,
) -> (
    SqliteStore,
    std::sync::Arc<ManualClock>,
    Vec<DeliveryRecordId>,
    DestinationKey,
) {
    let clock = std::sync::Arc::new(ManualClock(
        storage_types::TimestampMillis::now()
            .timestamp_millis()
            .into(),
    ));
    let store = sqlite_store().await.with_clock(clock.clone());
    let (topic, subscription) = subscribed_topic(&store).await;
    for _ in 0..count {
        accept(&store, &topic).await;
    }
    let mut written = 0;
    while written < count {
        written += store.materialize_publish_intents(32).await.unwrap().records;
    }
    let destination = DestinationKey::of_endpoint(subscription.protocol, &subscription.endpoint);
    let mut ids = Vec::new();
    for skipped in 0..count {
        let id = execute(
            &store,
            match skipped {
                0 => {
                    "SELECT record_id FROM {state} WHERE record_id > {1} ORDER BY due_at, record_id"
                }
                _ => {
                    "SELECT record_id FROM {state} WHERE (due_at, record_id) > (SELECT due_at, \
                     record_id FROM {state} WHERE record_id = {1}) ORDER BY due_at, record_id"
                }
            },
            ids.last().map_or("", |id: &DeliveryRecordId| id.0.as_str()),
            None,
        )
        .await;
        let Some(SqlValue::Text(id)) = id else {
            panic!("record id")
        };
        ids.push(DeliveryRecordId(id));
    }
    (store, clock, ids, destination)
}

async fn due_at(store: &SqliteStore, id: &DeliveryRecordId) -> Option<i64> {
    let due = execute(
        store,
        "SELECT due_at FROM {state} WHERE record_id = {1}",
        &id.0,
        None,
    )
    .await;
    match due {
        Some(SqlValue::Integer(due)) => Some(due),
        _ => None,
    }
}

/// Specular MC-12 and CR-D-27: with neither value readable, the time in the
/// message id bounds how long the row is kept.
#[tokio::test]
async fn given_state_and_payload_undecodable_when_lifetime_ends_then_the_row_is_dropped() {
    let (store, _, ids, destination) = delivery_store(1).await;
    let id = &ids[0];
    execute(
        &store,
        "UPDATE {state} SET last_failure = 'future_code' WHERE record_id = {1}",
        &id.0,
        None,
    )
    .await;
    execute(
        &store,
        "UPDATE {payload} SET row_blob = {2} WHERE record_id = {1}",
        &id.0,
        Some(vec![0]),
    )
    .await;
    let start = Clock::now(&store);
    assert!(
        claim(&store, &destination, start + 22 * DAY)
            .await
            .is_empty()
    );
    assert_eq!(
        due_at(&store, id).await,
        Some((start + 22 * DAY + HOUR).timestamp_millis()),
        "set aside before the longest lifetime ends"
    );
    assert!(
        claim(&store, &destination, start + 24 * DAY)
            .await
            .is_empty()
    );
    assert_eq!(due_at(&store, id).await, None, "dropped after it");
}

/// Specular CR-D-18: rows whose destination key is damaged do not hide the
/// valid delivery behind them from the sweep, and are not kept forever.
#[tokio::test]
async fn given_damaged_destination_keys_when_swept_then_valid_delivery_behind_them_is_found() {
    let (store, clock, ids, destination) = delivery_store(18).await;
    let (damaged, valid) = ids.split_at(17);
    for id in damaged {
        execute(
            &store,
            "UPDATE {state} SET destination_key = 'bad' || destination_key WHERE record_id = {1}",
            &id.0,
            None,
        )
        .await;
        execute(
            &store,
            "UPDATE {payload} SET row_blob = {2} WHERE record_id = {1}",
            &id.0,
            Some(vec![0]),
        )
        .await;
    }
    let mut passes = 0;
    while sweep_destinations(&store).await != vec![destination.clone()] {
        passes += 1;
        assert!(passes <= damaged.len(), "the sweep makes no progress");
    }
    assert!(passes > 0, "the damage hid the destination at first");
    // Each claim sets the damaged rows that it reads aside.
    let mut claimed = Vec::new();
    for _ in 0..ids.len() {
        claimed.extend(claim(&store, &destination, Clock::now(&store)).await);
    }
    let [claimed] = claimed.as_slice() else {
        panic!("{} deliveries were claimed", claimed.len());
    };
    assert_eq!(claimed.state.id, valid[0]);

    clock.advance(24 * DAY);
    for _ in 0..=damaged.len() {
        claim(&store, &destination, Clock::now(&store)).await;
    }
    for id in damaged {
        assert_eq!(due_at(&store, id).await, None, "a damaged row was kept");
    }
}

/// Specular CR-D-19: a due move that was decided on a damaged row leaves the
/// row alone once it is repaired.
#[tokio::test]
async fn given_intent_repaired_after_the_read_when_moved_then_it_stays_due() {
    let store = sqlite_store().await;
    let (topic, _) = subscribed_topic(&store).await;
    let id = accept(&store, &topic).await;
    let due = store.next_publish_due().await.unwrap().unwrap();
    for (is_decodable, expected) in [(false, due), (true, due + HOUR)] {
        let row = pubsub_provider::UndecodableRow {
            key: id.to_string(),
            due_at: due,
            reason: "test",
            is_decodable,
        };
        PubsubPort::with_attempt(
            &store,
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
                storage_types::AttemptDeadlineSource::attempt_deadlines(&store),
            ),
            move |attempt| {
                Box::pin(async move {
                    pubsub_provider::PubsubAttempt::move_publish_due(attempt, &row, due + HOUR)
                        .await
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(
            store.next_publish_due().await.unwrap(),
            Some(expected),
            "is_decodable {is_decodable}"
        );
    }
}
