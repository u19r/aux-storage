//! The delivery runner over a store that holds a sweep or fails a settle.

use std::{
    collections::{HashMap, VecDeque},
    num::NonZeroU32,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use futures_util::future::BoxFuture;
use pubsub_provider::{
    AskMode, ClaimTerms, ClaimedDelivery, DeliveryAttemptResult, DeliveryClaimRequest,
    DeliveryFailureCode, DestinationAsk, DestinationKey, PublishRequest, PubsubMessageId,
    PubsubPort, PubsubProvider, SettleInput, SettleOutcome, SubscribeRequest, SubscriptionProtocol,
};
use queue::{CreateQueueRequest, QueueManager};
use sql_backend::{SqlStore, sqlite::SqliteBackend};
use storage_types::{
    AttemptMode, AttemptRequest, Clock, DeadlineClass, MessagingIdentity, NativeWork, StorageError,
    StorageResult, TimestampMillis,
};
use tokio::sync::Notify;

use crate::{
    delivery_config::DeliveryRunnerConfig, delivery_runner::DeliveryRunner,
    delivery_transport::LocalBatchPass, manager::PubsubManager,
};

type Store = SqlStore<SqliteBackend>;

struct ManualClock(AtomicI64);

impl Clock for ManualClock {
    fn now(&self) -> TimestampMillis {
        TimestampMillis::from_timestamp(self.0.load(Ordering::SeqCst))
    }
}

struct FaultyStore {
    store: Arc<Store>,
    clock: Arc<ManualClock>,
    /// Whether each of the next settle attempts fails; later ones pass.
    settle_failures: Mutex<VecDeque<bool>>,
    holds_sweep: AtomicBool,
    held: Notify,
    release: Notify,
}

impl FaultyStore {
    async fn new() -> Arc<Self> {
        let driver =
            SqliteBackend::initialize(":memory:", storage_types::AttemptDeadlines::default())
                .await
                .unwrap();
        let clock = Arc::new(ManualClock(AtomicI64::new(
            TimestampMillis::now().timestamp_millis(),
        )));
        let store =
            SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::ONE, true)
                .await
                .unwrap()
                .with_clock(clock.clone());
        Arc::new(Self {
            store: Arc::new(store),
            clock,
            settle_failures: Mutex::default(),
            holds_sweep: AtomicBool::new(false),
            held: Notify::new(),
            release: Notify::new(),
        })
    }

    fn fail_settles(&self, script: &[bool]) {
        *self.settle_failures.lock().unwrap() = script.iter().copied().collect();
    }
}

impl Clock for FaultyStore {
    fn now(&self) -> TimestampMillis {
        self.clock.now()
    }
}

impl storage_types::AttemptDeadlineSource for FaultyStore {
    fn attempt_deadlines(&self) -> storage_types::AttemptDeadlines {
        storage_types::AttemptDeadlines::default()
    }
}

impl PubsubPort for FaultyStore {
    type Attempt<'native>
        = <Store as PubsubPort>::Attempt<'native>
    where Self: 'native;

    async fn with_attempt<R, F>(&self, request: AttemptRequest, step: F) -> StorageResult<R>
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let is_settle =
            request.mode == AttemptMode::ReadWriteItems && request.class() == DeadlineClass::Write;
        if is_settle && self.settle_failures.lock().unwrap().pop_front() == Some(true) {
            return Err(StorageError::service_unavailable(1));
        }
        let result = PubsubPort::with_attempt(self.store.as_ref(), request, step).await;
        let is_sweep = request.class() == DeadlineClass::BackgroundPage
            && request.work == NativeWork::RangeRead;
        if is_sweep && self.holds_sweep.swap(false, Ordering::SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        result
    }
}

struct Fixture {
    port: Arc<FaultyStore>,
    manager: Arc<PubsubManager>,
    topic: pubsub_provider::TopicArn,
    destination: DestinationKey,
    /// Publications in the order that the test made them.
    published: Mutex<Vec<PubsubMessageId>>,
}

/// One raw subscription of a queue on the same store.
async fn fixture() -> Fixture {
    let port = FaultyStore::new().await;
    let queues = QueueManager::new(port.store.clone());
    queues
        .create_queue(CreateQueueRequest {
            queue_name: "faulty".to_owned(),
            attributes: Some(HashMap::from([(
                "MaximumMessageSize".to_owned(),
                "1048576".to_owned(),
            )])),
            ..Default::default()
        })
        .await
        .unwrap();
    let manager = Arc::new(
        PubsubManager::builder()
            .provider(port.clone())
            .queue_wake(queues.wake_handle())
            .build()
            .unwrap(),
    );
    let topic = manager.create_topic("faulty").await.unwrap().topic_arn;
    let endpoint = "arn:aws:sqs:us-east-1:000000000000:faulty";
    manager
        .subscribe(SubscribeRequest {
            topic_arn: topic.clone(),
            protocol: SubscriptionProtocol::Queue,
            endpoint: endpoint.to_owned(),
            attributes: HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
            extra_json: serde_json::Value::Null,
        })
        .await
        .unwrap();
    Fixture {
        port,
        manager,
        topic,
        destination: DestinationKey::of_endpoint(SubscriptionProtocol::Queue, endpoint),
        published: Mutex::default(),
    }
}

impl Fixture {
    async fn publish(&self, body: String) {
        let response = self
            .manager
            .publish(PublishRequest {
                message_group_id: None,
                topic_arn: self.topic.clone(),
                message: body,
                subject: None,
                message_attributes: HashMap::new(),
            })
            .await
            .unwrap();
        self.published.lock().unwrap().push(response.message_id);
        while self
            .port
            .materialize_publish_intents(32)
            .await
            .unwrap()
            .chunks
            > 0
        {}
    }

    fn advance(&self, time: Duration) {
        self.port
            .clock
            .0
            .fetch_add(i64::try_from(time.as_millis()).unwrap(), Ordering::SeqCst);
    }

    /// The due records in the order of their publication.
    async fn claim(&self) -> Vec<ClaimedDelivery> {
        let now = self.port.clock.now();
        let mut claimed = self
            .port
            .claim_deliveries(DeliveryClaimRequest {
                terms: ClaimTerms {
                    owner: "test".to_owned(),
                    now,
                    lease_until: now + 30_000,
                },
                asks: vec![DestinationAsk {
                    destination: self.destination.clone(),
                    take: NonZeroU32::new(32).unwrap(),
                    mode: AskMode::Due,
                }],
            })
            .await
            .unwrap()
            .remove(0)
            .claimed;
        let published = self.published.lock().unwrap().clone();
        claimed.sort_by_key(|record| {
            published
                .iter()
                .position(|id| *id == record.payload.message_id)
        });
        claimed
    }

    async fn deliver(&self, claimed: Vec<ClaimedDelivery>) -> LocalBatchPass {
        let (mut batches, others) = self.manager.split_local(claimed);
        assert!(others.is_empty());
        let batch = batches.remove(0);
        self.manager
            .deliver_local_batch(batch.queue, batch.items)
            .await
    }
}

/// Specular CR-D-21: when a later part of a batch fails, the pass still
/// reports the parts that are committed and counts the records left.
#[tokio::test]
async fn given_later_part_fails_when_batch_is_split_then_committed_reports_are_kept() {
    let fixture = fixture().await;
    for _ in 0..11 {
        fixture.publish("x".repeat(100 * 1024)).await;
    }
    let claimed = fixture.claim().await;
    assert_eq!(claimed.len(), 11);
    // The first half commits. The second one fails, one of its records is
    // settled for a retry, and then the store is gone.
    fixture.port.fail_settles(&[false, true, false, true]);
    let pass = fixture.deliver(claimed).await;
    let count = |outcome| {
        pass.reports
            .iter()
            .filter(|report| report.outcome == outcome)
            .count()
    };
    assert!(pass.error.is_some());
    assert_eq!(
        (
            count(SettleOutcome::Delivered),
            count(SettleOutcome::Retried),
            pass.unsettled
        ),
        (5, 1, 5)
    );
}

/// Specular CR-D-22: the runner wakes for the earliest retry of a batch, not
/// for the retry of its first record.
#[tokio::test]
async fn given_failed_batch_when_first_record_backs_off_longest_then_earliest_retry_is_kept() {
    let fixture = fixture().await;
    fixture.publish("old".to_owned()).await;
    for _ in 0..2 {
        let claimed = fixture.claim().await.remove(0);
        fixture
            .port
            .settle_delivery(SettleInput {
                http_policy: None,
                message_id: claimed.payload.message_id.clone(),
                claimed: claimed.state,
                fence: claimed.fence,
                result: DeliveryAttemptResult::Transient(DeliveryFailureCode::HttpTimeout),
                dead_letter: None,
                jitter: 0,
                identity: MessagingIdentity::default(),
            })
            .await
            .unwrap();
        fixture.advance(Duration::from_secs(10));
    }
    fixture.publish("new".to_owned()).await;
    let claimed = fixture.claim().await;
    let attempts: Vec<_> = claimed.iter().map(|record| record.state.attempts).collect();
    assert_eq!(attempts, [2, 0]);
    fixture.port.fail_settles(&[true]);
    let pass = fixture.deliver(claimed).await;
    let [old, new] = pass.reports.as_slice() else {
        panic!("two records are settled");
    };
    assert!(new.retry_due < old.retry_due);
    assert_eq!(pass.retry_due(), new.retry_due);
}

/// Specular MC-7: a stop during a sweep prevents the claim after it.
#[tokio::test]
async fn given_stop_during_sweep_when_sweep_ends_then_nothing_is_claimed() {
    let fixture = fixture().await;
    // The sweep starts at a random destination, so most of these are on its
    // first page.
    for index in 0..8 {
        fixture
            .manager
            .subscribe(SubscribeRequest {
                topic_arn: fixture.topic.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: format!("https://host-{index}.example/hook"),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            })
            .await
            .unwrap();
    }
    fixture.port.holds_sweep.store(true, Ordering::SeqCst);
    let runner =
        DeliveryRunner::start(fixture.manager.clone(), DeliveryRunnerConfig::default()).unwrap();
    let stats = runner.stats();
    tokio::time::timeout(Duration::from_secs(10), fixture.port.held.notified())
        .await
        .expect("the runner sweeps");
    let mut shutdown = std::pin::pin!(runner.shutdown());
    tokio::select! {
        biased;
        _ = &mut shutdown => panic!("the sweep is still held"),
        () = std::future::ready(()) => {}
    }
    fixture.port.release.notify_one();
    shutdown.await.unwrap();
    assert_eq!(stats.sweeps.load(Ordering::SeqCst), 1);
    assert_eq!(stats.claims.load(Ordering::SeqCst), 0);
}
