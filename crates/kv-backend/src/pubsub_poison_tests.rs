//! Review D4 and W3S (iv) on RocksDB: an undecodable state value is set aside
//! one hour with its bytes unchanged, the valid record behind it is claimed
//! in the same claim, and a node that decodes the value later claims it.

use std::collections::{BTreeMap, HashMap};

use pubsub_provider::{
    AskMode, ClaimTerms, ClaimedDelivery, CreateTopicRequest, DeliveryClaimRequest,
    DeliveryLocator, DeliveryRecordId, DestinationAsk, DestinationKey, PublishChunkClaimLimit,
    PublishChunkClaimRequest, PublishRequest, PubsubMessageId, PubsubPort, PubsubProvider,
    SubscribeRequest, Subscription, SubscriptionProtocol, Topic, TopicName,
};
use storage_types::{AttemptMode, AttemptPlan, Clock, DeadlineClass, MessagingIdentity};

use crate::{KvAttempt, KvMutation, KvStore, rocksdb::RocksDbBackend};

async fn poison_store() -> (
    tempfile::TempDir,
    KvStore<RocksDbBackend>,
    Topic,
    Subscription,
) {
    let root = tempfile::tempdir().unwrap();
    let backend = RocksDbBackend::initialize(
        root.path().join("store"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store = KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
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
    (root, store, topic, subscription)
}

#[tokio::test]
async fn given_undecodable_state_when_claimed_then_key_moves_and_later_decodes() {
    let (_root, store, topic, subscription) = poison_store().await;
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
    assert_eq!(
        store.materialize_publish_intents(32).await.unwrap().records,
        2
    );
    let poison = DeliveryRecordId(ids[0].clone());
    let (state, _) = store.get_delivery(&poison).await.unwrap().unwrap();
    let old_key = crate::pubsub_schedule::state_key(&state.locator());
    let good = state.encode_value().unwrap();
    put(&store, old_key.clone(), vec![0]).await;
    // W3S review finding 2: the undecodable head still names its
    // destination in the sweep (from the record's payload).
    let swept = store
        .sweep_destination_heads(
            pubsub_provider::SweepCursor(vec![pubsub_provider::SweepLane::After(None)]),
            std::num::NonZeroU32::new(16).unwrap(),
        )
        .await
        .unwrap()
        .heads;
    assert_eq!(swept.len(), 1);
    assert_eq!(swept[0].destination, state.destination);

    let now = Clock::now(&store).max(state.due_at);
    let claimed = claim(&store, &state.destination, now).await;
    assert_eq!(
        claimed.len(),
        1,
        "an undecodable state does not stop the claim"
    );
    assert_eq!(claimed[0].state.id.0, ids[1], "the valid record is claimed");
    let moved = DeliveryLocator {
        due_at: now + 3_600_000,
        ..state.locator()
    };
    let new_key = crate::pubsub_schedule::state_key(&moved);
    assert_eq!(get(&store, old_key).await, None, "the old key is gone");
    assert_eq!(
        get(&store, new_key.clone()).await,
        Some(vec![0]),
        "same bytes, T + 1 h"
    );

    // A node that decodes the value claims it after T + 1 h, once.
    put(&store, new_key, good).await;
    // The valid record's lease ended long ago; only the moved one waits.
    let early = claim(&store, &state.destination, now + 3_599_999).await;
    assert!(early.iter().all(|claimed| claimed.state.id != poison));
    let later = claim(&store, &state.destination, now + 3_600_000).await;
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].state.id, poison);
    assert_eq!(later[0].state.attempts, 0);

    // W3S review finding 6: with its payload missing the row is deleted
    // once its retry deadline (23 days for a queue) has passed.
    delete(&store, crate::pubsub_schedule::payload_key(&poison)).await;
    let past_deadline = now + 24 * 86_400_000;
    let last = claim(&store, &state.destination, past_deadline).await;
    assert!(last.iter().all(|claimed| claimed.state.id != poison));
    assert!(store.get_delivery(&poison).await.unwrap().is_none());
}

async fn delete(store: &KvStore<RocksDbBackend>, key: Vec<u8>) {
    PubsubPort::with_attempt(
        store,
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(store),
        ),
        move |attempt| {
            Box::pin(async move { attempt.attempt.stage(vec![KvMutation::Delete { key }]) })
        },
    )
    .await
    .unwrap();
}

/// W3S review finding 1: an intent moved as poison that decodes later is
/// claimed from its moved due key and materialized, not deleted as an orphan.
#[tokio::test]
async fn given_undecodable_publication_when_repaired_then_it_is_materialized() {
    for poison_due in [false, true] {
        assert_repaired_publication_materializes(poison_due).await;
    }
}

async fn assert_repaired_publication_materializes(poison_due: bool) {
    let (_root, store, topic, _subscription) = poison_store().await;
    let id = PubsubMessageId::new();
    store
        .accept_publish(
            PublishRequest {
                message_group_id: None,
                topic_arn: topic.topic_arn.clone(),
                message: "late".to_owned(),
                subject: None,
                message_attributes: HashMap::new(),
            },
            id.clone(),
            false,
        )
        .await
        .unwrap();
    let intent_key = crate::pubsub_publication::intent_key(&id);
    let intent_bytes = get(&store, intent_key.clone()).await.unwrap();
    let intent =
        storage_types::storage_serde::from_bytes::<pubsub_provider::PublishIntent>(&intent_bytes)
            .unwrap();
    let key = if poison_due {
        crate::pubsub_publication::due_key(&id, intent.acceptance.accepted_at)
    } else {
        intent_key
    };
    let good = get(&store, key.clone()).await.unwrap();
    put(&store, key.clone(), vec![0]).await;

    let now = Clock::now(&store);
    let materialize = |at| {
        store.materialize_publish_chunks(
            PublishChunkClaimRequest {
                limit: PublishChunkClaimLimit::try_from(32_usize).unwrap(),
                now: at,
            },
            None,
        )
    };
    assert_eq!(materialize(now).await.unwrap().records, 0, "set aside");
    let moved = now + 3_600_000;
    assert_eq!(
        PubsubProvider::next_publish_due(&store).await.unwrap(),
        Some(moved)
    );

    let repaired_key = if poison_due {
        crate::pubsub_publication::due_key(&id, moved)
    } else {
        key
    };
    put(&store, repaired_key, good).await;
    assert_eq!(materialize(moved - 1).await.unwrap().records, 0);
    assert_eq!(
        materialize(moved).await.unwrap().records,
        1,
        "the moved intent decodes and is materialized"
    );
    assert_eq!(
        PubsubProvider::next_publish_due(&store).await.unwrap(),
        None,
        "no due key is left"
    );
}

#[tokio::test]
async fn given_corrupt_publication_when_materialized_then_valid_work_completes_and_poison_waits() {
    for damage in [
        "empty due",
        "invalid due",
        "missing intent",
        "missing audience",
        "invalid audience",
        "invalid cursor",
        "invalid structured message",
        "missing structured default",
    ] {
        let (_root, store, topic, subscription) = poison_store().await;
        let mut ids = Vec::new();
        for message in ["poison", "healthy"] {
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
            ids.push(id);
        }
        let intent_key = crate::pubsub_publication::intent_key(&ids[0]);
        let intent_bytes = get(&store, intent_key.clone()).await.unwrap();
        let mut intent =
            storage_types::storage_serde::from_bytes::<pubsub_provider::PublishIntent>(
                &intent_bytes,
            )
            .unwrap();
        let due_key = crate::pubsub_publication::due_key(&ids[0], intent.acceptance.accepted_at);
        if matches!(damage, "missing audience" | "invalid audience") {
            intent.audience.incarnation =
                pubsub_provider::TopicRecord::new(topic.clone()).incarnation;
            put(
                &store,
                intent_key.clone(),
                storage_types::storage_serde::to_bytes(&intent).unwrap(),
            )
            .await;
        }
        let member_key = crate::pubsub_publication::member_key(intent.audience);
        match damage {
            "invalid structured message" | "missing structured default" => {
                intent.acceptance.message_structure = pubsub_provider::MessageStructure::Json;
                intent.acceptance.request.message = if damage == "invalid structured message" {
                    "{".to_owned()
                } else {
                    r#"{"sqs":"poison"}"#.to_owned()
                };
                put(
                    &store,
                    intent_key.clone(),
                    storage_types::storage_serde::to_bytes(&intent).unwrap(),
                )
                .await;
            }
            "empty due" => put(&store, due_key, Vec::new()).await,
            "invalid due" => put(&store, due_key, vec![0]).await,
            "missing intent" => delete(&store, intent_key.clone()).await,
            "missing audience" => delete(&store, member_key).await,
            "invalid audience" => put(&store, member_key, vec![0]).await,
            "invalid cursor" => {
                let cursor = pubsub_provider::PublishCursor {
                    after: 0,
                    remaining: intent.confirmed + 1,
                };
                put(
                    &store,
                    due_key,
                    storage_types::storage_serde::to_bytes(&cursor).unwrap(),
                )
                .await;
            }
            _ => unreachable!(),
        }
        let now = Clock::now(&store);
        let materialize = |at| {
            store.materialize_publish_chunks(
                PublishChunkClaimRequest {
                    limit: PublishChunkClaimLimit::try_from(32_usize).unwrap(),
                    now: at,
                },
                None,
            )
        };
        let report = materialize(now).await.unwrap();
        assert_eq!(report.chunks, 1, "{damage}");
        assert_eq!(report.records, 1, "{damage}");
        let moved = now + 3_600_000;
        assert_eq!(
            PubsubProvider::next_publish_due(&store).await.unwrap(),
            Some(moved),
            "{damage}"
        );
        let idle = materialize(now).await.unwrap();
        assert_eq!(idle.chunks, 0, "{damage}");
        assert_eq!(idle.records, 0, "{damage}");
        let still_corrupt = materialize(moved).await.unwrap();
        assert_eq!(still_corrupt.chunks, 0, "{damage}");
        assert_eq!(still_corrupt.records, 0, "{damage}");
        assert_eq!(
            PubsubProvider::next_publish_due(&store).await.unwrap(),
            Some(moved + 3_600_000),
            "{damage}"
        );
        if matches!(
            damage,
            "invalid structured message" | "missing structured default"
        ) {
            assert_eq!(
                get(&store, intent_key.clone()).await,
                Some(storage_types::storage_serde::to_bytes(&intent).unwrap()),
                "the persisted intent stays unchanged: {damage}"
            );
            put(&store, intent_key, intent_bytes).await;
            let repaired = materialize(moved + 3_600_000).await.unwrap();
            assert_eq!(repaired.records, 1, "repaired identity: {damage}");
            assert_eq!(repaired.chunks, 1, "repaired identity: {damage}");
            assert!(
                PubsubProvider::next_publish_due(&store)
                    .await
                    .unwrap()
                    .is_none()
            );
            let delivery_id =
                DeliveryRecordId(format!("{}:{}", subscription.subscription_arn, ids[0]));
            let (_, payload) = store.get_delivery(&delivery_id).await.unwrap().unwrap();
            assert_eq!(payload.message_id, ids[0], "repaired identity: {damage}");
            assert_eq!(payload.message_body.as_deref(), Some("poison"));
        }
    }
}

async fn claim(
    store: &KvStore<RocksDbBackend>,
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

async fn put(store: &KvStore<RocksDbBackend>, key: Vec<u8>, value: Vec<u8>) {
    PubsubPort::with_attempt(
        store,
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(store),
        ),
        move |attempt| {
            Box::pin(async move { attempt.attempt.stage(vec![KvMutation::Put { key, value }]) })
        },
    )
    .await
    .unwrap();
}

async fn get(store: &KvStore<RocksDbBackend>, key: Vec<u8>) -> Option<Vec<u8>> {
    PubsubPort::with_attempt(
        store,
        AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::PointRead).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(store),
        ),
        move |attempt| {
            Box::pin(async move {
                attempt
                    .attempt
                    .get(&key, storage_types::ReadProtection::Snapshot)
                    .await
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

    let root = tempfile::tempdir().unwrap();
    let backend = RocksDbBackend::initialize(
        root.path().join("store"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store = KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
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

#[test]
fn given_audiences_when_keys_are_encoded_then_revisions_and_message_ids_remain_distinct() {
    let incarnation = pubsub_provider::TopicIncarnation::try_from(&[1_u8; 16][..]).unwrap();
    let mut members = std::collections::BTreeSet::new();
    let mut references = std::collections::BTreeSet::new();
    for revision in [0, 1, 256, u64::MAX] {
        let audience = pubsub_provider::Audience {
            incarnation,
            revision,
        };
        assert!(members.insert(crate::pubsub_publication::member_key(audience)));
        for id in ["a", "aa", "a\0", "a:0"] {
            let id = PubsubMessageId::new_from_string(id).unwrap();
            assert!(references.insert(crate::pubsub_publication::reference_key(audience, &id)));
        }
    }
}

#[tokio::test]
async fn given_retired_versions_when_references_end_then_cleanup_removes_only_unused_settings() {
    use std::num::NonZeroU32;

    use pubsub_provider::{Audience, AudienceMember, AudiencePageRequest, PubsubAttempt};

    let (_root, store, topic, subscription) = poison_store().await;
    let incarnation = pubsub_provider::TopicRecord::new(topic).incarnation;
    let first = Audience {
        incarnation,
        revision: 1,
    };
    let second = Audience {
        incarnation,
        revision: 4,
    };
    let last = Audience {
        incarnation,
        revision: 7,
    };
    let id = PubsubMessageId::new();
    let reference = crate::pubsub_publication::reference_key(
        Audience {
            incarnation,
            revision: 2,
        },
        &id,
    );
    let boundary_reference = crate::pubsub_publication::reference_key(
        Audience {
            incarnation,
            revision: 6,
        },
        &id,
    );
    let mut large_subscription = subscription.clone();
    large_subscription.endpoint = "x".repeat(120_000);
    let write = || {
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(&store),
        )
    };
    let reference_copy = reference.clone();
    let boundary_reference_copy = boundary_reference.clone();
    PubsubPort::with_attempt(&store, write(), move |attempt| {
        Box::pin(async move {
            attempt
                .store_audience_members(
                    incarnation,
                    vec![
                        AudienceMember {
                            start: 1,
                            until: Some(3),
                            subscription: large_subscription,
                        },
                        AudienceMember {
                            start: 4,
                            until: Some(6),
                            subscription: subscription.clone(),
                        },
                        AudienceMember {
                            start: 7,
                            until: None,
                            subscription,
                        },
                    ],
                )
                .await?;
            attempt.attempt.stage(vec![
                KvMutation::PutUnchunked {
                    key: reference_copy,
                    value: Vec::new(),
                },
                KvMutation::PutUnchunked {
                    key: boundary_reference_copy,
                    value: Vec::new(),
                },
            ])
        })
    })
    .await
    .unwrap();

    PubsubPort::with_attempt(&store, write(), move |attempt| {
        Box::pin(async move {
            let retired = attempt
                .read_retired_audiences(None, NonZeroU32::new(10).unwrap())
                .await?;
            assert_eq!(retired.rows.len(), 2);
            assert_eq!(retired.rows[0].key, first);
            assert!(retired.rows[0].referenced);
            assert_eq!(retired.rows[1].key, second);
            assert!(!retired.rows[1].referenced);
            let page = attempt
                .read_publication_members(&[AudiencePageRequest {
                    audience: last,
                    after: 0,
                    limit: NonZeroU32::MIN,
                }])
                .await?
                .into_vec()
                .pop()
                .unwrap()
                .unwrap();
            assert_eq!(page.rows[0].start, 1);
            assert!(page.more);
            attempt.delete_audience_members(vec![second]).await?;
            attempt
                .attempt
                .stage(vec![crate::pubsub_publication::retire_incarnation(
                    incarnation,
                )?])
        })
    })
    .await
    .unwrap();
    assert!(
        get(&store, crate::pubsub_publication::member_key(first))
            .await
            .is_some()
    );
    assert!(
        get(&store, crate::pubsub_publication::member_key(second))
            .await
            .is_none()
    );

    PubsubPort::with_attempt(&store, write(), move |attempt| {
        Box::pin(async move {
            let retired = attempt
                .read_retired_audiences(None, NonZeroU32::new(10).unwrap())
                .await?;
            assert_eq!(retired.rows.len(), 2);
            assert_eq!(retired.rows[0].key.revision, 0);
            assert!(retired.rows.iter().all(|row| row.referenced));
            attempt.attempt.stage(vec![
                KvMutation::DeleteUnchunked { key: reference },
                KvMutation::DeleteUnchunked {
                    key: boundary_reference,
                },
            ])
        })
    })
    .await
    .unwrap();
    PubsubPort::with_attempt(&store, write(), move |attempt| {
        Box::pin(async move {
            let retired = attempt
                .read_retired_audiences(None, NonZeroU32::new(10).unwrap())
                .await?;
            assert!(retired.rows.iter().all(|row| !row.referenced));
            attempt
                .delete_audience_members(vec![Audience {
                    incarnation,
                    revision: 0,
                }])
                .await
        })
    })
    .await
    .unwrap();
    assert!(
        get(&store, crate::pubsub_publication::member_key(first))
            .await
            .is_none()
    );
    assert!(
        get(&store, crate::pubsub_publication::member_key(last))
            .await
            .is_none()
    );
    PubsubPort::with_attempt(&store, write(), move |attempt| {
        Box::pin(async move {
            assert!(
                attempt
                    .read_retired_audiences(None, NonZeroU32::MIN)
                    .await?
                    .rows
                    .is_empty()
            );
            let prefix = [
                crate::constants::PUBSUB_AUDIENCE_MEMBER_PREFIX,
                incarnation.as_bytes(),
            ]
            .concat();
            let chunks = crate::table_key_layout::chunk_prefix(&prefix, prefix.len() + 8)?;
            let end = crate::range::prefix_upper_bound(&chunks).unwrap();
            assert!(
                attempt
                    .attempt
                    .native_first_key_in_range(
                        &chunks,
                        &end,
                        false,
                        storage_types::ReadProtection::Snapshot,
                    )
                    .await?
                    .is_none(),
                "large retired settings leave no value chunks"
            );
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn given_twenty_one_accepted_subscribers_when_publication_restarts_after_first_page_then_original_audience_finishes_once()
 {
    let (root, store, topic, first) = poison_store().await;
    let identity = MessagingIdentity::default();
    let mut subscriptions = vec![first];
    for number in 1..=20 {
        let subscription = store
            .create_subscription(
                pubsub_provider::SubscriptionAcceptanceInput::capture(
                    Subscription::try_new(
                        SubscribeRequest {
                            topic_arn: topic.topic_arn.clone(),
                            protocol: SubscriptionProtocol::Queue,
                            endpoint: format!("arn:aws:sqs:us-east-1:000000000000:paged-{number}"),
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
        subscriptions.push(subscription);
    }
    let message_id = PubsubMessageId::new();
    store
        .accept_publish(
            PublishRequest {
                message_group_id: None,
                topic_arn: topic.topic_arn.clone(),
                message: "paged-publication".into(),
                subject: None,
                message_attributes: HashMap::new(),
            },
            message_id.clone(),
            false,
        )
        .await
        .unwrap();
    let intent_bytes = get(&store, crate::pubsub_publication::intent_key(&message_id))
        .await
        .unwrap();
    let intent: pubsub_provider::PublishIntent =
        storage_types::storage_serde::from_bytes(&intent_bytes).unwrap();
    assert_eq!(intent.confirmed, 21);
    let first_page = store
        .materialize_publish_chunks(
            PublishChunkClaimRequest {
                limit: PublishChunkClaimLimit::try_from(1_usize).unwrap(),
                now: Clock::now(&store),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(first_page.records, 10);
    assert_eq!(first_page.chunks, 1);
    let cursor_bytes = get(
        &store,
        crate::pubsub_publication::due_key(&message_id, intent.acceptance.accepted_at),
    )
    .await
    .unwrap();
    let cursor: pubsub_provider::PublishCursor =
        storage_types::storage_serde::from_bytes(&cursor_bytes).unwrap();
    assert_eq!(cursor.remaining, 11);
    assert!(cursor.after > 0);

    // The accepted audience survives later membership changes and reopening
    // the actual RocksDB store; only the saved cursor advances.
    let late = store
        .create_subscription(
            pubsub_provider::SubscriptionAcceptanceInput::capture(
                Subscription::try_new(
                    SubscribeRequest {
                        topic_arn: topic.topic_arn.clone(),
                        protocol: SubscriptionProtocol::Queue,
                        endpoint: "arn:aws:sqs:us-east-1:000000000000:late-subscriber".into(),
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
    store
        .delete_subscription(&subscriptions[20].subscription_arn)
        .await
        .unwrap();
    drop(store);
    let backend = RocksDbBackend::initialize(
        root.path().join("store"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store = KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
        .await
        .unwrap();
    for expected in [10, 1, 0] {
        let page = store
            .materialize_publish_chunks(
                PublishChunkClaimRequest {
                    limit: PublishChunkClaimLimit::try_from(1_usize).unwrap(),
                    now: Clock::now(&store),
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(page.records, expected);
    }
    assert!(
        PubsubProvider::next_publish_due(&store)
            .await
            .unwrap()
            .is_none()
    );
    for subscription in subscriptions {
        let id = DeliveryRecordId(format!("{}:{message_id}", subscription.subscription_arn));
        let (state, payload) = store.get_delivery(&id).await.unwrap().unwrap();
        assert_eq!(state.attempts, 0);
        assert_eq!(payload.message_id, message_id);
        assert_eq!(payload.message_body.as_deref(), Some("paged-publication"));
        assert_eq!(
            payload.subscription.unwrap().endpoint,
            subscription.endpoint
        );
    }
    let late_id = DeliveryRecordId(format!("{}:{message_id}", late.subscription_arn));
    assert!(store.get_delivery(&late_id).await.unwrap().is_none());
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

/// One materialized delivery of the store's subscription.
async fn deliver_one(
    store: &KvStore<RocksDbBackend>,
    topic: &Topic,
    subscription: &Subscription,
) -> pubsub_provider::DeliveryState {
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
    assert_eq!(
        store.materialize_publish_intents(32).await.unwrap().records,
        1
    );
    let id = DeliveryRecordId(format!("{}:{id}", subscription.subscription_arn));
    store.get_delivery(&id).await.unwrap().unwrap().0
}

/// Specular CR-D-17: the claim of an open breaker also ends an undecodable
/// state whose deadline has passed, as it does on SQL.
#[tokio::test]
async fn given_undecodable_state_past_deadline_when_deadline_only_claim_then_it_is_dropped() {
    let (_root, store, topic, subscription) = poison_store().await;
    let state = deliver_one(&store, &topic, &subscription).await;
    let state_key = crate::pubsub_schedule::state_key(&state.locator());
    put(&store, state_key.clone(), vec![0]).await;
    let now = state.retry_deadline + 1;
    let claims = store
        .claim_deliveries(DeliveryClaimRequest {
            terms: ClaimTerms {
                owner: "deadline".to_owned(),
                now,
                lease_until: now + 30_000,
            },
            asks: vec![DestinationAsk {
                destination: state.destination.clone(),
                take: std::num::NonZeroU32::new(8).unwrap(),
                mode: AskMode::DeadlineOnly,
            }],
        })
        .await
        .unwrap();
    assert!(claims.iter().all(|claim| claim.claimed.is_empty()));
    assert_eq!(get(&store, state_key).await, None);
    let payload_key = crate::pubsub_schedule::payload_key(&state.id);
    assert_eq!(get(&store, payload_key).await, None);
}

/// Specular CR-D-16: a state without its payload is damage, not absence, so
/// a repeated acceptance does not write a second state.
#[tokio::test]
async fn given_confirmation_without_payload_when_acceptance_repeats_then_no_second_state() {
    let (_root, store, topic, _) = poison_store().await;
    let message_id = PubsubMessageId::new();
    let input = pubsub_provider::SubscriptionAcceptanceInput::try_new(
        Subscription::try_new(
            SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Http,
                endpoint: "http://example.test/confirm".to_owned(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
            &MessagingIdentity::default(),
        )
        .unwrap(),
        Some(message_id.clone()),
    )
    .unwrap();
    let created = store.create_subscription(input.clone()).await.unwrap();
    let id = DeliveryRecordId(format!(
        "{}:{message_id}:confirmation",
        created.subscription_arn
    ));
    assert!(store.get_delivery(&id).await.unwrap().is_some());
    delete(&store, crate::pubsub_schedule::payload_key(&id)).await;
    assert!(store.get_delivery(&id).await.is_err());

    // Another due time would give another state key.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    store.create_subscription(input).await.unwrap();
    let destination = DestinationKey::of_confirmation(&created.subscription_arn);
    let claimed = claim(&store, &destination, Clock::now(&store) + 1_000).await;
    assert!(claimed.is_empty(), "a second state row was claimable");
}

/// Specular MC-12, CR-D-18 and CR-D-27: with neither value readable the sweep
/// cannot name the destination, so it sets the row aside itself and drops it
/// after the longest lifetime.
#[tokio::test]
async fn given_state_and_payload_undecodable_when_swept_then_row_moves_and_is_dropped_at_the_end() {
    let (_root, store, topic, subscription) = poison_store().await;
    let state = deliver_one(&store, &topic, &subscription).await;
    let mut key = crate::pubsub_schedule::state_key(&state.locator());
    put(&store, key.clone(), vec![0]).await;
    put(
        &store,
        crate::pubsub_schedule::payload_key(&state.id),
        vec![0],
    )
    .await;
    for (days, is_kept) in [(1, true), (24, false)] {
        let now = state.due_at + days * DAY;
        let store = store.clone().with_clock(std::sync::Arc::new(At(now)));
        let page = store
            .sweep_destination_heads(
                pubsub_provider::SweepCursor(vec![pubsub_provider::SweepLane::After(None)]),
                std::num::NonZeroU32::new(16).unwrap(),
            )
            .await
            .unwrap();
        assert!(page.heads.is_empty());
        assert_eq!(get(&store, key).await, None, "day {days}: the old key");
        key = crate::pubsub_schedule::state_key(&DeliveryLocator {
            due_at: now + HOUR,
            ..state.locator()
        });
        assert_eq!(
            get(&store, key.clone()).await.is_some(),
            is_kept,
            "day {days}"
        );
    }
}

struct At(storage_types::TimestampMillis);

impl Clock for At {
    fn now(&self) -> storage_types::TimestampMillis {
        self.0
    }
}
