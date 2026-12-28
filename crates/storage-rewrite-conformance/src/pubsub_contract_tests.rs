use std::collections::{HashMap, HashSet};

use pubsub_provider::{
    CreateTopicRequest, DeliveryRecordId, DeliveryTarget, GetSubscriptionAttributesRequest,
    GetTopicAttributesRequest, ListSubscriptionsRequest, ListTopicsRequest, PublishRequest,
    PubsubMessageId, SetTopicAttributesRequest, SubscribeRequest, Subscription, SubscriptionArn,
    SubscriptionAttributes, SubscriptionProtocol, TopicName,
};
use storage_types::MessagingIdentity;

use super::{
    pubsub_delivery_contract_tests::{claim_at, publish, sqs_subscription},
    test_support::TestStore,
};

pub(super) async fn create_topic(
    fixture: &TestStore,
    name: &str,
    attributes: HashMap<String, String>,
) -> anyhow::Result<pubsub_provider::Topic> {
    let topic = pubsub_provider::Topic::try_new(
        CreateTopicRequest {
            name: TopicName::new(name)?,
            attributes,
            tags: std::collections::BTreeMap::new(),
        },
        &MessagingIdentity::default(),
    )
    .map_err(|err| anyhow::anyhow!("topic request: {err:?}"))?;
    fixture
        .pubsub_provider
        .create_topic(topic)
        .await
        .map_err(|err| anyhow::anyhow!("create topic failed: {err:?}"))
}

/// The SQS endpoint form that SNS accepts: a queue ARN (AWS, section 13).
pub(super) fn queue_arn(name: &str) -> String {
    format!("arn:aws:sqs:us-east-1:000000000000:{name}")
}

/// `Subscribe` as the manager performs it: validate, then store.
pub(super) async fn subscribe(
    fixture: &TestStore,
    request: SubscribeRequest,
) -> anyhow::Result<pubsub_provider::Subscription> {
    let subscription = Subscription::try_new(request, &MessagingIdentity::default())
        .map_err(|err| anyhow::anyhow!("subscribe request: {err:?}"))?;
    fixture
        .pubsub_provider
        .create_subscription(
            pubsub_provider::SubscriptionAcceptanceInput::capture(subscription).unwrap(),
        )
        .await
        .map_err(|err| anyhow::anyhow!("subscribe failed: {err:?}"))
}

/// SNS-IDENT-01 and SNS-ATTR-01: repeated creation keeps the topic identity,
/// and DisplayName and subscription counts persist.
///
/// Ports `sqlite_pubsub_provider_persists_topic_subscription_and_attributes`
/// and the KV `..._persists_topic_subscription_and_attributes` DisplayName
/// branch plus `memory_tests.rs`
/// `set_topic_attributes_updates_display_name`
/// and `get_topic_attributes_includes_empty_display_name_by_default`.
#[tokio::test]
async fn given_topic_when_created_again_and_updated_then_identity_and_attributes_persist()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        // Default DisplayName is empty.
        let default_topic = create_topic(&fixture, "sns-attr-default", HashMap::new()).await?;
        let repeated = create_topic(&fixture, "sns-attr-default", HashMap::new()).await?;
        anyhow::ensure!(
            default_topic.topic_arn == repeated.topic_arn,
            "idempotent topic changed ARN"
        );
        let topics = fixture
            .pubsub_provider
            .list_topics(ListTopicsRequest { next_token: None })
            .await?
            .topics;
        anyhow::ensure!(
            topics
                .iter()
                .any(|topic| topic.topic_arn == default_topic.topic_arn),
            "idempotent topic missing from list"
        );
        let default_attrs = fixture
            .pubsub_provider
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: default_topic.topic_arn.clone(),
            })
            .await?
            .attributes;
        anyhow::ensure!(
            default_attrs.get("DisplayName") == Some(&String::new()),
            "default DisplayName wrong: {default_attrs:?}"
        );
        // DisplayName set at creation persists.
        let named = create_topic(
            &fixture,
            "sns-attr-named",
            HashMap::from([("DisplayName".to_string(), "Orders".to_string())]),
        )
        .await?;
        let named_attrs = fixture
            .pubsub_provider
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: named.topic_arn.clone(),
            })
            .await?
            .attributes;
        anyhow::ensure!(
            named_attrs.get("DisplayName") == Some(&"Orders".to_string()),
            "DisplayName not persisted: {named_attrs:?}"
        );
        // Set updates DisplayName.
        fixture
            .pubsub_provider
            .set_topic_attributes(SetTopicAttributesRequest {
                topic_arn: named.topic_arn.clone(),
                attributes: HashMap::from([("DisplayName".to_string(), "Renamed".to_string())]),
            })
            .await?;
        let renamed = fixture
            .pubsub_provider
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: named.topic_arn.clone(),
            })
            .await?
            .attributes;
        anyhow::ensure!(
            renamed.get("DisplayName") == Some(&"Renamed".to_string()),
            "DisplayName update lost: {renamed:?}"
        );
        // One queue subscription confirms immediately.
        sqs_subscription(&fixture, &named.topic_arn, "sns-attr-queue", &[]).await;
        let counted = fixture
            .pubsub_provider
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: named.topic_arn,
            })
            .await?
            .attributes;
        anyhow::ensure!(
            counted.get("SubscriptionsConfirmed") == Some(&"1".to_string()),
            "confirmed count wrong: {counted:?}"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SNS-ATTR-02: subscription attributes preserve identity, raw delivery
/// and extra JSON.
///
/// Ports `memory_tests.rs`
/// `subscription_persists_extra_json_for_custom_senders`
/// and `set_subscription_attributes_preserves_subscription_identity` plus
/// the SQLite `..._persists_topic_subscription_and_attributes` raw/extra
/// assertions.
#[tokio::test]
async fn given_subscription_when_attributes_then_identity_preserved() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let topic = create_topic(&fixture, "sns-subattr", HashMap::new()).await?;
        let subscription = subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.com/hook".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::json!({"token_ref":"secret/oauth/orders"}),
            },
        )
        .await?;
        let updated = fixture
            .pubsub_provider
            .set_subscription_attributes(
                &subscription.subscription_arn.clone(),
                SubscriptionAttributes::parse(
                    &HashMap::from([("RawMessageDelivery".to_string(), "true".to_string())]),
                    &MessagingIdentity::default(),
                )?,
            )
            .await?;
        anyhow::ensure!(
            updated.subscription_arn == subscription.subscription_arn,
            "set attributes changed subscription identity"
        );
        anyhow::ensure!(
            updated.raw_message_delivery,
            "RawMessageDelivery not applied"
        );
        let listed = fixture
            .pubsub_provider
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.topic_arn.clone()),
                next_token: None,
            })
            .await?
            .subscriptions;
        anyhow::ensure!(listed.len() == 1, "expected one subscription");
        anyhow::ensure!(
            listed[0].extra_json["token_ref"] == "secret/oauth/orders",
            "extra_json lost"
        );
        anyhow::ensure!(listed[0].raw_message_delivery, "listed raw flag lost");
        let attrs = fixture
            .pubsub_provider
            .get_subscription_attributes(GetSubscriptionAttributesRequest {
                subscription_arn: subscription.subscription_arn,
            })
            .await?
            .attributes;
        anyhow::ensure!(
            attrs.get("RawMessageDelivery") == Some(&"true".to_string()),
            "subscription attributes missing raw flag: {attrs:?}"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SNS-ROUTE-01: per-topic subscription scans do not overlap by prefix.
///
/// Ports `sorted_kv_pubsub_provider_topic_subscription_scans_do_not_overlap_by_prefix`.
#[tokio::test]
async fn given_topics_when_prefix_overlaps_then_list_isolated() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let short = create_topic(&fixture, "px-short", HashMap::new()).await?;
        let long = create_topic(&fixture, "px-short-long", HashMap::new()).await?;
        subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: short.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.test/short".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
        )
        .await?;
        subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: long.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.test/long".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
        )
        .await?;
        let short_subs = fixture
            .pubsub_provider
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(short.topic_arn),
                next_token: None,
            })
            .await?
            .subscriptions;
        anyhow::ensure!(
            short_subs.len() == 1 && short_subs[0].endpoint == "https://example.test/short",
            "prefix scan leaked: {:?}",
            short_subs
                .iter()
                .map(|sub| &sub.endpoint)
                .collect::<Vec<_>>()
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SNS-SNAPSHOT-01 and SNS-DELETE-01: subscription deletion before
/// materialization and topic deletion after it preserve the accepted payload.
#[tokio::test]
async fn given_accepted_publish_when_subscription_or_topic_deleted_then_delivery_snapshot_preserved()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        for delete_topic in [false, true] {
            let name = if delete_topic {
                "sns-delete"
            } else {
                "sns-snapshot"
            };
            let topic = create_topic(&fixture, name, HashMap::new()).await?;
            let subscription = sqs_subscription(&fixture, &topic.topic_arn, name, &[]).await;
            let message = publish(&fixture, &topic.topic_arn, "retained", HashMap::new()).await;
            let id = DeliveryRecordId(format!("{}:{message}", subscription.subscription_arn));
            let previous_payload = if delete_topic {
                anyhow::ensure!(
                    fixture
                        .pubsub_provider
                        .materialize_publish_intents(10)
                        .await?
                        .records
                        == 1
                );
                let payload = fixture.pubsub_provider.get_delivery(&id).await?.unwrap().1;
                fixture
                    .pubsub_provider
                    .delete_topic(&topic.topic_arn)
                    .await?;
                Some(payload)
            } else {
                fixture
                    .pubsub_provider
                    .delete_subscription(&subscription.subscription_arn)
                    .await?;
                anyhow::ensure!(
                    fixture
                        .pubsub_provider
                        .materialize_publish_intents(10)
                        .await?
                        .records
                        == 1
                );
                None
            };
            anyhow::ensure!(
                fixture
                    .pubsub_provider
                    .get_subscription(&subscription.subscription_arn)
                    .await?
                    .is_none(),
                "deleted subscription remains: {name}"
            );
            let payload = fixture
                .pubsub_provider
                .get_delivery(&id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("accepted delivery missing: {name}"))?
                .1;
            if let Some(previous) = previous_payload {
                anyhow::ensure!(
                    payload == previous,
                    "topic deletion changed accepted payload"
                );
            }
            anyhow::ensure!(payload.message_body.as_deref() == Some("retained"));
            anyhow::ensure!(
                payload.subscription == Some(subscription),
                "delivery snapshot diverged: {name}"
            );
        }
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn accepted_settings_survive_changes_cleanup_and_topic_recreation() -> anyhow::Result<()> {
    let store = TestStore::new().await;
    let provider = &store.pubsub_provider;
    let topic = create_topic(&store, "recreated", HashMap::new())
        .await?
        .topic_arn;
    let old = sqs_subscription(&store, &topic, "first", &[]).await;
    let first = publish(&store, &topic, "before", HashMap::new()).await;
    let updated = provider
        .set_subscription_attributes(
            &old.subscription_arn,
            SubscriptionAttributes::parse(
                &HashMap::from([("RawMessageDelivery".to_owned(), "true".to_owned())]),
                &MessagingIdentity::default(),
            )?,
        )
        .await?;
    let second = publish(&store, &topic, "after", HashMap::new()).await;
    provider.delete_topic(&topic).await?;
    create_topic(&store, "recreated", HashMap::new()).await?;
    sqs_subscription(&store, &topic, "replacement", &[]).await;
    let sweep = || async {
        let mut after = None;
        for _ in 0..4 {
            after = provider
                .sweep_retired_audiences(after, std::num::NonZeroU32::MIN)
                .await?;
            if after.is_none() {
                return Ok::<(), pubsub_provider::PubsubError>(());
            }
        }
        panic!("retired audience scan did not finish")
    };
    sweep().await?;
    let report = provider.materialize_publish_intents(10).await?;
    assert_eq!((report.records, report.more), (2, false));
    sweep().await?;
    for (message, expected) in [(first, old), (second, updated)] {
        let id = DeliveryRecordId(format!("{}:{message}", expected.subscription_arn));
        let payload = provider.get_delivery(&id).await?.unwrap().1;
        assert_eq!(payload.subscription, Some(expected));
    }
    store.finish().await;
    Ok(())
}

#[tokio::test]
async fn given_retired_settings_fill_a_page_when_materialized_then_empty_progress_reaches_current_settings()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let provider = &store.pubsub_provider;
    let topic = create_topic(&store, "retired-pages", HashMap::new())
        .await?
        .topic_arn;
    let mut subscription = sqs_subscription(&store, &topic, "current", &[]).await;
    // Leave retired settings in storage so the first ten rows contain no
    // member of the audience accepted by the following publication.
    for index in 0..11 {
        subscription = provider
            .set_subscription_attributes(
                &subscription.subscription_arn,
                SubscriptionAttributes::parse(
                    &HashMap::from([(
                        "RawMessageDelivery".to_owned(),
                        (index % 2 == 0).to_string(),
                    )]),
                    &MessagingIdentity::default(),
                )?,
            )
            .await?;
    }
    let message = publish(&store, &topic, "current-settings", HashMap::new()).await;
    let empty = provider.materialize_publish_intents(1).await?;
    assert_eq!((empty.chunks, empty.records, empty.more), (1, 0, true));
    let final_page = provider.materialize_publish_intents(1).await?;
    assert_eq!((final_page.chunks, final_page.records), (1, 1));
    let id = DeliveryRecordId(format!("{}:{message}", subscription.subscription_arn));
    let payload = provider.get_delivery(&id).await?.unwrap().1;
    assert_eq!(payload.subscription, Some(subscription));
    assert_eq!(payload.message_body.as_deref(), Some("current-settings"));
    let drained = provider.materialize_publish_intents(1).await?;
    assert_eq!((drained.records, drained.more), (0, false));
    store.finish().await;
    Ok(())
}

/// SNS-FILTER-01: confirmed/pending protocols select targets; pending is
/// excluded.
///
/// Ports `given_confirmed_and_pending_protocols_when_accepting_publish_then_targets_and_filter_match`:
/// queue subscriptions target BuiltIn, confirmed HTTP targets
/// CustomSender when enabled, pending HTTP is filtered out.
#[tokio::test]
async fn given_publish_when_protocols_mixed_then_targets_and_pending_filtered() -> anyhow::Result<()>
{
    let fixture = TestStore::new().await;
    let outcome = async {
        let topic = create_topic(&fixture, "sns-protocol", HashMap::new()).await?;
        let queue = sqs_subscription(&fixture, &topic.topic_arn, "protocol-queue", &[]).await;
        let confirmed = subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Http,
                endpoint: "http://confirmed.example/hook".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
        )
        .await?;
        let token = confirmed
            .confirmation
            .token()
            .ok_or_else(|| anyhow::anyhow!("confirmed sub lacks token"))?
            .to_string();
        fixture
            .pubsub_provider
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.topic_arn.clone(),
                token,
            })
            .await?;
        let pending = subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Http,
                endpoint: "http://pending.example/hook".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
        )
        .await?;
        let message_id = PubsubMessageId::new_from_string("message-protocol")?;
        fixture
            .pubsub_provider
            .accept_publish(
                PublishRequest {
                    message_group_id: None,
                    topic_arn: topic.topic_arn,
                    message: "body".to_string(),
                    subject: None,
                    message_attributes: HashMap::new(),
                },
                message_id.clone(),
                true,
            )
            .await?;
        let materialized = fixture
            .pubsub_provider
            .materialize_publish_intents(10)
            .await?
            .records;
        anyhow::ensure!(
            materialized == 2,
            "expected 2 deliveries, got {materialized}"
        );
        for (subscription, target) in [
            (&queue, Some(DeliveryTarget::BuiltIn)),
            (&confirmed, Some(DeliveryTarget::CustomSender)),
            (&pending, None),
        ] {
            let actual = fixture
                .pubsub_provider
                .get_delivery(&DeliveryRecordId(format!(
                    "{}:{message_id}",
                    subscription.subscription_arn,
                )))
                .await?
                .map(|(_, payload)| payload.target);
            anyhow::ensure!(
                actual == target,
                "wrong target for {}",
                subscription.endpoint
            );
        }
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SNS-LIFECYCLE-01: accepted intents are not claimable before
/// materialization.
///
/// Ports `sorted_kv_publish_requires_intent_materialization_before_claim`.
#[tokio::test]
async fn given_publish_when_accepted_then_not_claimable_before_materialize() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let topic = create_topic(&fixture, "sns-lifecycle", HashMap::new()).await?;
        let mut expected = Vec::new();
        for index in 0..2 {
            let sub = sqs_subscription(
                &fixture,
                &topic.topic_arn,
                &format!("claim-queue-{index}"),
                &[],
            )
            .await;
            expected.push(sub.subscription_arn);
        }
        let message_id = publish(
            &fixture,
            &topic.topic_arn,
            "claim-lifecycle-body",
            HashMap::new(),
        )
        .await;
        let now = fixture.now();
        let before = claim_at(&fixture, "before-materialize", now).await;
        anyhow::ensure!(
            before.is_empty(),
            "intents claimable before materialization"
        );
        let materialized = fixture
            .pubsub_provider
            .materialize_publish_intents(10)
            .await?
            .records;
        anyhow::ensure!(materialized == 2, "expected 2, got {materialized}");
        let claims = claim_at(&fixture, "after-materialize", now).await;
        for delivery in &claims {
            anyhow::ensure!(
                delivery.payload.message_body.as_deref() == Some("claim-lifecycle-body"),
                "delivery payload diverged"
            );
            anyhow::ensure!(
                delivery
                    .state
                    .lease
                    .as_ref()
                    .map(|lease| lease.owner.as_str())
                    == Some("after-materialize"),
                "delivery lease not held by the claimant"
            );
        }
        let mut actual = claims
            .into_iter()
            .map(|claimed| claimed.state.id)
            .collect::<Vec<_>>();
        actual.sort_by(|left, right| left.0.cmp(&right.0));
        let mut expected_ids = expected
            .into_iter()
            .map(|arn| DeliveryRecordId(format!("{arn}:{message_id}")))
            .collect::<Vec<_>>();
        expected_ids.sort_by(|left, right| left.0.cmp(&right.0));
        anyhow::ensure!(actual == expected_ids, "claimed ids diverged");
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SNS-SNAPSHOT-02: publish snapshots are immutable across mutation and
/// topic deletion, and chunked materialization drains exactly once.
///
/// Ports `sorted_kv_publish_intent_uses_immutable_chunked_subscription_snapshot`
/// sequentially (concurrent materialization is covered by SNS-CLAIM-02):
/// 12 subscriptions chunk into 10 + 2; a raw-flag mutation and topic
/// delete before materialization must not leak into snapshots.
#[tokio::test]
async fn given_publish_when_many_subscriptions_then_snapshots_immutable_and_drained()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let topic = create_topic(&fixture, "sns-chunks", HashMap::new()).await?;
        let mut subscriptions = Vec::new();
        for index in 0..12 {
            subscriptions.push(
                sqs_subscription(
                    &fixture,
                    &topic.topic_arn,
                    &format!("chunk-queue-{index}"),
                    &[],
                )
                .await,
            );
        }
        let message_id = publish(&fixture, &topic.topic_arn, "snapshot-body", HashMap::new()).await;
        // Mutate after acceptance and delete the topic: snapshots must
        // stay frozen at acceptance time.
        fixture
            .pubsub_provider
            .set_subscription_attributes(
                &subscriptions[0].subscription_arn.clone(),
                SubscriptionAttributes::parse(
                    &HashMap::from([("RawMessageDelivery".to_string(), "true".to_string())]),
                    &MessagingIdentity::default(),
                )?,
            )
            .await?;
        fixture
            .pubsub_provider
            .delete_topic(&topic.topic_arn)
            .await?;
        let mut total = 0usize;
        for _ in 0..4 {
            let advanced = fixture
                .pubsub_provider
                .materialize_publish_intents(10)
                .await?
                .records;
            total += advanced;
            if advanced == 0 {
                break;
            }
        }
        anyhow::ensure!(total == 12, "expected 12 deliveries, got {total}");
        for (index, subscription) in subscriptions.iter().enumerate() {
            let record = fixture
                .pubsub_provider
                .get_delivery(&DeliveryRecordId(format!(
                    "{}:{message_id}",
                    subscription.subscription_arn
                )))
                .await
                .map(|row| row.map(|(_, payload)| payload))?
                .ok_or_else(|| anyhow::anyhow!("chunk delivery missing"))?;
            let snapshot = record
                .subscription
                .clone()
                .ok_or_else(|| anyhow::anyhow!("delivery lacks snapshot"))?;
            anyhow::ensure!(
                snapshot.subscription_arn == subscription.subscription_arn,
                "snapshot ARN diverged"
            );
            anyhow::ensure!(
                snapshot.endpoint == queue_arn(&format!("chunk-queue-{index}")),
                "snapshot endpoint diverged"
            );
            anyhow::ensure!(
                !snapshot.raw_message_delivery,
                "snapshot leaked post-accept mutation"
            );
        }
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// Missing topics and subscriptions stay absent; a bad confirmation token
/// cannot confirm a real pending subscription.
#[tokio::test]
async fn given_missing_when_observed_then_fail_closed_without_effect() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let missing_topic =
            pubsub_provider::TopicArn::new("arn:aws:sns:us-east-1:000000000000:sns-missing")?;
        let topic = fixture.pubsub_provider.get_topic(&missing_topic).await?;
        anyhow::ensure!(topic.is_none(), "missing topic unexpectedly resolved");
        let attrs = fixture
            .pubsub_provider
            .get_topic_attributes(GetTopicAttributesRequest {
                topic_arn: missing_topic.clone(),
            })
            .await;
        anyhow::ensure!(
            matches!(
                attrs,
                Err(pubsub_provider::PubsubError::ResourceNotFound {
                    resource_type: "topic",
                    ..
                })
            ),
            "missing topic attrs wrong error: {attrs:?}"
        );
        let missing_sub =
            SubscriptionArn::new("arn:aws:sns:us-east-1:000000000000:sns-missing:sub")?;
        let sub = fixture
            .pubsub_provider
            .get_subscription(&missing_sub)
            .await?;
        anyhow::ensure!(sub.is_none(), "missing subscription resolved");
        // Bad confirm token on a real pending subscription fails closed.
        let topic = create_topic(&fixture, "sns-badtoken", HashMap::new()).await?;
        subscribe(
            &fixture,
            SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.test/badtoken".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::Value::Null,
            },
        )
        .await?;
        let bad = fixture
            .pubsub_provider
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.topic_arn,
                token: "bad-token".to_string(),
            })
            .await;
        anyhow::ensure!(
            matches!(
                bad,
                Err(pubsub_provider::PubsubError::Validation {
                    kind: pubsub_provider::PubsubValidationKind::InvalidToken,
                    ..
                })
            ),
            "bad token wrong error: {bad:?}"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_native_publish_when_attributes_are_validated_then_types_and_limits_are_enforced()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let result = async {
        let topic = create_topic(&fixture, "typed-attributes", HashMap::new()).await?;
        let mut request = PublishRequest {
            message_group_id: None,
            topic_arn: topic.topic_arn,
            message: "body".to_owned(),
            subject: None,
            message_attributes: (0..11)
                .map(|index| {
                    (
                        format!("attr{index}"),
                        pubsub_provider::MessageAttribute::String("value".to_owned()),
                    )
                })
                .collect(),
        };
        fixture
            .pubsub_provider
            .accept_publish(
                request.clone(),
                pubsub_provider::PubsubMessageId::new(),
                false,
            )
            .await?;
        for attribute in [
            pubsub_provider::MessageAttribute::Number("1e126".into()),
            pubsub_provider::MessageAttribute::Number("1e-129".into()),
            pubsub_provider::MessageAttribute::Binary(Vec::new()),
        ] {
            request.message_attributes = HashMap::from([("test".into(), attribute)]);
            anyhow::ensure!(
                fixture
                    .pubsub_provider
                    .accept_publish(
                        request.clone(),
                        pubsub_provider::PubsubMessageId::new(),
                        false
                    )
                    .await
                    .is_err()
            );
        }
        // SNS preserves String.Array text even when it is not a JSON array.
        for value in ["[{}]", "not-a-json-array"] {
            request.message_attributes = HashMap::from([(
                "test".into(),
                pubsub_provider::MessageAttribute::StringArray(value.into()),
            )]);
            fixture
                .pubsub_provider
                .accept_publish(
                    request.clone(),
                    pubsub_provider::PubsubMessageId::new(),
                    false,
                )
                .await?;
        }
        request.message_attributes.clear();
        request.subject = Some("s".repeat(100));
        fixture
            .pubsub_provider
            .accept_publish(
                request.clone(),
                pubsub_provider::PubsubMessageId::new(),
                false,
            )
            .await?;
        request.subject = Some("s".repeat(101));
        anyhow::ensure!(
            fixture
                .pubsub_provider
                .accept_publish(
                    request.clone(),
                    pubsub_provider::PubsubMessageId::new(),
                    false
                )
                .await
                .is_err()
        );

        request.subject = Some("line\nbreak".to_owned());
        anyhow::ensure!(
            fixture
                .pubsub_provider
                .accept_publish(request, pubsub_provider::PubsubMessageId::new(), false)
                .await
                .is_err()
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    result
}

#[tokio::test]
async fn given_large_binary_attribute_when_fanout_is_materialized_then_all_values_round_trip()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let result = async {
        let topic = create_topic(
            &fixture,
            "large-binary-fanout",
            HashMap::from([("MaximumMessageSize".to_owned(), "1048576".to_owned())]),
        )
        .await?;
        for index in 0..10 {
            subscribe(
                &fixture,
                SubscribeRequest {
                    topic_arn: topic.topic_arn.clone(),
                    protocol: SubscriptionProtocol::Queue,
                    endpoint: queue_arn(&format!("large-{index}")),
                    attributes: HashMap::new(),
                    extra_json: serde_json::Value::Null,
                },
            )
            .await?;
        }
        let mut entropy = 1_u64;
        let bytes = (0..1_048_560)
            .map(|_| {
                entropy ^= entropy << 13;
                entropy ^= entropy >> 7;
                entropy ^= entropy << 17;
                entropy as u8
            })
            .collect();
        let attribute = pubsub_provider::MessageAttribute::Binary(bytes);
        fixture
            .pubsub_provider
            .accept_publish(
                PublishRequest {
                    message_group_id: None,
                    topic_arn: topic.topic_arn,
                    message: "body".into(),
                    subject: None,
                    message_attributes: HashMap::from([("blob".into(), attribute.clone())]),
                },
                PubsubMessageId::new(),
                false,
            )
            .await?;
        let mut materialized = 0;
        for _ in 0..12 {
            let report = fixture
                .pubsub_provider
                .materialize_publish_intents(32)
                .await?;
            anyhow::ensure!(
                report.records <= 1,
                "large payload fanout exceeded its byte budget"
            );
            materialized += report.records;
            if materialized == 10 {
                break;
            }
        }
        anyhow::ensure!(
            materialized == 10,
            "large fanout did not make bounded progress"
        );
        let now = fixture.now() + 1_000;
        let mut claimed_ids = HashSet::new();
        // Providers can return a short claim page at their byte budget.
        for _ in 0..10 {
            let claimed = claim_at(&fixture, "large-binary-test", now).await;
            if claimed.is_empty() {
                break;
            }
            for record in claimed {
                anyhow::ensure!(record.payload.message_attributes.get("blob") == Some(&attribute));
                anyhow::ensure!(
                    claimed_ids.insert(record.state.id.0),
                    "delivery was claimed twice"
                );
            }
        }
        anyhow::ensure!(claimed_ids.len() == 10);
        Ok(())
    }
    .await;
    fixture.finish().await;
    result
}

#[cfg(target_os = "macos")]
#[test]
#[ignore = "manual peak-memory measurement; normal tests cover the same fanout contract"]
fn given_large_binary_fanout_when_run_in_isolated_process_then_peak_memory_is_reported() {
    let binary = std::env::current_exe().unwrap();
    let result = std::process::Command::new("/usr/bin/time")
        .arg("-l").arg(binary).args([
            "--exact", "pubsub_contract_tests::given_large_binary_attribute_when_fanout_is_materialized_then_all_values_round_trip", "--nocapture",
        ]).output().unwrap();
    assert!(
        result.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    eprintln!(
        "large_binary_fanout_isolated_process\n{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}
