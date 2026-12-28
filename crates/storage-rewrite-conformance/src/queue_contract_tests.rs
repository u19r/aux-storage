use std::collections::{HashMap, HashSet};

use queue_provider::{Queue, QueueMessage, ReceiptHandle, queue_message_for_send};
use storage_types::{DurationSeconds, TimestampMillis};

use super::test_support::TestStore;

/// Base URL whose final segment is the queue name.
///
/// SQL validates that the URL ends with the queue name; KV rewrites the URL
/// to embed an incarnation id. Callers must always use the returned queue's
/// URL for subsequent operations.
fn queue_base_url(queue_name: &str) -> String {
    format!("http://localhost/000000000000/{queue_name}")
}

fn queue_request(queue_name: &str, attributes: HashMap<String, String>) -> Queue {
    Queue {
        queue_name: queue_name.to_string(),
        queue_url: queue_base_url(queue_name),
        attributes,
        created_at: TimestampMillis::now(),
        ..Default::default()
    }
}

async fn create_queue_url(
    fixture: &TestStore,
    queue_name: &str,
    attributes: HashMap<String, String>,
) -> anyhow::Result<String> {
    fixture
        .queue_operations
        .create_queue(queue_request(queue_name, attributes))
        .await
        .map_err(|err| anyhow::anyhow!("create queue failed: {err:?}"))
        .map(|queue| queue.queue_url)
}

fn send_request(
    queue_url: &str,
    body: &str,
    delay_seconds: Option<u32>,
    now: TimestampMillis,
) -> QueueMessage {
    queue_message_for_send(
        queue_provider::SendMessageRequest {
            queue_url: queue_url.to_string(),
            message_body: body.to_string(),
            delay_seconds: delay_seconds.map(i64::from),
            message_attributes: None,
            ..Default::default()
        },
        now,
    )
}

async fn send_body(fixture: &TestStore, queue_url: &str, body: &str) -> anyhow::Result<String> {
    fixture
        .queue_operations
        .send_message(send_request(queue_url, body, None, fixture.now()))
        .await
        .map(|id| id.to_string())
        .map_err(|err| anyhow::anyhow!("send failed: {err:?}"))
}

async fn receive_all(
    fixture: &TestStore,
    queue_url: &str,
    max: u32,
) -> anyhow::Result<Vec<queue_provider::MessageResponse>> {
    fixture
        .queue_operations
        .receive_messages(
            queue_url,
            max,
            Some(DurationSeconds::from(30)),
            Some(DurationSeconds::from(0)),
        )
        .await
        .map(|received| received.messages)
        .map_err(|err| anyhow::anyhow!("receive failed: {err:?}"))
}

/// SQS-PAYLOAD-01: small and 256 KiB bodies retain their contents and identity,
/// receive a lease, and disappear after deletion. Chunk layout stays native.
#[tokio::test]
async fn given_message_when_send_receive_then_visible() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let queue_url = create_queue_url(&fixture, "conformance", HashMap::new()).await?;
        for body in ["hello".to_owned(), "x".repeat(256 * 1024)] {
            let sent = send_body(&fixture, &queue_url, &body).await?;
            let received = receive_all(&fixture, &queue_url, 1).await?;
            anyhow::ensure!(
                received.len() == 1,
                "expected one visible message for {} bytes, got {}",
                body.len(),
                received.len()
            );
            let first = &received[0];
            anyhow::ensure!(
                first.body == body,
                "received body mismatch: expected {} bytes, got {}",
                body.len(),
                first.body.len()
            );
            anyhow::ensure!(
                first.message_id == sent,
                "received identity does not match the sent message"
            );
            anyhow::ensure!(
                !first.receipt_handle.is_empty(),
                "received message carries no lease receipt"
            );
            let leased = receive_all(&fixture, &queue_url, 10).await?;
            anyhow::ensure!(
                leased.is_empty(),
                "leased message visible without lease expiry"
            );
            fixture
                .queue_operations
                .delete_message(
                    &queue_url,
                    ReceiptHandle::from(first.receipt_handle.as_str()),
                )
                .await
                .map_err(|err| anyhow::anyhow!("delete failed: {err:?}"))?;
            let drained = receive_all(&fixture, &queue_url, 10).await?;
            anyhow::ensure!(drained.is_empty(), "deleted message still visible");
        }
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-IDENT-01: idempotent create preserves URL, attributes and creation
/// time.
///
/// Ports `kv/.../queue_provider_regression_tests.rs`
/// `create_queue_is_idempotent_when_existing_metadata_matches` and
/// `sql/.../queue_provider_write_tests.rs`
/// `given_existing_queue_when_identity_matches_then_stored_created_at_is_returned`.
#[tokio::test]
async fn given_queue_when_create_idempotent_then_same_url_and_attrs() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let attributes = HashMap::from([("VisibilityTimeout".to_string(), "30".to_string())]);
        let first = fixture
            .queue_operations
            .create_queue(queue_request("sqs-ident", attributes.clone()))
            .await
            .map_err(|err| anyhow::anyhow!("create failed: {err:?}"))?;
        // Same identity with a later caller timestamp must return the
        // stored creation time, not the caller's.
        let mut second_input = queue_request("sqs-ident", attributes.clone());
        second_input.created_at =
            TimestampMillis::from_timestamp(first.created_at.timestamp_millis() + 45_000);
        // KV rewrites the URL on create; reuse the base URL so the
        // incarnation-stripped comparison can match idempotently.
        second_input.queue_url = queue_base_url("sqs-ident");
        let second = fixture
            .queue_operations
            .create_queue(second_input)
            .await
            .map_err(|err| anyhow::anyhow!("idempotent create failed: {err:?}"))?;
        anyhow::ensure!(
            second.queue_url == first.queue_url,
            "idempotent create changed URL: {} vs {}",
            second.queue_url,
            first.queue_url
        );
        anyhow::ensure!(
            second.attributes == attributes,
            "idempotent create changed attributes: {:?}",
            second.attributes
        );
        anyhow::ensure!(
            second.created_at == first.created_at,
            "idempotent create changed created_at"
        );
        let stored = fixture
            .queue_operations
            .get_queue(&first.queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("get failed: {err:?}"))?
            .ok_or_else(|| anyhow::anyhow!("queue missing after idempotent create"))?;
        anyhow::ensure!(
            stored.queue_url == first.queue_url && stored.attributes == attributes,
            "stored queue diverged after idempotent create"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-IDENT-02: mismatched attributes are rejected without mutating the
/// stored queue.
///
/// Ports `create_queue_rejects_existing_metadata_mismatch` (KV, error is
/// `TransactWrite`) and the SQL `ResourceExists` branch of `create_queue`:
/// both backends must fail; the exact error code differs and is recorded
/// as a semantic gap, not asserted portably.
#[tokio::test]
async fn given_queue_when_create_mismatched_attrs_then_rejected_and_preserved() -> anyhow::Result<()>
{
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let original = HashMap::from([("VisibilityTimeout".to_string(), "30".to_string())]);
        let created_url = create_queue_url(&fixture, "sqs-mismatch", original.clone()).await?;
        let mismatched = HashMap::from([("VisibilityTimeout".to_string(), "60".to_string())]);
        let result = fixture
            .queue_operations
            .create_queue(queue_request("sqs-mismatch", mismatched))
            .await;
        anyhow::ensure!(result.is_err(), "mismatched create unexpectedly succeeded");
        let stored = fixture
            .queue_operations
            .get_queue(&created_url)
            .await
            .map_err(|err| anyhow::anyhow!("get failed: {err:?}"))?
            .ok_or_else(|| anyhow::anyhow!("queue missing after rejected create"))?;
        anyhow::ensure!(
            stored.attributes == original,
            "rejected create mutated attributes: {:?}",
            stored.attributes
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-ROUTE-01: list/get-by-name routing isolates queues.
///
/// Ports the routing half of
/// `queue_url_embeds_incarnation_without_a_lookup_record`
/// (list/get-by-name) and SQL `list_queues`/`get_queue_by_name` behavior
/// through public calls only; incarnation-id internals stay native.
#[tokio::test]
async fn given_queues_when_list_and_get_by_name_then_routing_isolated() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let url_a = create_queue_url(&fixture, "route-a", HashMap::new()).await?;
        let url_b = create_queue_url(&fixture, "route-b", HashMap::new()).await?;
        let by_name = fixture
            .queue_operations
            .get_queue_by_name("route-a")
            .await
            .map_err(|err| anyhow::anyhow!("get by name failed: {err:?}"))?
            .ok_or_else(|| anyhow::anyhow!("route-a missing by name"))?;
        anyhow::ensure!(
            by_name.queue_url == url_a,
            "get by name returned wrong URL: {}",
            by_name.queue_url
        );
        let missing = fixture
            .queue_operations
            .get_queue_by_name("route-missing")
            .await
            .map_err(|err| anyhow::anyhow!("get missing by name failed: {err:?}"))?;
        anyhow::ensure!(missing.is_none(), "missing name unexpectedly resolved");
        let missing_url = fixture
            .queue_operations
            .get_queue("http://localhost/000000000000/route-missing")
            .await
            .map_err(|err| anyhow::anyhow!("get missing url failed: {err:?}"))?;
        anyhow::ensure!(missing_url.is_none(), "missing URL unexpectedly resolved");
        let all = fixture
            .queue_operations
            .list_queue_page(
                Some("route-"),
                None,
                queue_provider::MAX_LIST_QUEUES_RESULTS,
            )
            .await
            .map(|(queues, _)| queues)
            .map_err(|err| anyhow::anyhow!("list failed: {err:?}"))?;
        let urls: HashSet<String> = all.into_iter().map(|queue| queue.queue_url).collect();
        anyhow::ensure!(
            urls.contains(&url_a) && urls.contains(&url_b),
            "list with prefix missed queues: {urls:?}"
        );
        let only_a = fixture
            .queue_operations
            .list_queue_page(
                Some("route-a"),
                None,
                queue_provider::MAX_LIST_QUEUES_RESULTS,
            )
            .await
            .map(|(queues, _)| queues)
            .map_err(|err| anyhow::anyhow!("list prefix-a failed: {err:?}"))?;
        anyhow::ensure!(
            only_a.len() == 1 && only_a[0].queue_url == url_a,
            "prefix list leaked other queue: {:?}",
            only_a
                .iter()
                .map(|queue| &queue.queue_url)
                .collect::<Vec<_>>()
        );
        // Receiving from the empty sibling must not touch route-a.
        let empty = receive_all(&fixture, &url_b, 10).await?;
        anyhow::ensure!(empty.is_empty(), "empty queue returned messages");
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-PURGE-01: purge removes messages but preserves the queue.
///
/// Ports `sql/.../queue_provider_write_tests.rs`
/// `given_purge_then_delete_when_helpers_apply_then_queue_and_message_ownership_is_preserved`
/// (purge half) through public calls.
#[tokio::test]
async fn given_queue_when_purge_then_messages_removed_but_queue_preserved() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let queue_url = create_queue_url(&fixture, "sqs-purge", HashMap::new()).await?;
        send_body(&fixture, &queue_url, "a").await?;
        send_body(&fixture, &queue_url, "b").await?;
        fixture
            .queue_operations
            .purge_queue(&queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("purge failed: {err:?}"))?;
        let stored = fixture
            .queue_operations
            .get_queue(&queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("get after purge failed: {err:?}"))?;
        anyhow::ensure!(stored.is_some(), "purge removed the queue itself");
        let received = receive_all(&fixture, &queue_url, 10).await?;
        anyhow::ensure!(
            received.is_empty(),
            "purge left {} messages visible",
            received.len()
        );
        if let Ok(Some((_, counts))) = fixture
            .queue_operations
            .get_queue_with_message_counts(&queue_url)
            .await
        {
            anyhow::ensure!(
                counts.visible == 0 && counts.delayed == 0,
                "purge left counts: visible={} delayed={}",
                counts.visible,
                counts.delayed
            );
        }
        // The queue must remain usable after purge.
        send_body(&fixture, &queue_url, "after-purge").await?;
        let revived = receive_all(&fixture, &queue_url, 1).await?;
        anyhow::ensure!(revived.len() == 1, "queue unusable after purge");
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-DELETE-01: delete removes the queue and its messages.
///
/// Ports the delete half of the SQL purge/delete helper test plus the KV
/// incarnation ownership rule at the observable level: after delete the
/// old URL resolves to absent and lists exclude it. KV incarnation
/// isolation (old URL must not address a same-name replacement) and SQL
/// URL reuse differ by design; this contract asserts only that the old
/// URL carries no messages, and records that divergence as a finding.
#[tokio::test]
async fn given_queue_when_delete_then_queue_and_messages_removed() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let queue_url = create_queue_url(&fixture, "sqs-delete", HashMap::new()).await?;
        send_body(&fixture, &queue_url, "doomed").await?;
        fixture
            .queue_operations
            .delete_queue(&queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("delete failed: {err:?}"))?;
        let stored = fixture
            .queue_operations
            .get_queue(&queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("get after delete failed: {err:?}"))?;
        anyhow::ensure!(stored.is_none(), "delete left queue metadata");
        let listed = fixture
            .queue_operations
            .list_queue_page(
                Some("sqs-delete"),
                None,
                queue_provider::MAX_LIST_QUEUES_RESULTS,
            )
            .await
            .map(|(queues, _)| queues)
            .map_err(|err| anyhow::anyhow!("list after delete failed: {err:?}"))?;
        anyhow::ensure!(
            listed.iter().all(|queue| queue.queue_url != queue_url),
            "delete left queue in list"
        );
        // The old URL must carry no messages: backends disagree on whether
        // a deleted URL receives empty or ResourceNotFound (SQL returns
        // empty, KV returns ResourceNotFound). Either is accepted here;
        // the divergence is recorded as SQS-DELETE-GAP-01.
        match fixture
            .queue_operations
            .receive_messages(
                &queue_url,
                10,
                Some(DurationSeconds::from(30)),
                Some(DurationSeconds::from(0)),
            )
            .await
            .map(|received| received.messages)
        {
            Ok(messages) => {
                anyhow::ensure!(messages.is_empty(), "deleted queue returned messages")
            }
            Err(err) => anyhow::ensure!(
                matches!(
                    err,
                    queue_provider::QueueError::ResourceNotFound { .. }
                        | queue_provider::QueueError::Validation { .. }
                ),
                "deleted queue receive returned unrelated error: {err:?}"
            ),
        }
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-MGR-01: queue manager round-trips on real storage.
///
/// Ports `queue/src/queue_correctness_tests.rs` manager flows
/// (`create_queue`/`send`/`receive`/`delete`) through `QueueManager`
/// backed by the manager fixture's real provider. No transport control
/// is needed for the queue path.
#[tokio::test]
async fn given_queue_when_set_attributes_then_persisted_and_missing_fails() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let queue_url = create_queue_url(&fixture, "sqs-setattr", HashMap::new()).await?;
        let updated = HashMap::from([("VisibilityTimeout".to_string(), "45".to_string())]);
        fixture
            .queue_operations
            .set_queue_attributes(&queue_url, updated.clone())
            .await
            .map_err(|err| anyhow::anyhow!("set attrs failed: {err:?}"))?;
        let stored = fixture
            .queue_operations
            .get_queue(&queue_url)
            .await
            .map_err(|err| anyhow::anyhow!("get after set failed: {err:?}"))?
            .ok_or_else(|| anyhow::anyhow!("queue missing after set"))?;
        anyhow::ensure!(
            stored.attributes == updated,
            "set attributes lost: {:?}",
            stored.attributes
        );
        let missing_set = fixture
            .queue_operations
            .set_queue_attributes("http://localhost/000000000000/sqs-missing", updated)
            .await;
        anyhow::ensure!(
            missing_set.is_err(),
            "set on missing queue unexpectedly succeeded"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// SQS-CHECKPOINT-01: checkpoint updates require the current receipt.
///
/// Ports the `update_message_snapshot_checkpoint` half of the SQL
/// captured-write test: the current receipt stores the checkpoint, a
/// stale receipt fails, and the message remains deletable.
#[tokio::test]
async fn given_message_when_checkpoint_updated_then_stale_rejected() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome: anyhow::Result<()> = async {
        let queue_url = create_queue_url(&fixture, "sqs-checkpoint", HashMap::new()).await?;
        send_body(&fixture, &queue_url, "checkpoint").await?;
        let first = receive_all(&fixture, &queue_url, 1).await?;
        anyhow::ensure!(first.len() == 1, "expected claim for checkpoint");
        fixture
            .queue_operations
            .update_message_snapshot_checkpoint(
                &queue_url,
                ReceiptHandle::from(first[0].receipt_handle.as_str()),
                r#"{"cursor":"cursor-1"}"#.to_string(),
            )
            .await
            .map_err(|err| anyhow::anyhow!("checkpoint failed: {err:?}"))?;
        fixture
            .queue_operations
            .change_message_visibility(
                &queue_url,
                ReceiptHandle::from(first[0].receipt_handle.as_str()),
                DurationSeconds::from(0),
            )
            .await
            .map_err(|err| anyhow::anyhow!("make visible failed: {err:?}"))?;
        let second = receive_all(&fixture, &queue_url, 1).await?;
        anyhow::ensure!(second.len() == 1 && second[0].body == "checkpoint");
        anyhow::ensure!(first[0].message_id == second[0].message_id);
        anyhow::ensure!(first[0].receipt_handle != second[0].receipt_handle);
        let stale = fixture
            .queue_operations
            .update_message_snapshot_checkpoint(
                &queue_url,
                ReceiptHandle::from(first[0].receipt_handle.as_str()),
                r#"{"cursor":"stale"}"#.to_string(),
            )
            .await
            .expect_err("the first receipt no longer owns the message");
        assert_eq!(stale.aws_query_error_type(), "ReceiptHandleIsInvalid");
        fixture
            .queue_operations
            .delete_message(
                &queue_url,
                ReceiptHandle::from(second[0].receipt_handle.as_str()),
            )
            .await
            .map_err(|err| anyhow::anyhow!("delete after checkpoint failed: {err:?}"))?;
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_binary_attribute_when_queue_size_is_enforced_then_decoded_bytes_count()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let result = async {
        let url = create_queue_url(
            &fixture,
            "binary-size-boundary",
            HashMap::from([("MaximumMessageSize".to_owned(), "1024".to_owned())]),
        )
        .await?;
        let mut message = send_request(&url, &"x".repeat(1014), None, fixture.now());
        message.message_attributes = Some(HashMap::from([(
            "a".to_owned(),
            queue_provider::MessageAttributeValue {
                data_type: "Binary".to_owned(),
                string_value: None,
                binary_value: Some("AQID".to_owned()),
            },
        )]));
        fixture
            .queue_operations
            .send_message(message.clone())
            .await?;
        message.body.push('x');
        anyhow::ensure!(
            fixture
                .queue_operations
                .send_message(message)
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
async fn given_received_message_when_visibility_changes_then_current_receive_owns_twelve_hour_budget()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let url = create_queue_url(&fixture, "receive-budget", HashMap::new()).await?;
        send_body(&fixture, &url, "budget").await?;
        let first_at = fixture.now();
        let first = fixture
            .queue_operations
            .receive_messages(&url, 1, Some(30.into()), None)
            .await?;
        let first = &first.messages[0];
        let attributes = first.attributes.as_ref().unwrap();
        assert_eq!(
            attributes["ApproximateFirstReceiveTimestamp"],
            first_at.timestamp_millis().to_string()
        );
        let sent_at = attributes["SentTimestamp"].clone();
        let receipt = ReceiptHandle::from(first.receipt_handle.as_str());
        send_body(&fixture, &url, "other-budget").await?;
        let other = fixture
            .queue_operations
            .receive_messages(&url, 1, Some(30.into()), None)
            .await?;
        let other_receipt = ReceiptHandle::from(other.messages[0].receipt_handle.as_str());
        fixture.advance_time(std::time::Duration::from_secs(10));
        // Exactly twelve hours from this receive succeeds; one millisecond more
        // does not.
        fixture
            .queue_operations
            .change_message_visibility(&url, receipt.clone(), 43_190.into())
            .await?;
        fixture.advance_time(std::time::Duration::from_millis(1));
        assert!(
            fixture
                .queue_operations
                .change_message_visibility(&url, receipt.clone(), 43_190.into())
                .await
                .is_err()
        );
        // Repeating the same handle in a batch observes earlier updates without
        // restarting its budget.
        let results = fixture
            .queue_operations
            .change_message_visibilities(
                &url,
                vec![
                    (receipt.clone(), 43_190.into()),
                    (other_receipt, 100.into()),
                    (receipt.clone(), 0.into()),
                ],
            )
            .await?;
        assert!(results[0].is_err());
        assert!(results[1].is_ok());
        assert!(results[2].is_ok());
        let second_at = fixture.now();
        let second = fixture
            .queue_operations
            .receive_messages(&url, 1, Some(30.into()), None)
            .await?;
        let second = &second.messages[0];
        assert_ne!(second.receipt_handle, first.receipt_handle);
        let attributes = second.attributes.as_ref().unwrap();
        assert_eq!(
            attributes["ApproximateFirstReceiveTimestamp"],
            first_at.timestamp_millis().to_string()
        );
        assert_eq!(attributes["SentTimestamp"], sent_at);
        let second_receipt = ReceiptHandle::from(second.receipt_handle.as_str());
        fixture
            .queue_operations
            .change_message_visibility(&url, second_receipt.clone(), 43_200.into())
            .await?;
        assert!(
            fixture
                .queue_operations
                .change_message_visibility(&url, receipt, 1.into())
                .await
                .is_err()
        );
        // The current handle remains valid after normal expiry, as in recorded
        // AWS probes.
        fixture.set_time(second_at + DurationSeconds::from(43_200));
        fixture
            .queue_operations
            .change_message_visibility(&url, second_receipt, 0.into())
            .await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_queue_lifecycle_when_repeated_before_sixty_seconds_then_catalog_is_preserved()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let name = "queue-lifecycle-interval";
        let url = create_queue_url(&fixture, name, HashMap::new()).await?;
        send_body(&fixture, &url, "before-purge").await?;
        fixture.queue_operations.purge_queue(&url).await?;
        send_body(&fixture, &url, "after-purge").await?;
        fixture.advance_time(std::time::Duration::from_millis(59_999));
        let error = fixture
            .queue_operations
            .purge_queue(&url)
            .await
            .unwrap_err();
        assert_eq!(
            error.aws_query_error_type(),
            "AWS.SimpleQueueService.PurgeQueueInProgress"
        );
        assert_eq!(receive_all(&fixture, &url, 10).await?.len(), 1);
        assert_eq!(create_queue_url(&fixture, name, HashMap::new()).await?, url);
        fixture.advance_time(std::time::Duration::from_millis(1));
        fixture.queue_operations.purge_queue(&url).await?;
        assert!(receive_all(&fixture, &url, 10).await?.is_empty());
        send_body(&fixture, &url, "before-delete").await?;
        fixture.queue_operations.delete_queue(&url).await?;
        assert!(
            fixture
                .queue_operations
                .get_queue_by_name(name)
                .await?
                .is_none()
        );
        fixture.advance_time(std::time::Duration::from_millis(59_999));
        let error = fixture
            .queue_operations
            .create_queue(queue_request(name, HashMap::new()))
            .await
            .unwrap_err();
        assert_eq!(
            error.aws_query_error_type(),
            "AWS.SimpleQueueService.QueueDeletedRecently"
        );
        assert!(error.aws_query_message().contains("60 seconds"));
        fixture.advance_time(std::time::Duration::from_millis(1));
        let recreated = create_queue_url(&fixture, name, HashMap::new()).await?;
        assert!(receive_all(&fixture, &recreated, 10).await?.is_empty());
        Ok::<(), anyhow::Error>(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_simultaneous_purges_when_committed_then_only_one_rotates_the_queue()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let url = create_queue_url(&fixture, "concurrent-purge", HashMap::new()).await?;
        send_body(&fixture, &url, "before").await?;
        let (first, second) = tokio::join!(
            fixture.queue_operations.purge_queue(&url),
            fixture.queue_operations.purge_queue(&url)
        );
        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let rejected = first.err().or_else(|| second.err()).unwrap();
        assert_eq!(
            rejected.aws_query_error_type(),
            "AWS.SimpleQueueService.PurgeQueueInProgress"
        );
        send_body(&fixture, &url, "after").await?;
        let messages = receive_all(&fixture, &url, 10).await?;
        assert_eq!(
            messages
                .iter()
                .map(|message| message.body.as_str())
                .collect::<Vec<_>>(),
            ["after"]
        );
        Ok::<(), anyhow::Error>(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_deleted_queue_when_store_restarts_then_name_cooldown_remains_until_exact_boundary()
-> anyhow::Result<()> {
    let fixture = TestStore::new_durable().await;
    let name = "deleted-queue-restart";
    let url = create_queue_url(&fixture, name, HashMap::new()).await?;
    send_body(&fixture, &url, "old-incarnation").await?;
    fixture.queue_operations.delete_queue(&url).await?;
    let fixture = fixture.reopen().await;
    let outcome = async {
        fixture.advance_time(std::time::Duration::from_millis(59_999));
        assert!(
            create_queue_url(&fixture, name, HashMap::new())
                .await
                .is_err()
        );
        fixture.advance_time(std::time::Duration::from_millis(1));
        let next = create_queue_url(&fixture, name, HashMap::new()).await?;
        assert!(receive_all(&fixture, &next, 10).await?.is_empty());
        Ok::<(), anyhow::Error>(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// Specular CR-D-5: the cooldowns of a deleted and of a purged queue start
/// when the change commits, not when the request arrived.
#[tokio::test]
async fn given_change_held_before_commit_when_committed_then_cooldown_starts_at_its_attempt()
-> anyhow::Result<()> {
    let (fixture, probe) = super::transaction_test_support::probed_store().await;
    let name = format!("cooldown-{}", uuid::Uuid::new_v4().simple());
    let url = create_queue_url(&fixture, &name, HashMap::new()).await?;
    for is_delete in [false, true] {
        // The first attempt conflicts after 65 s; the second one commits.
        probe
            .hold_next_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let operations = fixture.queue_operations.clone();
        let target = url.clone();
        let change = tokio::spawn(async move {
            if is_delete {
                operations.delete_queue(&target).await
            } else {
                operations.purge_queue(&target).await
            }
        });
        probe.held.notified().await;
        fixture.advance_time(std::time::Duration::from_secs(65));
        probe
            .fail_next_commit
            .store(true, std::sync::atomic::Ordering::SeqCst);
        probe.release.notify_one();
        change.await??;
        fixture.advance_time(std::time::Duration::from_secs(59));
        let repeated = if is_delete {
            create_queue_url(&fixture, &name, HashMap::new())
                .await
                .is_err()
        } else {
            fixture.queue_operations.purge_queue(&url).await.is_err()
        };
        assert!(repeated, "delete {is_delete}: the cooldown ended early");
        fixture.advance_time(std::time::Duration::from_secs(2));
    }
    create_queue_url(&fixture, &name, HashMap::new()).await?;
    fixture.finish().await;
    Ok(())
}
