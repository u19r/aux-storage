use queue_provider::{MESSAGE_ID_LEN, MessageId, QueueIncarnation};
use storage_types::ErrorClass;

use super::queue_message::*;

#[test]
fn given_repeated_message_key_when_rejected_then_internal_not_conflict() {
    let incarnation = QueueIncarnation::new();
    let id = MessageId::from_bytes([7; MESSAGE_ID_LEN]);
    let error = reject_repeated(&[(incarnation, id), (incarnation, id)], |identity| {
        *identity
    })
    .unwrap_err();
    assert_eq!(error.class(), ErrorClass::Internal);
    assert_eq!(error.attempt_kind(), None);
}

#[cfg(feature = "rocksdb")]
struct At(storage_types::TimestampMillis);

#[cfg(feature = "rocksdb")]
impl storage_types::Clock for At {
    fn now(&self) -> storage_types::TimestampMillis {
        self.0
    }
}

/// Specular MC-8: a message that another node with a faster clock sent is not
/// due yet here. It uses the budget of later messages, not that of due ones.
#[cfg(feature = "rocksdb")]
#[tokio::test]
async fn given_ready_and_scheduled_messages_when_counted_then_each_region_keeps_its_bound() {
    use std::{num::NonZeroU32, sync::Arc};

    use queue_provider::{QueueOperations as _, SendMessageRequest, queue_message_for_send};

    let root = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        root.path().join("store"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let now = storage_types::TimestampMillis::now();
    let store = crate::KvStore::initialize_format_with_clock(
        backend,
        storage_types::InitialStreamLineages::ONE,
        Arc::new(At(now)),
    )
    .await
    .unwrap();
    let queue_url = store
        .create_queue(queue_provider::Queue {
            queue_name: "count".to_owned(),
            queue_url: "http://localhost/queue/count".to_owned(),
            created_at: now,
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;
    for (marker, sent_at) in [(0x20, now), (0x10, now + 400)] {
        let mut message = queue_message_for_send(
            SendMessageRequest {
                queue_url: queue_url.clone(),
                message_body: marker.to_string(),
                ..Default::default()
            },
            sent_at,
        );
        message.message_id = MessageId::from_bytes([marker; MESSAGE_ID_LEN]);
        store.send_message(message).await.unwrap();
    }
    let (_, counts) = queue_provider::get_queue_with_bounded_counts(
        &store,
        &queue_url,
        NonZeroU32::new(1).unwrap(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (counts.visible, counts.not_visible, counts.delayed),
        (1, 0, 1)
    );

    // Scheduled messages on either side of the cutoff must retain their own
    // budgets even if the first page ends inside the first scheduled range.
    for marker in 1..=8 {
        let mut message = queue_message_for_send(
            SendMessageRequest {
                queue_url: queue_url.clone(),
                message_body: marker.to_string(),
                delay_seconds: Some(1),
                ..Default::default()
            },
            if marker <= 4 { now - 1_000 } else { now },
        );
        message.message_id = MessageId::from_bytes([marker; MESSAGE_ID_LEN]);
        store.send_message(message).await.unwrap();
    }
    for (limit, expected) in [(2, 2), (3, 3), (4, 4), (16, 5), (20, 5)] {
        let (_, counts) = queue_provider::get_queue_with_bounded_counts(
            &store,
            &queue_url,
            NonZeroU32::new(limit).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (counts.visible, counts.not_visible, counts.delayed),
            (expected, 0, expected),
            "limit {limit}"
        );
    }

    // The grouped timer spans form a second run separated by other key kinds.
    for marker in 9..=12 {
        let mut message = queue_message_for_send(
            SendMessageRequest {
                queue_url: queue_url.clone(),
                message_body: marker.to_string(),
                delay_seconds: Some(1),
                message_group_id: Some(
                    queue_provider::MessageGroupId::try_from("group".to_owned()).unwrap(),
                ),
                ..Default::default()
            },
            if marker <= 10 { now - 1_000 } else { now },
        );
        message.message_id = MessageId::from_bytes([marker; MESSAGE_ID_LEN]);
        store.send_message(message).await.unwrap();
    }
    for (limit, expected) in [(3, 3), (4, 4), (6, 6), (40, 7)] {
        let (_, counts) = queue_provider::get_queue_with_bounded_counts(
            &store,
            &queue_url,
            NonZeroU32::new(limit).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (counts.visible, counts.not_visible, counts.delayed),
            (expected, 0, expected),
            "grouped limit {limit}"
        );
    }
}
