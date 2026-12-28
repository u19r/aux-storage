use queue_provider::{Queue, QueueOperations as _, SendMessageRequest, queue_message_for_send};

#[tokio::test]
async fn given_saved_cleanup_before_retention_increase_when_applied_then_only_expired_resident_is_deleted()
 {
    let directory = tempfile::tempdir().unwrap();
    let driver = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().join("retention"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(driver, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    use std::num::NonZeroU32;

    use queue_provider::{
        QueueAttempt as _, QueueCleanupInput, QueueCleanupSelection, QueuePort as _,
    };
    use storage_types::{AttemptMode, AttemptPlan, Clock as _, DeadlineClass, SystemClock};
    let now = SystemClock.now();
    let url = store
        .create_queue(Queue {
            queue_name: "captured-cleanup".to_owned(),
            queue_url: "http://localhost/queue/captured-cleanup".to_owned(),
            attributes: std::collections::HashMap::from([(
                "MessageRetentionPeriod".to_owned(),
                "60".to_owned(),
            )]),
            created_at: now,
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;
    let old_id = store
        .send_message(queue_message_for_send(
            SendMessageRequest {
                queue_url: url.clone(),
                message_body: "expired-resident".to_owned(),
                ..Default::default()
            },
            now - 60_000,
        ))
        .await
        .unwrap();
    let capture_url = url.clone();
    let selection = store
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::BackgroundPage).start(
                storage_types::AttemptDeadlineSource::attempt_deadlines(&store),
            ),
            move |attempt| {
                Box::pin(async move {
                    let record = attempt
                        .read_queue_by_name(
                            "captured-cleanup",
                            storage_types::ReadProtection::Conflict,
                        )
                        .await?
                        .unwrap();
                    QueueCleanupSelection::capture(
                        attempt,
                        QueueCleanupInput {
                            queue_url: capture_url,
                            incarnation: record.incarnation,
                            captured_at: now,
                            exclusive_start: None,
                            limit: NonZeroU32::new(100).unwrap(),
                        },
                    )
                    .await
                })
            },
        )
        .await
        .unwrap();
    let saved = storage_types::storage_serde::to_bytes(&selection).unwrap();
    store
        .set_queue_attributes(
            &url,
            std::collections::HashMap::from([(
                "MessageRetentionPeriod".to_owned(),
                "600".to_owned(),
            )]),
        )
        .await
        .unwrap();
    let new_id = store
        .send_message(queue_message_for_send(
            SendMessageRequest {
                queue_url: url.clone(),
                message_body: "new-resident".to_owned(),
                ..Default::default()
            },
            now,
        ))
        .await
        .unwrap();
    let selection: QueueCleanupSelection =
        storage_types::storage_serde::from_bytes(&saved).unwrap();
    store
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::BackgroundPage).start(
                storage_types::AttemptDeadlineSource::attempt_deadlines(&store),
            ),
            move |attempt| {
                Box::pin(async move {
                    selection.apply(attempt, now).await?;
                    let record = attempt
                        .read_queue_by_name(
                            "captured-cleanup",
                            storage_types::ReadProtection::Conflict,
                        )
                        .await?
                        .unwrap();
                    let rows = attempt
                        .read_message_states_by_id(record.incarnation, vec![old_id, new_id])
                        .await?;
                    let mut rows = rows.into_iter();
                    assert!(rows.next().unwrap().is_none());
                    assert!(rows.next().unwrap().is_some());
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
}
