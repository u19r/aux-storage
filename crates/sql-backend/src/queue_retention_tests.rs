use queue_provider::{Queue, QueueOperations as _, SendMessageRequest, queue_message_for_send};

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn given_saved_cleanup_before_retention_increase_when_applied_then_only_expired_resident_is_deleted()
 {
    let directory = tempfile::tempdir().unwrap();
    let driver = crate::sqlite::SqliteBackend::initialize(
        directory
            .path()
            .join("retention.db")
            .to_string_lossy()
            .into_owned(),
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store =
        crate::SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::ONE, true)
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

#[cfg(all(feature = "postgres", feature = "test-support"))]
#[tokio::test]
#[ignore = "requires TEST_POSTGRES_DSN"]
async fn given_saved_cleanup_when_selected_state_is_busy_then_retry_preserves_the_command()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use queue_provider::{
        QueueAttempt as _, QueueCleanupInput, QueueCleanupSelection, QueuePort as _,
    };
    use storage_types::{
        AttemptDeadlineSource as _, AttemptMode, AttemptPlan, Clock as _, DeadlineClass,
        SystemClock,
    };
    let dsn = std::env::var("TEST_POSTGRES_DSN")?;
    let (dsn, schema) = crate::postgres::test_schema::isolated_test_dsn(&dsn, "saved_cleanup");
    crate::postgres::test_schema::create_test_schema(&dsn, &schema).await?;
    let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await?;
    let connection = tokio::spawn(connection);
    let result = async {
        let driver = crate::postgres::PostgresBackend::initialize(
            &dsn,
            2,
            false,
            storage_types::AttemptDeadlines::default(),
        )
        .await?;
        let store = crate::SqlStore::initialize_schema(
            driver,
            storage_types::InitialStreamLineages::ONE,
            true,
        )
        .await?;
        let now = SystemClock.now();
        let url = store
            .create_queue(Queue {
                queue_name: "busy-selection".into(),
                queue_url: "http://localhost/queue/busy-selection".into(),
                attributes: std::collections::HashMap::from([(
                    "MessageRetentionPeriod".into(),
                    "60".into(),
                )]),
                created_at: now,
                ..Default::default()
            })
            .await?
            .queue_url;
        store
            .send_message(queue_message_for_send(
                SendMessageRequest {
                    queue_url: url.clone(),
                    message_body: "old".into(),
                    ..Default::default()
                },
                now - 60_000,
            ))
            .await?;
        let lock = client.transaction().await?;
        lock.query_one("SELECT 1 FROM sys_queue_messages FOR UPDATE", &[])
            .await?;
        let attempt = || {
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::BackgroundPage)
                .start(store.attempt_deadlines())
        };
        let selection = store
            .with_attempt(attempt(), move |tx| {
                Box::pin(async move {
                    let queue = tx
                        .read_queue_by_name(
                            "busy-selection",
                            storage_types::ReadProtection::Conflict,
                        )
                        .await?
                        .unwrap();
                    QueueCleanupSelection::capture(
                        tx,
                        QueueCleanupInput {
                            queue_url: url,
                            incarnation: queue.incarnation,
                            captured_at: now,
                            exclusive_start: None,
                            limit: std::num::NonZeroU32::new(10).unwrap(),
                        },
                    )
                    .await
                })
            })
            .await?;
        let first = selection.clone();
        let err = store
            .with_attempt(attempt(), move |tx| {
                Box::pin(async move { first.apply(tx, now).await })
            })
            .await
            .unwrap_err();
        if !matches!(
            err.attempt_failure(),
            Some(storage_types::AttemptFailure::Conflict(
                storage_types::ConflictCause::Logical("selected queue message is busy")
            ))
        ) {
            return Err(format!("saved cleanup returned {err}").into());
        }
        if lock
            .query_one("SELECT count(*) FROM sys_queue_messages", &[])
            .await?
            .get::<_, i64>(0)
            != 1
        {
            return Err("busy selection was deleted".into());
        }
        lock.commit().await?;
        store
            .with_attempt(attempt(), move |tx| {
                Box::pin(async move { selection.apply(tx, now).await })
            })
            .await?;
        if client
            .query_one("SELECT count(*) FROM sys_queue_messages", &[])
            .await?
            .get::<_, i64>(0)
            != 0
        {
            return Err("saved cleanup did not delete the released state".into());
        }
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    }
    .await;
    client
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await?;
    drop(client);
    connection.await??;
    result
}
