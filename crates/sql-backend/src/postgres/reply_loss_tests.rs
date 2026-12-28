//! A native TCP forwarding fixture loses selected replies after forwarding the
//! actual command. Independent native reads still establish its durable result.
use std::time::Duration;

use storage_types::{AttemptDeadline, AttemptDurability, DeadlineClass, StorageError};

use super::{
    driver::{PostgresBackend, PostgresTransaction},
    pool::{Manager, Pool},
    test_support::NativeFixture,
};
use crate::{SqlAttempt, SqlStatement, write_batch::WriteShape as _};

async fn open_reply_loss_pool(
    schema: &str,
    command: &'static [u8],
) -> (Pool, super::reply_loss::ReplyLossForwarder) {
    let dsn = std::env::var("TEST_POSTGRES_DSN").unwrap();
    let upstream: tokio_postgres::Config = dsn.parse().unwrap();
    let forwarder = super::reply_loss::ReplyLossForwarder::bind(&dsn, command).await;
    let port = forwarder.port;
    let mut config = tokio_postgres::Config::new();
    config
        .host("127.0.0.1")
        .port(port)
        .user(upstream.get_user().unwrap())
        .dbname(upstream.get_dbname().unwrap())
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .options(format!("-csearch_path={schema}"));
    if let Some(password) = upstream.get_password() {
        config.password(password);
    }
    let pool = Pool::builder(
        Manager::try_new(
            config,
            tokio_postgres::NoTls,
            storage_types::AttemptDeadlines::default(),
        )
        .unwrap(),
    )
    .max_size(1)
    .build()
    .unwrap();
    drop(pool.get().await.unwrap());
    forwarder.arm();
    (pool, forwarder)
}

#[derive(Clone, Copy)]
enum Settlement {
    Commit,
    BatchCommit,
    Rollback,
}

async fn check_lost_reply(settlement: Settlement) {
    let fixture = NativeFixture::open().await;
    let commit = !matches!(settlement, Settlement::Rollback);
    if matches!(settlement, Settlement::BatchCommit) {
        fixture
            .admin
            .batch_execute(&format!(
                "ALTER TABLE {0}.native_commit_probe ADD PRIMARY KEY (value), ADD COLUMN payload \
                 bigint NOT NULL; CREATE TABLE {0}.sys_system_stream_scope (slot bigint NOT NULL)",
                fixture.schema
            ))
            .await
            .unwrap();
    }
    let command: &'static [u8] = if commit { b"COMMIT\0" } else { b"ROLLBACK\0" };
    let (pool, forwarder) = open_reply_loss_pool(&fixture.schema, command).await;
    let client = pool.get().await.unwrap();
    let stopped = client.observe_cleanup();
    drop(client);
    let clock = std::sync::Arc::new(crate::test_support::ManualClock::default());
    let deadline = AttemptDeadline {
        class: DeadlineClass::Write,
        expires_at: tokio::time::Instant::now() + Duration::from_secs(30),
        commit_grace: Duration::from_secs(2),
    };
    let task = tokio::spawn(PostgresBackend::run_attempt(
        pool.clone(),
        std::sync::Arc::new(storage_common::native_attempt_lifecycle::AttemptLifecycle::new()),
        (PostgresTransaction::Serializable, None),
        AttemptDurability::Durable,
        (deadline, clock.clone()),
        None,
        move |attempt| {
            Box::pin(async move {
                if matches!(settlement, Settlement::BatchCommit) {
                    let counted = crate::write_batch::UpsertShape::try_new(
                        vec!["value".into(), "payload".into()],
                        vec![false, false],
                        vec!["value".into()],
                    )?
                    .render_counted(
                        crate::SqlEngine::Postgres,
                        "native_commit_probe",
                        vec![vec![
                            crate::SqlValue::Integer(1),
                            crate::SqlValue::Integer(7),
                        ]],
                    )?;
                    attempt
                        .finish_write_batch(
                            vec![counted],
                            std::num::NonZeroUsize::new(4096).unwrap(),
                        )
                        .await?
                        .map_err(|_| StorageError::internal("unexpected counted failure"))?;
                } else {
                    attempt
                        .execute(SqlStatement::new(
                            "INSERT INTO native_commit_probe VALUES (1)",
                            vec![],
                        ))
                        .await?;
                }
                if commit {
                    Ok(())
                } else {
                    Err(StorageError::internal("request abort after native write"))
                }
            })
        },
    ));
    // Advancing the clock on receipt of the client command could close the
    // socket before PostgreSQL finished the write. Wait for the server's
    // answer.
    forwarder.wait_for_lost_reply().await;
    assert_eq!(fixture.count_records().await, i64::from(commit));
    tokio::time::pause();
    clock.pass(deadline.expires_at).await;
    if commit {
        tokio::time::timeout(Duration::from_secs(10), async {
            while clock.sleeps() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("grace timer started");
        clock.pass(deadline.settle_by()).await;
    }
    let result = task.await.unwrap();
    tokio::time::resume();
    let error = result.err().unwrap();
    assert_eq!(error.is_commit_unknown(), commit, "{error:?}");
    if !commit {
        assert!(
            error
                .attempt_kind()
                .is_some_and(storage_types::AttemptKind::is_unavailable),
            "{error:?}"
        );
    }
    assert_eq!(
        clock.sleeps(),
        1 + usize::from(commit),
        "a grace timer only after a sent COMMIT"
    );
    assert_eq!(
        forwarder.forwarded_count(),
        1,
        "no second settlement command"
    );
    assert!(*stopped.borrow(), "response follows actual socket cleanup");
    assert_eq!(pool.status().size, 0);
    tokio::time::timeout(Duration::from_secs(10), forwarder.close())
        .await
        .unwrap();
    assert_eq!(fixture.count_records().await, i64::from(commit));
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires TEST_POSTGRES_DSN"]
async fn given_submitted_commit_with_lost_reply_when_grace_expires_then_unknown_and_one_durable_write()
 {
    check_lost_reply(Settlement::Commit).await;
}

#[tokio::test]
#[ignore = "requires TEST_POSTGRES_DSN"]
async fn given_submitted_rollback_with_lost_reply_when_deadline_expires_then_known_abort_without_second_abort()
 {
    check_lost_reply(Settlement::Rollback).await;
}

/// The pipelined COMMIT of `finish_write_batch` is a simple query like the
/// separate COMMIT, so the forwarder loses its reply the same way. The sent
/// COMMIT makes the lost answer unknown, and the write is durable.
#[tokio::test]
#[ignore = "requires TEST_POSTGRES_DSN"]
async fn given_pipelined_batch_commit_with_lost_reply_when_grace_expires_then_unknown_and_one_durable_write()
 {
    check_lost_reply(Settlement::BatchCommit).await;
}
