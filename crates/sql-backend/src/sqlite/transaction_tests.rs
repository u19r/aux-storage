use storage_types::{AttemptPlan, DeadlineClass};

use crate::{AttemptMode, SqlAttempt as _, SqlBackend as _, SqlStatement};

#[tokio::test]
async fn given_memory_backend_when_write_is_followed_by_read_then_both_use_the_same_database() {
    use crate::{ReadProtection, SqlAttempt as _, SqlBackend as _, SqlStatement};
    let backend = super::driver::SqliteBackend::initialize(
        ":memory:",
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new(
                            "CREATE TABLE proof (id INTEGER PRIMARY KEY)",
                            vec![],
                        ))
                        .await?;
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                        .await?;
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    let page = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::PointRead)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .query(
                            SqlStatement::new("SELECT id FROM proof", vec![]),
                            ReadProtection::Snapshot,
                            std::num::NonZeroUsize::new(1024).unwrap(),
                        )
                        .await
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 1);
}

async fn open_backend() -> super::driver::SqliteBackend {
    let backend = super::driver::SqliteBackend::initialize(
        ":memory:",
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new(
                            "CREATE TABLE proof (id INTEGER PRIMARY KEY)",
                            vec![],
                        ))
                        .await?;
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    backend
}

async fn count_rows(backend: &super::driver::SqliteBackend) -> usize {
    backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::PointRead)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    let page = attempt
                        .query(
                            SqlStatement::new("SELECT id FROM proof", vec![]),
                            crate::ReadProtection::Snapshot,
                            std::num::NonZeroUsize::new(1024).unwrap(),
                        )
                        .await?;
                    Ok(page.rows.len())
                })
            },
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn given_write_attempt_when_operation_fails_then_rows_are_rolled_back() {
    let backend = open_backend().await;
    let result: storage_types::StorageResult<()> = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                        .await?;
                    Err(storage_types::StorageError::internal("deliberate failure"))
                })
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(count_rows(&backend).await, 0);
}

#[tokio::test]
async fn given_write_attempt_when_operation_panics_then_rows_are_rolled_back() {
    let backend = open_backend().await;
    let result: storage_types::StorageResult<()> = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                        .await?;
                    panic!("deliberate failure");
                })
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(count_rows(&backend).await, 0);
}

#[tokio::test]
async fn given_external_await_when_worker_resumes_then_transaction_commits() {
    let backend = open_backend().await;
    backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                        .await?;
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (2)", vec![]))
                        .await?;
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(count_rows(&backend).await, 2);
}

// Foreign-key enforcement must be enabled before BEGIN; public schema callbacks
// already run inside an attempt. This configured native connection proves an
// actual COMMIT failure, which injected boundary failures do not exercise.
#[test]
fn given_failed_native_commit_when_attempt_settles_then_unknown_classification_survives() {
    let mut connection = rusqlite::Connection::open_in_memory().unwrap();
    connection
        .execute_batch(
            "PRAGMA foreign_keys = ON; CREATE TABLE parent (id INTEGER PRIMARY KEY); CREATE TABLE \
             child (id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
        )
        .unwrap();
    let (mut session, commands) = super::transaction::Session::open(AttemptMode::ReadWrite, None);
    let (result, _): (storage_types::StorageResult<()>, _) = super::transaction::execute_attempt(
        &mut connection,
        (
            AttemptMode::ReadWrite,
            storage_types::AttemptDeadlines::default().start(storage_types::DeadlineClass::Write),
        ),
        &opened_lifecycle(),
        std::pin::pin!(async move {
            let statement = SqlStatement::new("INSERT INTO child VALUES (1)", vec![]);
            let super::transaction::Reply::Count(result) = session
                .call(super::transaction::Statement::Execute(statement))
                .await
            else {
                panic!("expected an execute reply")
            };
            result.map(drop)
        }),
        &commands,
        &super::attempt::DurableWriteSlot::new(None),
        None,
    );
    assert!(
        result
            .as_ref()
            .err()
            .is_some_and(storage_types::StorageError::is_commit_unknown)
    );
    let rows: i64 = connection
        .query_row("SELECT count(*) FROM child", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 0);
}

#[cfg(feature = "fault-injection")]
struct ReadProgressGate {
    armed: std::sync::atomic::AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

#[cfg(feature = "fault-injection")]
impl crate::SqlFaultProbe for ReadProgressGate {
    fn fail(&self, _call: crate::SqlFaultCall<'_>) -> Option<storage_types::StorageError> {
        None
    }

    fn at_commit_boundary(
        &self,
        boundary: crate::SqlCommitBoundary,
        _mode: storage_types::AttemptMode,
    ) -> futures::future::BoxFuture<'_, storage_types::StorageResult<()>> {
        Box::pin(async move {
            if boundary == crate::SqlCommitBoundary::BeforeCommit
                && self.armed.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(())
        })
    }
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn given_pending_write_receipt_when_a_file_backed_reader_runs_then_it_progresses_without_uncommitted_data()
 {
    let path = std::env::temp_dir().join(format!(
        "sqlite-reader-progress-{}.db",
        uuid::Uuid::now_v7()
    ));
    let backend =
        super::driver::SqliteBackend::initialize(&path, storage_types::AttemptDeadlines::default())
            .await
            .unwrap();
    backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new(
                            "CREATE TABLE proof (id INTEGER PRIMARY KEY)",
                            vec![],
                        ))
                        .await?;
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    let gate = std::sync::Arc::new(ReadProgressGate {
        armed: std::sync::atomic::AtomicBool::new(true),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    let backend = std::sync::Arc::new(backend.with_fault_probe(gate.clone()));
    let writer_backend = backend.clone();
    let writer = tokio::spawn(async move {
        writer_backend
            .with_attempt(
                AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                    .start(writer_backend.attempt_deadlines()),
                |attempt| {
                    Box::pin(async move {
                        attempt
                            .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                            .await?;
                        Ok(())
                    })
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    let rows = tokio::time::timeout(std::time::Duration::from_secs(10), count_rows(&backend))
        .await
        .expect("the independent WAL reader must not wait for the writer receipt");
    assert_eq!(
        rows, 0,
        "uncommitted state stays private to the write attempt"
    );
    assert!(!writer.is_finished());
    gate.release.notify_one();
    writer
        .await
        .unwrap()
        .expect("write receives its real durable acknowledgment");
    assert_eq!(count_rows(&backend).await, 1);
    drop(backend);
    let reopened =
        super::driver::SqliteBackend::initialize(&path, storage_types::AttemptDeadlines::default())
            .await
            .unwrap();
    assert_eq!(count_rows(&reopened).await, 1);
    drop(reopened);
    std::fs::remove_file(path).unwrap();
}

fn opened_lifecycle() -> storage_common::native_attempt_lifecycle::AttemptLifecycle {
    let lifecycle = storage_common::native_attempt_lifecycle::AttemptLifecycle::new();
    assert!(lifecycle.open());
    lifecycle
}

#[test]
fn given_adjacent_repeated_queries_when_rebound_then_each_page_has_its_own_values() {
    use std::num::NonZeroUsize;

    use crate::{ReadProtection, SqlValue};

    let connection = rusqlite::Connection::open_in_memory().unwrap();
    let native = super::statements::NativeStatements::new(&connection, false, None);
    let select = |id: i64| {
        (
            SqlStatement::new(
                "SELECT ?1, ?2, ?3, ?4, ?5, ?6",
                vec![
                    SqlValue::Integer(id),
                    SqlValue::Text(id.to_string()),
                    SqlValue::Blob(id.to_be_bytes().to_vec()),
                    SqlValue::Boolean(id > 0),
                    SqlValue::Real(1.5),
                    SqlValue::Null,
                ],
            ),
            ReadProtection::Snapshot,
        )
    };
    let other = (
        SqlStatement::new("SELECT 10", vec![]),
        ReadProtection::Snapshot,
    );
    let pages = native
        .query_batch(
            vec![select(1), select(-2), other, select(3)],
            NonZeroUsize::new(1024).unwrap(),
        )
        .unwrap();
    assert_eq!(pages.len(), 4);
    for (page, expected) in pages.into_iter().zip([1_i64, -2, 10, 3]) {
        let cells = page
            .optional_row("unexpected extra row")
            .unwrap()
            .unwrap()
            .into_values();
        if expected == 10 {
            assert!(matches!(cells.as_slice(), [SqlValue::Integer(10)]));
            continue;
        }
        let [
            SqlValue::Integer(id),
            SqlValue::Text(text),
            SqlValue::Blob(blob),
            SqlValue::Integer(flag),
            SqlValue::Real(number),
            SqlValue::Null,
        ] = cells.as_slice()
        else {
            panic!("unexpected SQLite column types");
        };
        assert_eq!(*id, expected);
        assert_eq!(text, &expected.to_string());
        assert_eq!(blob.as_slice(), &expected.to_be_bytes());
        assert_eq!(*flag, i64::from(expected > 0));
        assert_eq!(number.to_bits(), 1.5_f64.to_bits());
    }
}

#[test]
fn given_reused_query_when_a_bind_is_missing_then_the_batch_fails() {
    use std::num::NonZeroUsize;

    use crate::{ReadProtection, SqlValue};

    let connection = rusqlite::Connection::open_in_memory().unwrap();
    let native = super::statements::NativeStatements::new(&connection, false, None);
    let select = |binds| {
        (
            SqlStatement::new("SELECT ?1", binds),
            ReadProtection::Snapshot,
        )
    };
    let result = native.query_batch(
        vec![select(vec![SqlValue::Integer(1)]), select(vec![])],
        NonZeroUsize::new(1024).unwrap(),
    );
    assert!(result.is_err());
}

#[tokio::test]
async fn given_a_cancelled_queued_statement_when_the_callback_returns_success_then_the_attempt_rolls_back()
 {
    let backend = open_backend().await;
    let result = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt
                        .execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![]))
                        .await?;
                    {
                        let mut pending =
                            std::pin::pin!(attempt.execute(SqlStatement::new(
                                "INSERT INTO proof VALUES (2)",
                                vec![],
                            )));
                        assert!(futures::poll!(pending.as_mut()).is_pending());
                    }
                    assert!(attempt.require_settlement().is_err());
                    Ok(())
                })
            },
        )
        .await;
    assert!(result.is_err());
    assert_eq!(count_rows(&backend).await, 0);
}

#[tokio::test]
async fn given_a_nested_statement_future_when_the_worker_answers_then_the_inner_waiter_wakes() {
    use futures::{StreamExt as _, stream::FuturesUnordered};

    let backend = open_backend().await;
    let affected = backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    let mut pending = FuturesUnordered::new();
                    pending.push(
                        attempt.execute(SqlStatement::new("INSERT INTO proof VALUES (1)", vec![])),
                    );
                    pending.next().await.unwrap()
                })
            },
        )
        .await
        .unwrap();
    assert_eq!(affected, 1);
    assert_eq!(count_rows(&backend).await, 1);
}
