use sha2::{Digest as _, Sha256};
use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, ReadProtection};

use super::test_support::NativeFixture;
use crate::{
    SqlAttempt, SqlBackend, SqlEngine, SqlStatement, SqlValue,
    ordered_index::{
        OrderedRange, OrderedScope, OrderedWrite, initialize_statements, read_page, write_rows,
    },
    write_batch::WriteShape,
};

fn keys() -> Vec<Vec<u8>> {
    let common = (0..128)
        .flat_map(|n| Sha256::digest(format!("shared-{n}").as_bytes()).to_vec())
        .collect::<Vec<_>>();
    let mut keys = (0..48)
        .map(|item| {
            let mut key = common.clone();
            for part in 0..400 {
                key.extend_from_slice(&Sha256::digest(format!("{item}-{part}").as_bytes()));
            }
            key
        })
        .collect::<Vec<_>>();
    // A complete cursor excludes the sole final leaf in one branch. Its
    // adjacent branch differs one level before that leaf and must still run.
    let prefix = (0..507)
        .flat_map(|n| Sha256::digest(format!("near-terminal-{n}").as_bytes()).to_vec())
        .take(16198)
        .collect::<Vec<_>>();
    let tail = (0..37)
        .flat_map(|n| Sha256::digest(format!("shared-tail-{n}").as_bytes()).to_vec())
        .take(1171)
        .collect::<Vec<_>>();
    for value in [1, 2] {
        let mut key = prefix.clone();
        key.push(value);
        key.extend_from_slice(&tail);
        assert_eq!(key.len(), 17370);
        keys.push(key);
    }
    keys
}

#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_incompressible_long_shared_prefix_keys_when_written_sought_reversed_and_deleted_then_visits_stay_bounded()
 {
    let fixture = NativeFixture::open().await;
    fixture
        .backend
        .with_schema_attempt(|attempt| {
            Box::pin(async move {
                for ddl in initialize_statements(SqlEngine::Postgres) {
                    attempt.execute(SqlStatement::new(ddl, vec![])).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    let scope = OrderedScope {
        history: uuid::Uuid::new_v4().into_bytes().into(),
        incarnation: vec![9; 256],
    };
    let mut expected = keys();
    expected.sort();
    let scoped = scope.clone();
    let inputs = expected.clone();
    let started = std::time::Instant::now();
    fixture
        .backend
        .with_schema_attempt(move |attempt| {
            Box::pin(async move {
                write_rows(
                    attempt,
                    SqlEngine::Postgres,
                    inputs
                        .into_iter()
                        .enumerate()
                        .map(|(position, key)| OrderedWrite {
                            scope: scoped.clone(),
                            key,
                            value: Some(vec![position as u8]),
                            evaluated_bytes: 1,
                        })
                        .collect(),
                )
                .await
            })
        })
        .await
        .unwrap();
    eprintln!(
        "ordered_long_key_write_rows={} elapsed_ms={}",
        expected.len(),
        started.elapsed().as_millis()
    );
    for forward in [true, false] {
        let started = std::time::Instant::now();
        let mut maximum_visits = 0;
        let mut resumed: Option<Vec<u8>> = None;
        let mut observed = Vec::new();
        loop {
            let scope = scope.clone();
            let cursor = resumed.clone();
            let page = fixture
                .backend
                .with_attempt(
                    AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::RangeRead)
                        .start(fixture.backend.attempt_deadlines()),
                    move |attempt| {
                        Box::pin(async move {
                            let mut lower = None;
                            let mut upper = None;
                            if let Some(mut cursor) = cursor {
                                if forward {
                                    cursor.push(0);
                                    lower = Some(cursor);
                                } else {
                                    upper = Some(cursor);
                                }
                            }
                            read_page(
                                attempt,
                                SqlEngine::Postgres,
                                OrderedRange {
                                    scope: &scope,
                                    lower: lower.as_deref(),
                                    upper: upper.as_deref(),
                                    forward,
                                    items: 1,
                                    bytes: 1024,
                                },
                            )
                            .await
                        })
                    },
                )
                .await
                .unwrap();
            maximum_visits = maximum_visits.max(page.visits);
            assert!(
                page.visits <= 150,
                "a Limit=1 page must not visit the remaining matching subtree: {}",
                page.visits
            );
            let Some(first) = page.rows.first() else {
                break;
            };
            assert_eq!(first.evaluated_bytes, 1);
            assert_eq!(
                first.value,
                vec![
                    u8::try_from(expected.iter().position(|key| key == &first.key).unwrap())
                        .unwrap()
                ]
            );
            observed.push(first.key.clone());
            resumed = Some(first.key.clone());
            if page.rows.len() == 1 && !page.more {
                break;
            }
        }
        let mut desired = expected.clone();
        if !forward {
            desired.reverse();
        }
        assert_eq!(observed, desired);
        eprintln!(
            "ordered_limit_one_forward={forward} rows={} elapsed_ms={} \
             maximum_visits={maximum_visits}",
            observed.len(),
            started.elapsed().as_millis()
        );
    }
    let scoped = scope.clone();
    let inputs = expected.clone();
    fixture
        .backend
        .with_schema_attempt(move |attempt| {
            Box::pin(async move {
                write_rows(
                    attempt,
                    SqlEngine::Postgres,
                    inputs
                        .into_iter()
                        .map(|key| OrderedWrite {
                            scope: scoped.clone(),
                            key,
                            value: None,
                            evaluated_bytes: 0,
                        })
                        .collect(),
                )
                .await?;
                let page = attempt
                    .query(
                        SqlStatement::new("SELECT count(*) FROM sys_ordered_edges", vec![]),
                        ReadProtection::Snapshot,
                        storage_provider::CATALOG_READ_BYTES,
                    )
                    .await?;
                assert!(matches!(
                    page.rows[0].value(crate::ColumnIndex::new(0))?,
                    SqlValue::Integer(0)
                ));
                Ok(())
            })
        })
        .await
        .unwrap();
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_equal_digest_addresses_when_raw_primary_keys_differ_then_upsert_preserves_existing_identity()
 {
    let fixture = NativeFixture::open().await;
    fixture.backend.with_schema_attempt(|attempt|Box::pin(async move {
        attempt.execute(SqlStatement::new("CREATE TABLE primary_collision_probe (identity bytea PRIMARY KEY, raw_key bytea NOT NULL, item_value bytea NOT NULL)",vec![])).await?;
        let shape=crate::write_batch::UpsertShape::try_new(vec!["identity".into(),"raw_key".into(),"item_value".into()],vec![false;3],vec!["identity".into()])?.with_identity_columns(vec!["raw_key".into()]);
        for (raw,value,expected) in [(1,10,1),(2,20,0)] {
            let count=attempt.execute(shape.render(SqlEngine::Postgres,"primary_collision_probe",vec![vec![SqlValue::Blob(vec![9;32]),SqlValue::Blob(vec![raw]),SqlValue::Blob(vec![value])]])?).await?;
            assert_eq!(count,expected);
        }
        let page=attempt.query(SqlStatement::new("SELECT raw_key,item_value FROM primary_collision_probe",vec![]),ReadProtection::Snapshot,storage_provider::CATALOG_READ_BYTES).await?;
        assert!(matches!(page.rows[0].value(crate::ColumnIndex::new(0))?,SqlValue::Blob(value) if value==&vec![1]));
        assert!(matches!(page.rows[0].value(crate::ColumnIndex::new(1))?,SqlValue::Blob(value) if value==&vec![10]));
        Ok(())
    })).await.unwrap();
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_ordered_function_installed_in_owned_schema_when_caller_search_path_changes_then_writes_stay_in_owned_schema()
 {
    let fixture = NativeFixture::open().await;
    let schema = fixture.schema.clone();
    fixture
        .backend
        .with_schema_attempt(move |attempt| {
            Box::pin(async move {
                for ddl in initialize_statements(SqlEngine::Postgres) {
                    attempt.execute(SqlStatement::new(ddl, vec![])).await?;
                }
                attempt
                    .execute(SqlStatement::new(
                        "SET LOCAL search_path=pg_catalog",
                        vec![],
                    ))
                    .await?;
                let page = attempt
                    .query(
                        SqlStatement::new(
                            format!("SELECT {schema}.sys_ordered_write($1,$2,$3,$4,$5)"),
                            vec![
                                SqlValue::Blob(vec![1; 16]),
                                SqlValue::Blob(Vec::new()),
                                SqlValue::Blob(vec![1, 2]),
                                SqlValue::Blob(vec![3]),
                                SqlValue::Integer(1),
                            ],
                        ),
                        ReadProtection::Snapshot,
                        storage_provider::CATALOG_READ_BYTES,
                    )
                    .await?;
                assert!(matches!(
                    page.rows[0].value(crate::ColumnIndex::new(0))?,
                    SqlValue::Integer(1)
                ));
                let page = attempt
                    .query(
                        SqlStatement::new(
                            format!(
                                "SELECT count(*) FROM {schema}.sys_ordered_edges WHERE is_leaf=1"
                            ),
                            vec![],
                        ),
                        ReadProtection::Snapshot,
                        storage_provider::CATALOG_READ_BYTES,
                    )
                    .await?;
                assert!(matches!(
                    page.rows[0].value(crate::ColumnIndex::new(0))?,
                    SqlValue::Integer(1)
                ));
                Ok(())
            })
        })
        .await
        .unwrap();
    fixture.close().await;
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_opposite_long_key_orders_when_written_concurrently_then_both_transactions_commit() {
    let fixture = NativeFixture::open().await;
    fixture
        .backend
        .with_schema_attempt(|attempt| {
            Box::pin(async move {
                for ddl in initialize_statements(SqlEngine::Postgres) {
                    attempt.execute(SqlStatement::new(ddl, vec![])).await?;
                }
                Ok(())
            })
        })
        .await
        .unwrap();
    // Delay each ancestor insertion so opposite input orders reliably overlap.
    fixture
        .admin
        .batch_execute(&format!(
            "CREATE FUNCTION {0}.delay_ordered_ancestor() RETURNS trigger LANGUAGE plpgsql AS $$ \
             BEGIN IF NEW.is_leaf=0 THEN PERFORM pg_sleep(0.005); END IF; RETURN NEW; END $$; \
             CREATE TRIGGER delay_ordered_ancestor BEFORE INSERT ON {0}.sys_ordered_edges FOR \
             EACH ROW EXECUTE FUNCTION {0}.delay_ordered_ancestor()",
            fixture.schema,
        ))
        .await
        .unwrap();
    let left_backend = fixture.open_independent_backend().await;
    let right_backend = fixture.open_independent_backend().await;
    let scope = OrderedScope {
        history: uuid::Uuid::new_v4().into_bytes().into(),
        incarnation: vec![7],
    };
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
    let write = |backend: super::PostgresBackend,
                 reverse: bool,
                 scope: OrderedScope,
                 barrier: std::sync::Arc<tokio::sync::Barrier>| async move {
        let request = AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::BackgroundPage)
            .start(backend.attempt_deadlines());
        backend
            .with_attempt(request, move |attempt| {
                Box::pin(async move {
                    let mut writes = (0..32_u8)
                        .map(|prefix| {
                            let mut key = vec![prefix; 1024];
                            key.push(u8::from(reverse));
                            OrderedWrite {
                                scope: scope.clone(),
                                key,
                                value: Some(vec![1]),
                                evaluated_bytes: 1,
                            }
                        })
                        .collect::<Vec<_>>();
                    if reverse {
                        writes.reverse();
                    }
                    barrier.wait().await;
                    write_rows(attempt, SqlEngine::Postgres, writes).await
                })
            })
            .await
    };
    let (left, right) = tokio::join!(
        write(left_backend, false, scope.clone(), barrier.clone()),
        write(right_backend, true, scope, barrier),
    );
    left.unwrap();
    right.unwrap();
    fixture.close().await;
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_earlier_progress_snapshot_when_another_writer_inserts_then_next_read_observes_insert()
 {
    let fixture = NativeFixture::open().await;
    let backend = fixture.open_independent_backend().await;
    let (ready_send, ready_receive) = tokio::sync::oneshot::channel();
    let (changed_send, changed_receive) = tokio::sync::oneshot::channel();
    let read = async {
        backend
            .with_attempt(
                AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::BackgroundPage)
                    .start(backend.attempt_deadlines()),
                move |attempt| {
                    Box::pin(async move {
                        let bytes = storage_provider::CATALOG_READ_BYTES;
                        let before = attempt
                            .query(
                                SqlStatement::new("SELECT value FROM native_commit_probe", vec![]),
                                ReadProtection::Snapshot,
                                bytes,
                            )
                            .await?;
                        assert!(before.rows.is_empty());
                        ready_send.send(()).unwrap();
                        changed_receive.await.unwrap();
                        let after = attempt
                            .query(
                                SqlStatement::new("SELECT value FROM native_commit_probe", vec![]),
                                ReadProtection::Snapshot,
                                bytes,
                            )
                            .await?;
                        assert_eq!(
                            after.rows.len(),
                            1,
                            "progress read must observe rows inserted after an earlier statement"
                        );
                        Ok(())
                    })
                },
            )
            .await
            .unwrap();
    };
    let insert = async {
        ready_receive.await.unwrap();
        fixture
            .admin
            .batch_execute(&format!(
                "INSERT INTO {}.native_commit_probe VALUES (1)",
                fixture.schema
            ))
            .await
            .unwrap();
        changed_send.send(()).unwrap();
    };
    tokio::join!(read, insert);
    fixture.close().await;
}
