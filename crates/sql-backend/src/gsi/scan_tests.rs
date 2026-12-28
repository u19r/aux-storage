use super::scan::*;
use crate::{SqlRow, SqlValue};

#[test]
fn given_missing_locked_source_when_decoded_then_attempt_requires_fresh_observations() {
    let mut row = SqlRow::new(vec![
        SqlValue::Blob(vec![1]),
        SqlValue::Null,
        SqlValue::Null,
    ]);
    let error = decode_ordered_source_row(&mut row).unwrap_err();
    assert_eq!(
        error.attempt_kind(),
        Some(storage_types::AttemptKind::Conflict)
    );
}

#[test]
fn given_corrupt_source_image_when_ordered_key_is_removed_then_image_is_not_reclassified() {
    let mut row = SqlRow::new(vec![
        SqlValue::Blob(vec![1]),
        SqlValue::Text("corrupt".into()),
    ]);
    assert_eq!(decode_ordered_source_row(&mut row).unwrap(), vec![1]);
    assert!(
        crate::item_read::decode_item_value(
            &crate::test_support::table(),
            row.value(crate::ColumnIndex::new(0)).unwrap()
        )
        .is_err()
    );
}

#[test]
fn given_null_image_with_present_key_when_decoded_then_corruption_is_not_reclassified() {
    let mut row = SqlRow::new(vec![
        SqlValue::Blob(vec![1]),
        SqlValue::Null,
        SqlValue::Blob(vec![2]),
    ]);
    assert_eq!(decode_ordered_source_row(&mut row).unwrap(), vec![1]);
    let error = crate::item_read::decode_item_value(
        &crate::test_support::table(),
        row.value(crate::ColumnIndex::new(0)).unwrap(),
    )
    .err()
    .unwrap();
    assert_eq!(error.attempt_kind(), None);
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires owned PostgreSQL: TEST_POSTGRES_DSN"]
async fn given_source_deleted_while_lock_waits_when_scan_returns_then_attempt_restarts() {
    use std::sync::Arc;

    use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, ReadProtection};

    use crate::{
        SqlAttempt, SqlBackend, SqlEngine, SqlStatement,
        ordered_index::{OrderedScope, OrderedWrite, initialize_statements, write_rows},
    };

    let fixture = crate::postgres::test_support::NativeFixture::open().await;
    let mut table = crate::test_support::table();
    let info = Arc::make_mut(&mut table.info);
    info.key_schema =
        serde_json::from_value(serde_json::json!([{"AttributeName":"pk","KeyType":"HASH"}]))
            .unwrap();
    info.attribute_definitions =
        serde_json::from_value(serde_json::json!([{"AttributeName":"pk","AttributeType":"S"}]))
            .unwrap();
    let mut key = storage_types::KeyAttributes::new();
    key.insert("pk", storage_types::AttributeValue::S("source".into()));
    let address = crate::primary_key_layout::primary_address(&table, &key).unwrap();
    let physical = SqlEngine::Postgres.item_table_name(table.history_id);
    fixture
        .admin
        .batch_execute(&format!(
            "CREATE TABLE {}.\"{physical}\" (\"__aux-primary-key\" bytea PRIMARY KEY, pk bytea, \
             item_value bytea NOT NULL)",
            fixture.schema
        ))
        .await
        .unwrap();
    fixture
        .admin
        .execute(
            &format!(
                "INSERT INTO {}.\"{physical}\" VALUES ($1,$2,$3)",
                fixture.schema
            ),
            &[&address.identity, &b"source".as_slice(), &vec![1u8]],
        )
        .await
        .unwrap();
    let scope = OrderedScope {
        history: table.history_id,
        incarnation: Vec::new(),
    };
    fixture
        .backend
        .with_schema_attempt(move |attempt| {
            Box::pin(async move {
                for ddl in initialize_statements(SqlEngine::Postgres) {
                    attempt.execute(SqlStatement::new(ddl, vec![])).await?;
                }
                write_rows(
                    attempt,
                    SqlEngine::Postgres,
                    vec![OrderedWrite {
                        scope,
                        key: address.ordered,
                        value: Some(Vec::new()),
                        evaluated_bytes: 1,
                    }],
                )
                .await
            })
        })
        .await
        .unwrap();

    fixture
        .admin
        .batch_execute(&format!(
            "BEGIN; DELETE FROM {}.\"{physical}\"; DELETE FROM {}.sys_ordered_edges",
            fixture.schema, fixture.schema
        ))
        .await
        .unwrap();
    let statement = super::sql_statements::scan_source_statement(
        SqlEngine::Postgres,
        &table,
        None,
        storage_backfill::GsiPageLimit::try_from(1usize).unwrap(),
    )
    .unwrap();
    let backend = Arc::clone(&fixture.backend);
    let reader = tokio::spawn(async move {
        backend
            .with_attempt(
                AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::BackgroundPage)
                    .start(backend.attempt_deadlines()),
                move |attempt| {
                    Box::pin(async move {
                        let mut page = attempt
                            .query(
                                statement,
                                ReadProtection::Snapshot,
                                storage_provider::CATALOG_READ_BYTES,
                            )
                            .await?;
                        assert_eq!(page.rows.len(), 1);
                        decode_ordered_source_row(&mut page.rows[0])?;
                        Ok(())
                    })
                },
            )
            .await
    });
    // Observe the actual row-lock wait before allowing the delete to commit.
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            fixture
                .admin
                .execute("SELECT pg_stat_clear_snapshot()", &[])
                .await
                .unwrap();
            let waiting: bool = fixture
                .admin
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid <> pg_backend_pid() \
                     AND wait_event_type = 'Lock' AND pg_backend_pid() = \
                     ANY(pg_blocking_pids(pid)))",
                    &[],
                )
                .await
                .unwrap()
                .get(0);
            if waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    fixture.admin.batch_execute("COMMIT").await.unwrap();
    let error = reader.await.unwrap().unwrap_err();
    assert_eq!(
        error.attempt_kind(),
        Some(storage_types::AttemptKind::Conflict)
    );
    let statement = super::sql_statements::scan_source_statement(
        SqlEngine::Postgres,
        &table,
        None,
        storage_backfill::GsiPageLimit::try_from(1usize).unwrap(),
    )
    .unwrap();
    fixture
        .backend
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWriteItems, DeadlineClass::BackgroundPage)
                .start(fixture.backend.attempt_deadlines()),
            move |attempt| {
                Box::pin(async move {
                    let page = attempt
                        .query(
                            statement,
                            ReadProtection::Snapshot,
                            storage_provider::CATALOG_READ_BYTES,
                        )
                        .await?;
                    assert!(
                        page.rows.is_empty(),
                        "fresh traversal must omit the committed deletion"
                    );
                    Ok(())
                })
            },
        )
        .await
        .unwrap();
    fixture.close().await;
}
