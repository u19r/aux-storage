use crate::{SqlBackend as _, SqlEngine, SqlStore};

#[tokio::test]
async fn given_four_initial_roots_when_sqlite_reopens_with_one_then_scope_and_roots_are_preserved()
{
    use stream_provider::{
        StreamOperations as _, SystemStreamLineage, SystemStreamSplitChild,
        SystemStreamSplitOperationId, SystemStreamSplitRequest,
    };
    let root = tempfile::tempdir().unwrap();
    let path = root
        .path()
        .join("lineages.db")
        .to_string_lossy()
        .into_owned();
    let driver = crate::sqlite::SqliteBackend::initialize(
        path.clone(),
        storage_types::AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store =
        SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::FOUR, true)
            .await
            .unwrap();
    let scope = store.system_stream_scope().await.unwrap();
    let roots = store
        .system_stream_lineage_catalog(scope.clone())
        .await
        .unwrap();
    assert_eq!(roots.len(), 4);
    let parent = roots.into_iter().next().unwrap();
    let children = ["left", "right"].map(|side| {
        SystemStreamSplitChild::try_new(
            SystemStreamLineage::try_new(
                format!("split-{side}"),
                format!("split-{side}-lineage"),
                Some(parent.lineage_id().as_str().to_owned()),
                false,
            )
            .unwrap(),
            1,
        )
        .unwrap()
    });
    store
        .split_system_stream(
            SystemStreamSplitRequest::try_new(
                scope,
                parent,
                children,
                SystemStreamSplitOperationId::try_new("initial-config-reopen").unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let before = store
        .backend
        .with_schema_attempt(|attempt| {
            Box::pin(crate::stream_history::capture_high(
                attempt,
                SqlEngine::Sqlite,
            ))
        })
        .await
        .unwrap();
    let before_catalog = store
        .system_stream_lineage_catalog(before.scope().clone())
        .await
        .unwrap();
    assert_eq!(before_catalog.len(), 6);
    assert_eq!(
        before_catalog
            .iter()
            .filter(|lineage| lineage.sealed())
            .count(),
        1
    );
    assert_eq!(before.frontier().len(), 5);
    drop(store);
    let driver =
        crate::sqlite::SqliteBackend::initialize(path, storage_types::AttemptDeadlines::default())
            .await
            .unwrap();
    let store =
        SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::ONE, true)
            .await
            .unwrap();
    let after = store
        .backend
        .with_schema_attempt(|attempt| {
            Box::pin(crate::stream_history::capture_high(
                attempt,
                SqlEngine::Sqlite,
            ))
        })
        .await
        .unwrap();
    assert_eq!(before, after);
    assert_eq!(
        store
            .system_stream_lineage_catalog(after.scope().clone())
            .await
            .unwrap(),
        before_catalog
    );
}

/// Invoked twice across a format upgrade with the preserved earlier executable.
/// The caller supplies an owned persistent path and optionally saves this
/// binary.
#[tokio::test]
#[ignore = "explicit cross-version native format probe"]
async fn native_format_restart_probe() {
    let path = std::env::var("SNS_FORMAT_PROBE_PATH").expect("owned probe path");
    if let Ok(destination) = std::env::var("SNS_FORMAT_PROBE_BINARY") {
        std::fs::copy(std::env::current_exe().unwrap(), destination).unwrap();
    }
    let backend =
        crate::sqlite::SqliteBackend::initialize(path, storage_types::AttemptDeadlines::default())
            .await
            .unwrap();
    let result =
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::ONE, true).await;
    if std::env::var("SNS_FORMAT_PROBE_REJECT").as_deref() == Ok("1") {
        assert!(
            result.is_err(),
            "the earlier binary accepted the advanced native format"
        );
    } else {
        let store = result.unwrap();
        use stream_provider::StreamOperations as _;
        let scope = store.system_stream_scope().await.unwrap();
        let expected = std::env::var("SNS_FORMAT_PROBE_SCOPE").ok();
        let actual = format!("{scope:?}");
        if let Some(expected) = expected {
            assert_eq!(actual, expected);
        }
        println!("native probe scope={actual}");
    }
}

#[tokio::test]
async fn given_unknown_native_marker_when_sqlite_reopens_then_marker_is_preserved_and_startup_refuses()
 {
    use crate::{SqlAttempt as _, SqlStatement, SqlValue};
    let directory = tempfile::tempdir().unwrap();
    let path = directory
        .path()
        .join("future-layout.sqlite")
        .to_string_lossy()
        .into_owned();
    let open = || {
        crate::sqlite::SqliteBackend::initialize(
            path.clone(),
            storage_types::AttemptDeadlines::default(),
        )
    };
    let store = SqlStore::initialize_schema(
        open().await.unwrap(),
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    store
        .backend
        .with_schema_attempt(|attempt| {
            Box::pin(async move {
                attempt
                    .execute(SqlStatement::new(
                        "UPDATE sys_infrastructure_format SET version = ?1",
                        vec![SqlValue::Integer(
                            crate::constants::INFRASTRUCTURE_LAYOUT_VERSION + 1,
                        )],
                    ))
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    drop(store);
    assert!(
        SqlStore::initialize_schema(
            open().await.unwrap(),
            storage_types::InitialStreamLineages::ONE,
            true
        )
        .await
        .is_err()
    );
    let backend = open().await.unwrap();
    let rows = backend
        .with_schema_attempt(|attempt| {
            Box::pin(async move {
                attempt
                    .query(
                        SqlStatement::new("SELECT version FROM sys_infrastructure_format", vec![]),
                        storage_types::ReadProtection::Snapshot,
                        std::num::NonZeroUsize::new(1024).unwrap(),
                    )
                    .await
            })
        })
        .await
        .unwrap();
    assert!(
        matches!(&rows.rows.into_iter().next().unwrap().into_values()[0], SqlValue::Integer(version) if *version == crate::constants::INFRASTRUCTURE_LAYOUT_VERSION + 1)
    );
}

#[tokio::test]
async fn given_staged_schema_changes_when_only_writes_can_commit_then_the_index_follows_the_table()
{
    use storage_provider::DynamoPort;
    use storage_types::{AttemptMode, AttemptPlan, DeadlineClass};

    use crate::{SqlDdl, SqlStatement};

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("layout.db");
    let driver = crate::sqlite::SqliteBackend::initialize(&path, Default::default())
        .await
        .unwrap();
    let store =
        SqlStore::initialize_schema(driver, storage_types::InitialStreamLineages::ONE, true)
            .await
            .unwrap();
    let connection = rusqlite::Connection::open(&path).unwrap();
    for mode in [AttemptMode::ReadOnly, AttemptMode::ReadWrite] {
        let result = DynamoPort::with_attempt(
            &store,
            AttemptPlan::new(mode, DeadlineClass::SchemaChange)
                .start(store.backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    attempt.layout_ddl.push(SqlStatement::new(
                        "CREATE TABLE layout_test (id INTEGER)",
                        vec![],
                    ));
                    attempt.deferred_ddl.push(SqlDdl {
                        #[cfg(feature = "postgres")]
                        object: "layout_index".to_owned(),
                        guard: SqlStatement::new("SELECT 1", vec![]),
                        statement: SqlStatement::new(
                            "CREATE INDEX layout_index ON layout_test (id)",
                            vec![],
                        ),
                        #[cfg(feature = "postgres")]
                        lock_timeout: None,
                    });
                    Ok(())
                })
            },
        )
        .await;
        let count: u32 = connection
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name IN ('layout_test', 'layout_index')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if mode == AttemptMode::ReadOnly {
            assert!(result.is_err());
            assert_eq!(count, 0);
        } else {
            result.unwrap();
            assert_eq!(count, 2);
        }
    }
}
