use std::sync::Arc;

fn fixture(
    run: impl FnOnce(
        tokio::runtime::Runtime,
        Arc<sql_backend::SqlStore<sql_backend::postgres::PostgresBackend>>,
    ),
) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dsn = std::env::var("TEST_POSTGRES_DSN").expect("requires owned TEST_POSTGRES_DSN");
    let schema = format!("execution_replay_{}", uuid::Uuid::new_v4().simple());
    let (client, connection) = runtime
        .block_on(tokio_postgres::connect(&dsn, tokio_postgres::NoTls))
        .unwrap();
    runtime.spawn(async move {
        connection.await.unwrap();
    });
    runtime
        .block_on(client.batch_execute(&format!("CREATE SCHEMA {schema}")))
        .unwrap();
    let isolated = if dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
        let separator = if dsn.contains('?') { '&' } else { '?' };
        format!("{dsn}{separator}options=-c%20search_path%3D{schema}")
    } else {
        format!("{dsn} options='-c search_path={schema}'")
    };
    let port = runtime.block_on(async {
        let backend = sql_backend::postgres::PostgresBackend::initialize(
            &isolated,
            4,
            false,
            Default::default(),
        )
        .await
        .unwrap();
        sql_backend::SqlStore::initialize_schema(
            backend,
            storage_types::InitialStreamLineages::FOUR,
            false,
        )
        .await
        .unwrap()
    });
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run(runtime, Arc::new(port))
    }));
    let cleanup = tokio::runtime::Runtime::new().unwrap();
    let (client, connection) = cleanup
        .block_on(tokio_postgres::connect(&dsn, tokio_postgres::NoTls))
        .unwrap();
    cleanup.spawn(async move {
        connection.await.unwrap();
    });
    cleanup
        .block_on(client.batch_execute(&format!("DROP SCHEMA {schema} CASCADE")))
        .unwrap();
    if let Err(error) = result {
        std::panic::resume_unwind(error);
    }
}

#[test]
#[ignore = "requires owned TEST_POSTGRES_DSN"]
fn given_open_flush_when_namespace_is_reaped_then_no_child_survives() {
    fixture(|runtime, port| {
        runtime.block_on(
            crate::control_tests::given_open_flush_when_namespace_is_reaped_then_no_child_survives(
                port,
            ),
        );
    });
}

#[test]
#[ignore = "requires owned TEST_POSTGRES_DSN"]
fn given_open_wait_when_workflow_is_removed_then_waiter_is_not_lost() {
    fixture(|runtime, port| {
        runtime.block_on(
            crate::workflow_tests::given_open_wait_when_workflow_is_removed_then_waiter_is_not_lost(
                port,
            ),
        );
    });
}

crate::test_support::replay_tests!(fixture, "requires owned TEST_POSTGRES_DSN");
