use std::sync::Arc;

fn fixture(
    run: impl FnOnce(
        tokio::runtime::Runtime,
        Arc<sql_backend::SqlStore<sql_backend::turso::TursoBackend>>,
    ),
) {
    let root = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let port = runtime.block_on(async {
        let path = root.path().join("store.db");
        let backend = sql_backend::turso::TursoBackend::initialize(
            path.to_str().unwrap(),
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
    run(runtime, Arc::new(port));
}

crate::test_support::replay_tests!(fixture);
