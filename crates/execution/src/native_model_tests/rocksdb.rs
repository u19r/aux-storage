use std::sync::Arc;

fn fixture(
    run: impl FnOnce(
        tokio::runtime::Runtime,
        Arc<kv_backend::KvStore<kv_backend::rocksdb::RocksDbBackend>>,
    ),
) {
    let root = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let backend = kv_backend::rocksdb::RocksDbBackend::initialize(
        root.path().join("store"),
        Default::default(),
        256,
    )
    .unwrap();
    let port = runtime
        .block_on(kv_backend::KvStore::initialize_format(
            backend,
            storage_types::InitialStreamLineages::FOUR,
        ))
        .unwrap();
    run(runtime, Arc::new(port));
}

crate::test_support::replay_tests!(fixture);
