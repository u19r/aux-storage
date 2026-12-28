use std::sync::Arc;

use axum::Router;
use storage::{DatabaseManager, DatabaseManagerRuntimeOptions};
use storage_provider::{StorageBackend, StorageConfig};

pub(super) async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (address, task)
}

pub(super) fn make_config(backend_type: StorageBackend) -> StorageConfig {
    StorageConfig {
        initial_stream_lineages: None,
        backend_type,
        connection_string: None,
        file_path: None,
        sqlite: None,
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    }
}

pub(super) async fn open_service(
    config: StorageConfig,
) -> (DatabaseManager, Arc<execution::ExecutionService>) {
    let manager = DatabaseManager::new_with_config_and_runtime_options(
        config,
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build(),
    )
    .await
    .unwrap();
    let service = execution::ExecutionService::try_new(
        manager.execution_store().unwrap(),
        execution::request_signer::RequestSigner::load(None)
            .await
            .unwrap(),
        None,
        super::mounts::settings(&Default::default()),
    )
    .await
    .unwrap();
    (manager, Arc::new(service))
}

#[cfg(feature = "sqlite")]
pub(super) fn sqlite_config(directory: &tempfile::TempDir) -> StorageConfig {
    let mut config = make_config(StorageBackend::SQLite);
    config.connection_string = Some(
        directory
            .path()
            .join("catalog.sqlite")
            .to_string_lossy()
            .into_owned(),
    );
    config.sqlite = Some(storage_provider::SqliteSettings {});
    config
}
