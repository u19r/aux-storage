use storage_provider::{
    PostgresSettings, SqliteSettings, StorageBackend, StorageConfig, StorageConnectionRegistry,
};
#[cfg(feature = "sqlite")]
use storage_types::StorageResult;

use super::construction::{
    ConnectionPlan, canonical_local_destination, destination_namespaces, single_connection_registry,
};
#[cfg(any(feature = "sqlite", feature = "turso"))]
use crate::DatabaseManager;
use crate::{DatabaseManagerRuntimeOptions, admission::AdmissionConfig};
#[cfg(feature = "sqlite")]
use crate::{ScheduledJobStore, provider_bundle::MaintenanceRepositories};

#[cfg(feature = "sqlite")]
pub(crate) async fn sqlite_manager_without_system_tables() -> StorageResult<DatabaseManager> {
    let registry = single_connection_registry(super::test_database::immediate_sqlite_test_config());
    let options = DatabaseManagerRuntimeOptions::builder()
        .enable_database_jobs(false)
        .build();
    let plan = ConnectionPlan::new(registry, options)?;
    let stores = plan.open_stores().await?;
    plan.assemble(stores).await
}

#[cfg(feature = "sqlite")]
pub(crate) async fn database_manager_from_store(
    store: crate::InitializedStore,
) -> StorageResult<DatabaseManager> {
    let registry = single_connection_registry(super::test_database::immediate_sqlite_test_config());
    let options = DatabaseManagerRuntimeOptions::builder()
        .enable_database_jobs(false)
        .build();
    let plan = ConnectionPlan::new(registry, options)?;
    let stores =
        std::collections::HashMap::from([(plan.default_connection_id().to_owned(), store)]);
    plan.assemble(stores).await
}

#[cfg(feature = "sqlite")]
pub(crate) async fn database_manager_with_components(
    config: StorageConfig,
    runtime_options: DatabaseManagerRuntimeOptions,
) -> StorageResult<(
    DatabaseManager,
    Option<MaintenanceRepositories>,
    Option<ScheduledJobStore>,
)> {
    let registry = single_connection_registry(config);
    database_manager_with_registry_components(registry, runtime_options).await
}

#[cfg(feature = "sqlite")]
pub(crate) async fn database_manager_with_registry_components(
    registry: StorageConnectionRegistry,
    runtime_options: DatabaseManagerRuntimeOptions,
) -> StorageResult<(
    DatabaseManager,
    Option<MaintenanceRepositories>,
    Option<ScheduledJobStore>,
)> {
    let plan = ConnectionPlan::new(registry, runtime_options)?;
    let stores = plan.open_stores().await?;
    let maintenance_repositories = stores
        .get(plan.default_connection_id())
        .and_then(crate::InitializedStore::native_store)
        .map(|store| store.maintenance(storage_common::native_admission::AttemptAdmission::Caller));
    let mut manager = plan.assemble(stores).await?;
    manager.finish_ordinary_initialization().await?;
    let scheduled_job_store = manager.scheduled_job_store();
    Ok((manager, maintenance_repositories, scheduled_job_store))
}

#[test]
fn named_connections_reject_aliases_to_one_physical_destination() {
    let connection = StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::SQLite,
        connection_string: Some("/tmp/aux-storage-alias-test.db".to_owned()),
        file_path: Some("/tmp/aux-storage-alias-test.db".to_owned()),
        sqlite: Some(SqliteSettings::default()),
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };
    let registry = StorageConnectionRegistry {
        default_connection_id: "primary".to_owned(),
        connections: std::collections::HashMap::from([
            ("primary".to_owned(), connection.clone()),
            (
                "alias".to_owned(),
                StorageConfig {
                    connection_string: Some("/tmp/./aux-storage-alias-test.db".to_owned()),
                    file_path: Some("/tmp/./aux-storage-alias-test.db".to_owned()),
                    ..connection
                },
            ),
        ]),
    };

    let error = destination_namespaces(&registry).expect_err("aliases must be rejected");
    assert!(error.to_string().contains("alias one physical destination"));
}

#[test]
fn equivalent_postgres_dsns_share_one_destination_namespace() {
    let connection = |dsn: &str| StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::Postgres,
        connection_string: Some(dsn.to_owned()),
        file_path: None,
        sqlite: None,
        postgres: Some(PostgresSettings {
            dsn: dsn.to_owned(),
            ..PostgresSettings::default()
        }),
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };
    let registry = StorageConnectionRegistry {
        default_connection_id: "primary".to_owned(),
        connections: std::collections::HashMap::from([
            (
                "primary".to_owned(),
                connection(
                    "postgres://first:secret@localhost/app?application_name=one&\
                     options=-csearch_path%3Dtenant_a",
                ),
            ),
            (
                "alias".to_owned(),
                connection(
                    "postgresql://second:rotated@127.0.0.1:5432/app?options=-csearch_path%\
                     3Dtenant_a&application_name=two",
                ),
            ),
        ]),
    };

    let error = destination_namespaces(&registry).expect_err("equivalent DSNs must alias");
    assert!(error.to_string().contains("alias one physical destination"));
}

#[test]
fn postgres_admission_limit_is_clamped_to_foreground_pool_size() {
    let connection = StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::Postgres,
        connection_string: None,
        file_path: None,
        sqlite: None,
        postgres: Some(PostgresSettings {
            max_pool_size: 8,
            ..PostgresSettings::default()
        }),
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };
    let config = AdmissionConfig::default()
        .qualify_native_capacity(storage_types::NativeAttemptCapacity::SharedPool {
            connections: std::num::NonZeroUsize::new(connection.postgres.unwrap().max_pool_size)
                .unwrap(),
        })
        .expect("pool-sized admission config");
    assert_eq!(config.effective_maximum(), 4);
    assert_eq!(config.maximum_concurrency, 8);
}

#[test]
fn postgres_admission_rejects_pool_below_configured_minimum() {
    let connection = StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::Postgres,
        connection_string: None,
        file_path: None,
        sqlite: None,
        postgres: Some(PostgresSettings {
            max_pool_size: 2,
            ..PostgresSettings::default()
        }),
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };
    let error = AdmissionConfig::default()
        .qualify_native_capacity(storage_types::NativeAttemptCapacity::SharedPool {
            connections: std::num::NonZeroUsize::new(connection.postgres.unwrap().max_pool_size)
                .unwrap(),
        })
        .expect_err("pool below admission minimum");
    assert!(error.to_string().contains("native"));
}

#[test]
fn local_path_prefers_connection_string_for_namespace() {
    let connection = |connection_string: &str, file_path: Option<&str>| StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::SQLite,
        connection_string: Some(connection_string.to_owned()),
        file_path: file_path.map(str::to_owned),
        sqlite: Some(SqliteSettings::default()),
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    };
    let registry = StorageConnectionRegistry {
        default_connection_id: "primary".to_owned(),
        connections: std::collections::HashMap::from([
            (
                "primary".to_owned(),
                connection(
                    "/tmp/aux-storage-arch3-a.db",
                    Some("/tmp/aux-storage-arch3-b.db"),
                ),
            ),
            (
                "other".to_owned(),
                connection("/tmp/aux-storage-arch3-b.db", None),
            ),
        ]),
    };

    destination_namespaces(&registry).expect("distinct destinations by connection string");
}

#[test]
fn postgres_namespace_requires_postgres_settings() {
    let registry = single_connection_registry(StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::Postgres,
        connection_string: Some("postgres://u@localhost/app".to_owned()),
        file_path: None,
        sqlite: None,
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    });

    let error = destination_namespaces(&registry).expect_err("postgres settings are required");
    assert!(
        error
            .to_string()
            .contains("Postgres destination DSN is missing")
    );
}

#[test]
fn given_implicit_local_paths_when_required_worker_namespaces_are_selected_then_provider_defaults_match()
 {
    for (backend_type, explicit_path) in [
        (StorageBackend::SQLite, "main.db".to_owned()),
        (StorageBackend::Turso, "main.turso.db".to_owned()),
        (
            StorageBackend::RocksDB,
            std::env::temp_dir()
                .join("rocksdb")
                .to_string_lossy()
                .into_owned(),
        ),
    ] {
        let mut implicit = super::test_database::immediate_sqlite_test_config();
        implicit.backend_type = backend_type;
        implicit.connection_string = None;
        implicit.file_path = None;
        let mut explicit = implicit.clone();
        explicit.connection_string = Some(explicit_path);
        let implicit_namespaces =
            destination_namespaces(&single_connection_registry(implicit)).unwrap();
        let explicit_namespaces =
            destination_namespaces(&single_connection_registry(explicit)).unwrap();
        assert_eq!(implicit_namespaces, explicit_namespaces);
    }
}

#[test]
fn given_independent_turso_memory_connections_when_namespaces_are_selected_then_they_are_distinct()
{
    let mut config = super::test_database::immediate_sqlite_test_config();
    config.backend_type = StorageBackend::Turso;
    config.connection_string = Some(":memory:".into());
    let registry = StorageConnectionRegistry {
        default_connection_id: "first".into(),
        connections: std::collections::HashMap::from([
            ("first".into(), config.clone()),
            ("second".into(), config),
        ]),
    };
    let namespaces = destination_namespaces(&registry).unwrap();
    assert_ne!(namespaces["first"], namespaces["second"]);
    ConnectionPlan::new(
        registry,
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build(),
    )
    .unwrap();
}

#[cfg(feature = "turso")]
#[tokio::test]
async fn given_turso_memory_with_optional_workers_disabled_when_public_table_is_created_then_it_becomes_active()
 {
    let mut config = super::test_database::immediate_sqlite_test_config();
    config.backend_type = StorageBackend::Turso;
    config.connection_string = Some(":memory:".into());
    let manager = DatabaseManager::new_with_config_and_runtime_options(
        config,
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build(),
    )
    .await
    .unwrap();
    manager
        .create_table_request(
            storage_types::CreateTableRequest::try_from(serde_json::json!({
                "TableName":"MemoryLifecycle", "BillingMode":"PAY_PER_REQUEST",
                "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
                "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let response = manager
                .describe_table(storage_types::DescribeTableRequest {
                    table_name: storage_types::TableName::new("MemoryLifecycle"),
                })
                .await
                .unwrap();
            if response.table.table_status == storage_types::TableStatus::Active {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Turso memory table becomes ACTIVE");
    manager.shutdown_background_services().await.unwrap();
}

#[cfg(unix)]
#[test]
fn given_store_under_a_symlinked_directory_when_it_is_created_then_its_destination_is_unchanged() {
    let directory = tempfile::tempdir().unwrap();
    let real = directory.path().join("real");
    std::fs::create_dir(&real).unwrap();
    let link = directory.path().join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let store = link.join("store.db");
    let store = store.to_str().unwrap();
    let before = canonical_local_destination(store).unwrap();
    std::fs::write(store, b"").unwrap();
    let after = canonical_local_destination(store).unwrap();
    assert_eq!(before, after, "a restart keeps the job namespace");
    let expected = std::fs::canonicalize(&real).unwrap().join("store.db");
    assert_eq!(after, expected.to_string_lossy());
}

#[test]
fn given_a_default_named_connection_beside_another_default_when_validated_then_it_is_rejected() {
    let mut registry =
        single_connection_registry(super::test_database::immediate_sqlite_test_config());
    let config = registry.connections["default"].clone();
    registry.default_connection_id = "primary".to_owned();
    registry.connections.insert("primary".to_owned(), config);

    let error = ConnectionPlan::new(
        registry,
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build(),
    )
    .err()
    .expect("reserved route id");

    assert!(
        error
            .to_string()
            .contains("connection id 'default' is reserved")
    );
}
