#![cfg(feature = "sqlite")]

use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::future::join_all;
use storage_types::context::WrappedError;

use crate::{
    DatabaseManager, DatabaseManagerRuntimeOptions, StorageEnum, StorageError,
    provider::{StorageBackend, StorageConfig},
};

const CONCURRENCY: usize = 8;
const ROUNDS: usize = 2;
const PROBE_TIMEOUT: Duration = Duration::from_secs(45);
const STARTUP_CONTEXT_STAGES: [(&str, &str); 7] = [
    ("create storage provider", "provider creation"),
    ("initialize storage", "storage initialization"),
    ("initialize stream", "stream initialization"),
    (
        "bootstrap scheduled job store",
        "scheduled-job store bootstrap",
    ),
    ("create sys namespaces", "system namespace table bootstrap"),
    ("create sys analytics", "system analytics table bootstrap"),
    ("complete storage provider", "provider completion"),
];

static PATH_SEQUENCE: AtomicU64 = AtomicU64::new(0);

struct StartupFailure {
    round: usize,
    worker: usize,
    category: &'static str,
    stage: &'static str,
    contexts: Vec<String>,
    internal_detail: Option<String>,
}

impl StartupFailure {
    fn summary(&self) -> String {
        format!(
            "round={} worker={} category={} stage={} contexts={:?} internal_detail={:?}",
            self.round, self.worker, self.category, self.stage, self.contexts, self.internal_detail
        )
    }
}

fn unique_database_path(round: usize, worker: usize) -> PathBuf {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the Unix epoch")
        .as_nanos();
    let sequence = PATH_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "aux-storage-sqlite-manager-startup-{}-{timestamp}-{round}-{worker}-{sequence}.db",
        std::process::id()
    ))
}

fn sqlite_config(path: &Path) -> StorageConfig {
    StorageConfig {
        initial_stream_lineages: None,
        backend_type: StorageBackend::SQLite,
        connection_string: Some(path.to_string_lossy().into_owned()),
        file_path: None,
        // Keep this probe aligned with the reported consumer constructor. The
        // provider applies its default SQLite settings when this is absent.
        sqlite: None,
        postgres: None,
        turso: None,
        rocksdb: None,
        foundationdb: None,
        remote: None,
    }
}

fn runtime_options() -> DatabaseManagerRuntimeOptions {
    DatabaseManagerRuntimeOptions::builder()
        .enable_single_table_mode(true)
        .scheduled_job_store_config(bg_job_store::ScheduledJobStoreConfig::from(
            Duration::from_secs(5),
        ))
        .build()
}

fn remove_sqlite_artifacts(path: &Path) {
    for artifact in [
        path.to_path_buf(),
        PathBuf::from(format!("{}-wal", path.display())),
        PathBuf::from(format!("{}-shm", path.display())),
    ] {
        let _ = fs::remove_file(artifact);
    }
}

fn error_category(error: &StorageError) -> &'static str {
    match error.to_enum() {
        StorageEnum::InternalServerError { .. } => "internal_server_error",
        StorageEnum::Database(_) => "database",
        StorageEnum::Serialization(_) => "serialization",
        StorageEnum::Validation { .. } => "validation",
        StorageEnum::RawValidation { .. } => "raw_validation",
        _ => "other",
    }
}

fn startup_stage(contexts: &[String], internal_detail: Option<&str>) -> &'static str {
    if internal_detail == Some("scheduled-job seed initialization failed") {
        return "scheduled-job seed initialization";
    }
    STARTUP_CONTEXT_STAGES
        .iter()
        .find_map(|(needle, stage)| {
            contexts
                .iter()
                .any(|context| context.contains(needle))
                .then_some(*stage)
        })
        .unwrap_or("unknown startup stage")
}

fn safe_internal_detail(error: &StorageError) -> Option<String> {
    let StorageEnum::InternalServerError { message } = error.to_enum() else {
        return None;
    };
    match message.as_str() {
        "scheduled-job seed initialization failed" | "scheduled-job owner generation failed" => {
            Some(message.clone())
        }
        _ => Some("<redacted internal diagnostic>".to_owned()),
    }
}

async fn start_manager(round: usize, worker: usize) -> Result<(), StartupFailure> {
    let path = unique_database_path(round, worker);
    let result = DatabaseManager::new_with_config_and_runtime_options(
        sqlite_config(&path),
        runtime_options(),
    )
    .await;
    let outcome = match result {
        Ok(manager) => {
            drop(manager);
            Ok(())
        }
        Err(error) => {
            let internal_detail = safe_internal_detail(&error);
            let (_, contexts) = error.recursive_context(Vec::new());
            Err(StartupFailure {
                round,
                worker,
                category: error_category(&error),
                stage: startup_stage(&contexts, internal_detail.as_deref()),
                contexts,
                internal_detail,
            })
        }
    };
    remove_sqlite_artifacts(&path);
    outcome
}

async fn run_probe() -> Vec<StartupFailure> {
    let mut failures = Vec::new();
    for round in 0..ROUNDS {
        let outcomes = join_all((0..CONCURRENCY).map(|worker| start_manager(round, worker))).await;
        failures.extend(outcomes.into_iter().filter_map(Result::err));
    }
    failures
}

#[tokio::test]
async fn given_independent_sqlite_paths_when_managers_start_concurrently_then_all_start() {
    let failures = tokio::time::timeout(PROBE_TIMEOUT, run_probe())
        .await
        .expect("bounded SQLite startup probe must complete within 45 seconds");
    let attempts = ROUNDS * CONCURRENCY;
    eprintln!(
        "sqlite startup probe: rounds={ROUNDS} concurrency={CONCURRENCY} attempts={attempts} \
         succeeded={} failed={}",
        attempts - failures.len(),
        failures.len()
    );
    if !failures.is_empty() {
        let diagnostics = failures
            .iter()
            .map(StartupFailure::summary)
            .collect::<Vec<_>>()
            .join("\n");
        panic!("independent SQLite manager startup failures:\n{diagnostics}");
    }
}

#[tokio::test]
async fn given_changed_dynamodb_identity_when_reopening_then_table_and_stream_keep_original_owner()
{
    use serde_json::json;
    use storage_types::{
        CreateTableRequest, DescribeTableRequest, MessagingIdentity, PutItemRequest, TableName,
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("identity.sqlite");
    let owner = MessagingIdentity {
        partition: "aws-cn".into(),
        region: "cn-north-1".into(),
        account_id: "111122223333".into(),
    };
    let create = |name: &str| {
        CreateTableRequest::try_from(json!({
            "TableName":name,"BillingMode":"PAY_PER_REQUEST",
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
            "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
            "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGE"}
        }))
        .unwrap()
    };
    let opts = DatabaseManagerRuntimeOptions {
        dynamodb_identity: Some(std::sync::Arc::new(owner.clone())),
        enable_database_jobs: false,
        ..Default::default()
    };
    let manager = DatabaseManager::new_with_config_and_runtime_options(sqlite_config(&path), opts)
        .await
        .unwrap();
    let arn = owner.dynamodb_table_arn(&TableName::new("first"));
    let first = manager
        .create_table_request(create(&arn))
        .await
        .unwrap()
        .table_description;
    assert_eq!(first.table_name.as_ref(), "first");
    assert_eq!(first.table_arn, arn);
    let stream = first.latest_stream_arn.unwrap();
    assert!(stream.starts_with(&format!("{arn}/stream/")));
    manager.shutdown_background_services().await.unwrap();
    drop(manager);

    let manager = DatabaseManager::new_with_config_and_runtime_options(
        sqlite_config(&path),
        DatabaseManagerRuntimeOptions {
            enable_database_jobs: false,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let describe = |name: &str| DescribeTableRequest {
        table_name: TableName::new(name),
    };
    let first = manager.describe_table(describe(&arn)).await.unwrap().table;
    assert_eq!(first.latest_stream_arn.as_deref(), Some(stream.as_str()));
    assert_eq!(first.table_arn, arn);
    let second = manager
        .create_table_request(create("second"))
        .await
        .unwrap()
        .table_description;
    assert_eq!(
        second.table_arn,
        MessagingIdentity::dynamodb_default().dynamodb_table_arn(&TableName::new("second"))
    );
    let put = |name: &str| {
        PutItemRequest::try_from(json!({"TableName":name,"Item":{"pk":{"S":"test"}}})).unwrap()
    };
    wait_for_table_active(&manager, &arn).await;
    manager.put_item_request(put(&arn)).await.unwrap();
    let foreign = arn.replace("111122223333", "999988887777");
    assert!(manager.put_item_request(put(&foreign)).await.is_err());
    assert!(
        manager
            .describe_table(describe(&format!("{arn}/index/fake")))
            .await
            .is_err()
    );
    manager.shutdown_background_services().await.unwrap();
}

async fn wait_for_table_active(manager: &DatabaseManager, table_name: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let response = manager
                .describe_table(storage_types::DescribeTableRequest {
                    table_name: storage_types::TableName::new(table_name),
                })
                .await
                .unwrap();
            if response.table.table_status == storage_types::TableStatus::Active {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("table becomes ACTIVE with database workers disabled");
}

#[tokio::test]
async fn given_shared_store_with_different_worker_settings_when_table_changes_then_lifecycle_catalogs_agree()
 {
    let directory = tempfile::tempdir().unwrap();
    let config = sqlite_config(&directory.path().join("shared-lifecycle.sqlite"));
    let enabled = DatabaseManager::new_with_config(config.clone())
        .await
        .unwrap();
    let disabled = DatabaseManager::new_with_config_and_runtime_options(
        config,
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build(),
    )
    .await
    .unwrap();
    let request = storage_types::CreateTableRequest::try_from(serde_json::json!({
        "TableName":"SharedLifecycle", "BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
    }))
    .unwrap();
    let created = disabled.create_table_request(request).await.unwrap();
    assert_eq!(
        created.table_description.table_status,
        storage_types::TableStatus::Creating
    );
    wait_for_table_active(&enabled, "SharedLifecycle").await;
    disabled
        .put_item_request(
            storage_types::PutItemRequest::try_from(serde_json::json!({
                "TableName":"SharedLifecycle", "Item":{"pk":{"S":"ready"}},
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    disabled.shutdown_background_services().await.unwrap();
    enabled.shutdown_background_services().await.unwrap();
}
