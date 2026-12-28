//! Public recovery command tests using only the disposable native fixture.

use std::{fs, path::PathBuf};

use kv_backend::{
    KvStore, RecoverySource,
    foundationdb::{FoundationDbBackend, InspectionProof, InspectionRecord},
};
use serde_json::json;
use storage_provider::DynamoOperations;
use storage_types::{InitialStreamLineages, TimeToLiveDescription, TimeToLiveStatus};

use super::{
    Cli, Command,
    inspection::{self, Phase, Progress},
};

struct Fixture {
    root: tempfile::TempDir,
    config: PathBuf,
    result: PathBuf,
    progress: Progress,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = root.path().join("inspection.json");
        let result = root.path().join("result");
        let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
        fs::write(&config, serde_json::to_vec(&json!({ "features": { "backends": {
            "sqlite": null, "foundationdb": { "cluster_file": cluster, "subspace_prefix": format!("inspection-cli-proof/{}", uuid::Uuid::new_v4()), "cache_read_version_ms": 0 }
        }}})).unwrap()).unwrap();
        let lock = inspection::create_result(&result).unwrap();
        let progress = Progress {
            schema_version: 2,
            inspection: InspectionProof {
                inspection_id: uuid::Uuid::new_v4(),
                result_directory: fs::canonicalize(&result).unwrap(),
                destination_config_sha256: super::digest(&fs::read(&config).unwrap()),
                manifest_sha256: "b".repeat(64),
                destination_table: "inspection".into(),
            },
            destination_config: config.clone(),
            isolation_evidence: "owned disposable fixture".into(),
            source_ttl: TimeToLiveDescription {
                attribute_name: None,
                time_to_live_status: TimeToLiveStatus::Disabled,
            },
            phase: Phase::Bootstrap,
            completed_pages: 0,
            destination_database_id: None,
        };
        inspection::write_progress(&result, &progress).unwrap();
        drop(lock);
        Self {
            root,
            config,
            result,
            progress,
        }
    }

    async fn backend(&self) -> FoundationDbBackend {
        let (config, _) = inspection::load_destination(&self.config).unwrap();
        inspection::open_backend(config.root.features.backends.foundationdb.as_ref().unwrap())
            .await
            .unwrap()
    }

    async fn populate(&mut self) -> InspectionRecord {
        let backend = self.backend().await;
        backend
            .reserve_inspection(&self.progress.inspection)
            .await
            .unwrap();
        let store = KvStore::initialize_format(self.backend().await, InitialStreamLineages::ONE)
            .await
            .unwrap();
        store.create_table(serde_json::from_value(json!({
            "TableName": "inspection", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}]
        })).unwrap()).await.unwrap();
        store
            .put_item(
                storage_types::PutItemRequest::try_from(json!({
                    "TableName": "inspection", "Item": {"pk": {"S": "copied-row"}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let reader = RecoverySource::open(
            self.backend().await,
            storage_types::TableName::new("inspection"),
        )
        .await
        .unwrap();
        let mut record = InspectionRecord {
            proof: self.progress.inspection.clone(),
            database_id: None,
            complete: false,
        };
        backend
            .bind_inspection_identity(&record, reader.database_id())
            .await
            .unwrap();
        record.database_id = Some(reader.database_id());
        self.progress.destination_database_id = Some(uuid::Uuid::from_bytes(reader.database_id()));
        self.progress.phase = Phase::Copying;
        inspection::write_progress(&self.result, &self.progress).unwrap();
        assert_eq!(reader.page(None, 10).await.unwrap().rows.len(), 1);
        record
    }

    async fn discard(&self, execute: bool) -> super::Result<()> {
        super::run(Cli {
            command: Command::Discard {
                result: self.result.clone(),
                execute,
            },
        })
        .await
    }
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_failed_copy_when_discard_preview_then_rows_remain_and_execute_removes_only_destination()
 {
    let mut fixture = Fixture::new();
    fixture.populate().await;
    fixture.discard(false).await.unwrap();
    let reader = RecoverySource::open(
        fixture.backend().await,
        storage_types::TableName::new("inspection"),
    )
    .await
    .unwrap();
    assert_eq!(reader.page(None, 10).await.unwrap().rows.len(), 1);
    // Model interruption after server identity binding but before local ID
    // publication.
    fixture.progress.destination_database_id = None;
    inspection::write_progress(&fixture.result, &fixture.progress).unwrap();
    fixture.discard(true).await.unwrap();
    assert!(fixture.backend().await.is_empty_subspace().await.unwrap());
    assert!(matches!(
        inspection::read_progress(&fixture.result).unwrap().phase,
        Phase::Discarded
    ));
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_result_in_use_or_missing_state_when_discarded_then_namespace_is_preserved() {
    let mut fixture = Fixture::new();
    fixture.populate().await;
    let lock = inspection::open_result(&fixture.result).unwrap();
    assert!(
        fixture
            .discard(true)
            .await
            .unwrap_err()
            .to_string()
            .contains("in use")
    );
    drop(lock);
    fs::remove_file(fixture.result.join("progress.json")).unwrap();
    assert!(fixture.discard(true).await.is_err());
    assert!(!fixture.backend().await.is_empty_subspace().await.unwrap());
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_wrong_result_or_config_or_identity_when_discarded_then_namespace_is_preserved() {
    let mut fixture = Fixture::new();
    fixture.populate().await;
    let original = fixture.progress.inspection.clone();
    fixture.progress.inspection.inspection_id = uuid::Uuid::new_v4();
    inspection::write_progress(&fixture.result, &fixture.progress).unwrap();
    assert!(fixture.discard(true).await.is_err());
    fixture.progress.inspection = original;
    let original_id = fixture.progress.destination_database_id;
    fixture.progress.destination_database_id = Some(uuid::Uuid::new_v4());
    inspection::write_progress(&fixture.result, &fixture.progress).unwrap();
    assert!(fixture.discard(true).await.is_err());
    fixture.progress.destination_database_id = original_id;
    inspection::write_progress(&fixture.result, &fixture.progress).unwrap();
    let bytes = fs::read(&fixture.config).unwrap();
    let mut changed = bytes.clone();
    changed.push(b'\n');
    fs::write(&fixture.config, changed).unwrap();
    assert!(fixture.discard(true).await.is_err());
    fs::write(&fixture.config, bytes).unwrap();
    // Copying the result cannot bypass the active original's lock.
    let copied = fixture.root.path().join("copied-result");
    let copied_lock = inspection::create_result(&copied).unwrap();
    drop(copied_lock);
    fs::copy(
        fixture.result.join("progress.json"),
        copied.join("progress.json"),
    )
    .unwrap();
    assert!(
        super::run(Cli {
            command: Command::Discard {
                result: copied,
                execute: true
            }
        })
        .await
        .is_err()
    );
    assert!(!fixture.backend().await.is_empty_subspace().await.unwrap());
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_server_completed_before_local_progress_when_stale_result_discards_then_copy_is_preserved()
 {
    let mut fixture = Fixture::new();
    let record = fixture.populate().await;
    fixture
        .backend()
        .await
        .complete_inspection(&record)
        .await
        .unwrap();
    assert!(fixture.discard(true).await.is_err());
    let reader = RecoverySource::open(
        fixture.backend().await,
        storage_types::TableName::new("inspection"),
    )
    .await
    .unwrap();
    assert_eq!(reader.page(None, 10).await.unwrap().rows.len(), 1);
}

#[test]
fn given_discard_arguments_when_parsed_then_preview_is_default() {
    use clap::Parser;
    let cli = Cli::try_parse_from(["storage-recovery", "discard", "--result", "/private/result"])
        .unwrap();
    assert!(matches!(
        cli.command,
        Command::Discard { execute: false, .. }
    ));
}

#[test]
fn given_result_lock_when_reopened_then_second_owner_is_refused() {
    let root = tempfile::tempdir().unwrap();
    let result = root.path().join("result");
    let lock = inspection::create_result(&result).unwrap();
    assert!(inspection::open_result(&result).is_err());
    drop(lock);
    assert!(inspection::open_result(&result).is_ok());
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_real_export_when_restored_then_reservation_bootstraps_and_completed_copy_cannot_be_discarded()
 {
    let mut source = Fixture::new();
    source.populate().await;
    let reader = RecoverySource::open(
        source.backend().await,
        storage_types::TableName::new("inspection"),
    )
    .await
    .unwrap();
    let (table_id, _, _) = reader.table().await.unwrap();
    let receipt = source.root.path().join("source-receipt.json");
    fs::write(
        &receipt,
        serde_json::to_vec(&json!({
            "database_id": uuid::Uuid::from_bytes(reader.database_id()),
            "snapshot_id": "owned-fixture-stopped-writers",
            "table_name": "inspection",
            "table_id": uuid::Uuid::from_bytes(*table_id.as_ref()),
            "source_config_sha256": super::digest(&fs::read(&source.config).unwrap()),
            "stability": { "kind": "quiesced_live", "evidence_id": "owned-test-no-writers" }
        }))
        .unwrap(),
    )
    .unwrap();
    let archive = source.root.path().join("archive");
    super::run(Cli {
        command: Command::Export {
            source_config: source.config.clone(),
            source_table: "inspection".into(),
            source_receipt: receipt,
            output: archive.clone(),
        },
    })
    .await
    .unwrap();
    let target = Fixture::new();
    let result = target.root.path().join("completed-result");
    super::run(Cli {
        command: Command::Restore {
            archive: archive.clone(),
            manifest_sha256: super::digest(&fs::read(archive.join("manifest.json")).unwrap()),
            destination_config: target.config.clone(),
            destination_table: "recovered".into(),
            isolation_evidence: "owned-test-dedicated-prefix".into(),
            result: Some(result.clone()),
            execute: true,
        },
    })
    .await
    .unwrap();
    let copy = RecoverySource::open(
        target.backend().await,
        storage_types::TableName::new("recovered"),
    )
    .await
    .unwrap();
    assert_eq!(copy.page(None, 10).await.unwrap().rows.len(), 1);
    assert_ne!(copy.database_id(), reader.database_id());
    assert!(
        target
            .backend()
            .await
            .observe_inspection()
            .await
            .unwrap()
            .record
            .unwrap()
            .complete
    );
    assert!(
        super::run(Cli {
            command: Command::Discard {
                result,
                execute: true
            }
        })
        .await
        .is_err()
    );
    assert_eq!(reader.page(None, 10).await.unwrap().rows.len(), 1);
}
