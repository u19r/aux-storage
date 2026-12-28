//! Destructive operations here address only random prefixes in the owned
//! fixture.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use storage_types::InitialStreamLineages;

use super::{FoundationDbBackend, FoundationDbOptions, InspectionProof, InspectionRecord};
use crate::{KvStore, RecoverySource};

async fn open(prefix: &str) -> FoundationDbBackend {
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    FoundationDbBackend::initialize(FoundationDbOptions {
        cluster_file: Some(&cluster),
        subspace_prefix: Some(prefix.as_bytes()),
        ..Default::default()
    })
    .await
    .unwrap()
}

fn proof() -> InspectionProof {
    InspectionProof {
        inspection_id: uuid::Uuid::new_v4(),
        result_directory: "/private/owned-test-result".into(),
        destination_config_sha256: "a".repeat(64),
        manifest_sha256: "b".repeat(64),
        destination_table: "inspection".into(),
    }
}

async fn reserve(prefix: &str) -> (FoundationDbBackend, InspectionRecord) {
    let backend = open(prefix).await;
    let proof = proof();
    backend.reserve_inspection(&proof).await.unwrap();
    (
        backend,
        InspectionRecord {
            proof,
            database_id: None,
            complete: false,
        },
    )
}

async fn initialize(prefix: &str) -> (FoundationDbBackend, InspectionRecord) {
    let (backend, mut record) = reserve(prefix).await;
    let store = KvStore::initialize_format(open(prefix).await, InitialStreamLineages::ONE)
        .await
        .unwrap();
    let reader = RecoverySource::open(
        open(prefix).await,
        storage_types::TableName::new("inspection"),
    )
    .await
    .unwrap();
    backend
        .bind_inspection_identity(&record, reader.database_id())
        .await
        .unwrap();
    record.database_id = Some(reader.database_id());
    drop(store);
    (backend, record)
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_owned_incomplete_inspection_when_discarded_then_only_its_prefix_is_empty() {
    let prefix = format!("inspection-discard-proof/{}/a", uuid::Uuid::new_v4());
    let sibling = format!("{prefix}-sibling");
    let (backend, record) = initialize(&prefix).await;
    let (other, other_record) = initialize(&sibling).await;
    assert!(
        other
            .discard_inspection(&record.proof, record.database_id)
            .await
            .is_err()
    );
    let mut wrong = record.clone();
    wrong.proof.inspection_id = uuid::Uuid::new_v4();
    assert!(
        backend
            .discard_inspection(&wrong.proof, wrong.database_id)
            .await
            .is_err()
    );
    wrong = record.clone();
    wrong.proof.destination_config_sha256 = "c".repeat(64);
    assert!(
        backend
            .discard_inspection(&wrong.proof, wrong.database_id)
            .await
            .is_err()
    );
    wrong = record.clone();
    wrong.database_id = Some(uuid::Uuid::new_v4().into_bytes());
    assert!(
        backend
            .discard_inspection(&wrong.proof, wrong.database_id)
            .await
            .is_err()
    );
    backend
        .discard_inspection(&record.proof, record.database_id)
        .await
        .unwrap();
    assert!(backend.is_empty_subspace().await.unwrap());
    assert_eq!(
        other.observe_inspection().await.unwrap().record,
        Some(other_record)
    );
    assert!(
        backend
            .discard_inspection(&record.proof, record.database_id)
            .await
            .is_err()
    );
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_complete_inspection_when_stale_incomplete_record_discards_then_namespace_is_preserved()
 {
    let prefix = format!("inspection-discard-proof/{}", uuid::Uuid::new_v4());
    let (backend, record) = initialize(&prefix).await;
    backend.complete_inspection(&record).await.unwrap();
    assert!(
        backend
            .discard_inspection(&record.proof, record.database_id)
            .await
            .is_err()
    );
    assert!(
        backend
            .observe_inspection()
            .await
            .unwrap()
            .record
            .unwrap()
            .complete
    );
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_reservation_without_identity_when_discarded_then_only_sole_reservation_is_removable()
{
    let prefix = format!("inspection-discard-proof/{}", uuid::Uuid::new_v4());
    let (backend, record) = reserve(&prefix).await;
    backend
        .discard_inspection(&record.proof, record.database_id)
        .await
        .unwrap();
    assert!(backend.is_empty_subspace().await.unwrap());
    backend.reserve_inspection(&record.proof).await.unwrap();
    // Deliberately model uncertain partial bootstrap with no valid identity.
    let transaction = backend.database.create_trx().unwrap();
    transaction.set(
        &[backend.prefix.as_ref(), b"partial-bootstrap"].concat(),
        b"present",
    );
    transaction.commit().await.unwrap();
    assert!(
        backend
            .discard_inspection(&record.proof, record.database_id)
            .await
            .is_err()
    );
    assert!(!backend.is_empty_subspace().await.unwrap());
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_incomplete_inspection_when_finish_and_discard_compete_then_only_one_can_commit() {
    let prefix = format!("inspection-discard-proof/{}", uuid::Uuid::new_v4());
    let (backend, record) = initialize(&prefix).await;
    let (finish, discard) = tokio::join!(
        backend.complete_inspection(&record),
        backend.discard_inspection(&record.proof, record.database_id)
    );
    assert_ne!(finish.is_ok(), discard.is_ok());
    if finish.is_ok() {
        assert!(
            backend
                .observe_inspection()
                .await
                .unwrap()
                .record
                .unwrap()
                .complete
        );
    } else {
        assert!(backend.is_empty_subspace().await.unwrap());
    }
}

struct UnknownAnswer(AtomicUsize);
impl crate::KvFaultProbe for UnknownAnswer {
    fn fail(&self, _call: crate::KvFaultCall) -> Option<storage_types::StorageError> {
        None
    }
    fn replace_commit_answer(&self) -> Option<i32> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Some(1021)
    }
}

#[tokio::test]
#[ignore = "requires just test-fdb-owned"]
async fn given_discard_commit_answer_unknown_when_observed_again_then_no_clear_is_replayed() {
    let prefix = format!("inspection-discard-proof/{}", uuid::Uuid::new_v4());
    let (_, record) = initialize(&prefix).await;
    let probe = Arc::new(UnknownAnswer(AtomicUsize::new(0)));
    let backend = open(&prefix).await.with_fault_probe(probe.clone());
    let error = backend
        .discard_inspection(&record.proof, record.database_id)
        .await
        .unwrap_err();
    assert!(error.is_commit_unknown());
    assert_eq!(probe.0.load(Ordering::SeqCst), 1);
    let observer = open(&prefix).await;
    assert!(observer.is_empty_subspace().await.unwrap());
    let replacement = proof();
    observer.reserve_inspection(&replacement).await.unwrap();
    assert!(
        observer
            .discard_inspection(&record.proof, record.database_id)
            .await
            .is_err()
    );
    assert_eq!(
        observer
            .observe_inspection()
            .await
            .unwrap()
            .record
            .unwrap()
            .proof,
        replacement
    );
}
