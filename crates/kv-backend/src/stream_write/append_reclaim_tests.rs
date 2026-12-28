use storage_provider::{DynamoOperations, TableReclaimStep};
use storage_types::{AttemptMode, AttemptPlan, DeadlineClass};

use crate::KvAttempt as _;

#[tokio::test]
async fn given_deleted_table_when_id_history_is_reclaimed_then_only_deleted_incarnation_entries_and_feed_references_are_removed()
 {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    let history =
        storage_provider::table_reclaim_test_support::qualify_table_history_reclaim(&store).await;
    storage_provider::DynamoPort::with_attempt(
        &store,
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write).start(
            storage_types::AttemptDeadlineSource::attempt_deadlines(&store),
        ),
        move |attempt| {
            Box::pin(async move {
                let id = crate::catalog::table_id_from_history(history)?;
                assert!(
                    attempt
                        .attempt
                        .get(
                            &crate::ttl_policy::ttl_config_key(id),
                            storage_types::ReadProtection::Conflict
                        )
                        .await?
                        .is_none()
                );
                Ok(())
            })
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn given_external_cleanup_requirement_when_name_is_reused_then_native_finalization_waits() {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    storage_provider::table_reclaim_test_support::qualify_external_cleanup_fence(&store).await;
}

#[tokio::test]
async fn given_unmatched_stamp_when_storing_barrier_then_conflict_on_every_cause() {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    storage_provider::table_reclaim_test_support::qualify_external_cleanup_barrier_misses(&store)
        .await;
}

#[tokio::test]
async fn given_reclaimed_incarnation_when_system_feed_is_read_then_survivor_and_later_writes_remain_visible()
 {
    use stream_provider::{StreamOperations, SystemStreamPageRequest};
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    for name in ["gap-deleted", "gap-survivor"] {
        store
            .create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": name, "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    for (name, key) in [
        ("gap-deleted", "first"),
        ("gap-survivor", "live"),
        ("gap-deleted", "tail"),
    ] {
        store
            .put_item(
                serde_json::from_value(serde_json::json!({
                    "TableName": name, "Item": {"pk": {"S": key}, "value": {"S": key}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let scope = store.system_stream_scope().await.unwrap();
    store
        .delete_table(storage_types::DeleteTableRequest {
            table_name: storage_types::TableName::new("gap-deleted"),
        })
        .await
        .unwrap();
    let mut complete = false;
    for _ in 0..32 {
        if storage_provider::table_reclaim_test_support::reclaim_after_public_retention(&store)
            .await
            .unwrap()
            == TableReclaimStep::Complete
        {
            complete = true;
            break;
        }
    }
    assert!(complete);
    let page = store
        .get_system_stream_page(SystemStreamPageRequest::try_new(scope.clone(), None, 1).unwrap())
        .await
        .unwrap();
    assert_eq!(page.records().len(), 1);
    assert_eq!(
        page.records()[0]
            .source_table_name
            .as_ref()
            .unwrap()
            .as_ref(),
        "gap-survivor"
    );
    let token = page.issued_checkpoint().token().clone();
    let tail = store
        .get_system_stream_page(
            SystemStreamPageRequest::try_new(scope.clone(), Some(token), 1).unwrap(),
        )
        .await
        .unwrap();
    assert!(tail.records().is_empty());
    store
        .put_item(
            serde_json::from_value(serde_json::json!({
                "TableName": "gap-survivor", "Item": {"pk": {"S": "later"}}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let later = store
        .get_system_stream_page(
            SystemStreamPageRequest::try_new(
                scope,
                Some(tail.issued_checkpoint().token().clone()),
                1,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(later.records().len(), 1);
}

#[tokio::test]
async fn given_wide_keys_only_entries_when_system_page_is_read_then_complete_images_resume_exclusively()
 {
    use stream_provider::{StreamOperations, SystemStreamPageRequest};
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    store
        .create_table(
            serde_json::from_value(serde_json::json!({
                "TableName": "wide-feed", "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let mut random = 0x193ab7cdu64;
    let mut expected = Vec::new();
    for index in 0..3 {
        let payload: String = (0..390_000)
            .map(|_| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                char::from(b'!' + (random % 90) as u8)
            })
            .collect();
        let item =
            serde_json::json!({"pk": {"S": format!("key-{index}")}, "payload": {"S": payload}});
        store
            .put_item(
                serde_json::from_value(serde_json::json!({"TableName": "wide-feed", "Item": item}))
                    .unwrap(),
            )
            .await
            .unwrap();
        expected.push(serde_json::from_value::<storage_types::AttributeMap>(item).unwrap());
    }
    let scope = store.system_stream_scope().await.unwrap();
    let mut token = None;
    let mut seen = 0;
    let mut terminal = false;
    let mut page_sizes = Vec::new();
    for _ in 0..8 {
        let page = store
            .get_system_stream_page(
                SystemStreamPageRequest::try_new(scope.clone(), token, 10).unwrap(),
            )
            .await
            .unwrap();
        page_sizes.push(page.records().len());
        for record in page.records() {
            assert!(seen < expected.len(), "exclusive cursor repeated a record");
            assert_eq!(record.item.as_ref(), Some(&expected[seen]));
            assert_eq!(record.keys.len(), 1);
            assert_eq!(record.keys.get("pk"), expected[seen].get("pk"));
            seen += 1;
        }
        token = Some(page.issued_checkpoint().token().clone());
        if page.terminal() {
            terminal = true;
            break;
        }
    }
    assert_eq!(seen, 3);
    assert!(terminal, "bounded feed must reach its committed frontier");
    assert!(
        page_sizes.len() > 1,
        "wide images require byte-bounded pagination"
    );
    let empty = store
        .get_system_stream_page(SystemStreamPageRequest::try_new(scope, token, 10).unwrap())
        .await
        .unwrap();
    assert!(empty.records().is_empty());
    assert!(empty.terminal());
}

#[tokio::test]
async fn given_forever_table_when_system_trim_runs_then_table_entries_survive_and_feed_resumes() {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    storage_provider::table_reclaim_test_support::qualify_system_trim(&store).await;
}

#[tokio::test]
async fn given_chunked_user_streams_when_deleted_then_every_physical_key_is_reclaimed() {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        Default::default(),
        256,
    )
    .unwrap();
    crate::stream_history_tests::user_stream::check_user_stream_deletion(backend).await;
}
