use storage_types::SystemStreamPosition;

use super::read::decode_retired_position;

#[test]
fn given_retirement_values_when_decoded_then_missing_and_both_position_formats_are_preserved() {
    let numeric = SystemStreamPosition::try_new("shard", "lineage", "0").unwrap();
    let stamp = [1u8; 12];
    let stamped = numeric.with_versionstamp(stamp).unwrap();
    for (origin, value, expected) in [
        (numeric.clone(), None, None),
        (
            numeric.clone(),
            Some(42u64.to_be_bytes().to_vec()),
            Some(
                SystemStreamPosition::try_new("shard", "lineage", "00000000000000000042").unwrap(),
            ),
        ),
        (stamped.clone(), Some(stamp.to_vec()), Some(stamped)),
    ] {
        assert_eq!(decode_retired_position(&origin, value).unwrap(), expected);
    }
}

#[test]
fn given_invalid_retirement_lengths_when_decoded_then_corruption_is_rejected() {
    let numeric = SystemStreamPosition::try_new("shard", "lineage", "0").unwrap();
    let stamped = numeric.with_versionstamp([1u8; 12]).unwrap();
    for (origin, length) in [(numeric.clone(), 0), (numeric, 12), (stamped, 8)] {
        assert!(decode_retired_position(&origin, Some(vec![0; length])).is_err());
    }
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
async fn given_large_combined_table_catalogs_when_reading_system_history_then_every_entry_is_reachable()
 {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().to_owned(),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    check_large_combined_table_catalogs(backend).await;
}

#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires disposable FoundationDB: just test-fdb-owned with --run-ignored all"]
async fn given_fdb_large_combined_table_catalogs_when_reading_system_history_then_every_entry_is_reachable()
 {
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run with just test-fdb-owned");
    let prefix = uuid::Uuid::new_v4().to_string();
    let backend = crate::foundationdb::FoundationDbBackend::initialize(
        crate::foundationdb::FoundationDbOptions {
            cluster_file: Some(&cluster),
            subspace_prefix: Some(prefix.as_bytes()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    check_large_combined_table_catalogs(backend).await;
}

#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
async fn check_large_combined_table_catalogs(backend: impl crate::KvBackend + 'static) {
    use storage_provider::DynamoOperations as _;
    use stream_provider::StreamOperations as _;

    use crate::KvAttempt as _;

    let store =
        crate::KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
            .await
            .unwrap();
    // DynamoDB permits 100 projected attributes across a table's indexes.
    // Distinct long names keep this catalog large after storage compression.
    let mut random = 7_u64;
    let projected = (0..100)
        .map(|_| {
            (0..255)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    char::from(b'a' + (random % 26) as u8)
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    for ordinal in 0..64 {
        let name = format!("history_catalog_{ordinal}");
        store
            .create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": name,
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "by_pk",
                        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": projected}
                    }],
                    "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        store
            .put_item(
                storage_types::PutItemRequest::try_from(serde_json::json!({
                    "TableName": name, "Item": {"pk": {"S": "entry"}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let catalog_lengths = store
        .backend
        .with_attempt(
            storage_types::AttemptPlan::new(
                storage_types::AttemptMode::ReadOnly,
                storage_types::DeadlineClass::PointRead,
            )
            .start(store.backend.attempt_deadlines()),
            |attempt| {
                Box::pin(async move {
                    let values = attempt
                        .get_batch(
                            (1..=64).map(crate::catalog::metadata_key).collect(),
                            crate::ReadProtection::Snapshot,
                        )
                        .await?;
                    Ok(values
                        .into_iter()
                        .map(|value| value.unwrap().len())
                        .collect::<Vec<_>>())
                })
            },
        )
        .await
        .unwrap();
    assert!(
        catalog_lengths
            .iter()
            .all(|length| *length < crate::constants::CATALOG_BYTES.get())
    );
    assert!(catalog_lengths.iter().sum::<usize>() > crate::constants::CATALOG_BYTES.get());
    println!(
        "history catalog bytes: total={}, largest={}",
        catalog_lengths.iter().sum::<usize>(),
        catalog_lengths.iter().max().unwrap()
    );
    let scope = store.system_stream_scope().await.unwrap();
    let first = store
        .get_system_stream_page(
            stream_provider::SystemStreamPageRequest::try_new(scope.clone(), None, 1).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(first.records().len(), 1);
    let mut checkpoint = Some(first.issued_checkpoint().token().clone());
    let mut seen = 1;
    loop {
        let page = store
            .get_system_stream_page(
                stream_provider::SystemStreamPageRequest::try_new(scope.clone(), checkpoint, 100)
                    .unwrap(),
            )
            .await
            .unwrap();
        seen += page.records().len();
        if page.terminal() {
            break;
        }
        assert!(!page.records().is_empty(), "history page made no progress");
        checkpoint = Some(page.issued_checkpoint().token().clone());
    }
    assert_eq!(seen, 64);
    store
        .delete_table(
            serde_json::from_value(serde_json::json!({
                "TableName": "history_catalog_0"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let page = store
        .get_system_stream_page(
            stream_provider::SystemStreamPageRequest::try_new(scope.clone(), None, 100).unwrap(),
        )
        .await
        .unwrap();
    assert!(page.terminal());
    assert_eq!(page.records().len(), 63);
    assert!(
        page.records().iter().all(
            |record| record.source_table_name.as_ref().unwrap().as_ref() != "history_catalog_0"
        )
    );
    for remove in [false, true] {
        store
            .backend
            .with_attempt(
                storage_types::AttemptPlan::new(
                    storage_types::AttemptMode::ReadWrite,
                    storage_types::DeadlineClass::Write,
                )
                .start(store.backend.attempt_deadlines()),
                move |attempt| {
                    Box::pin(async move {
                        let key = crate::catalog::history_state_key(2);
                        let change = if remove {
                            crate::KvMutation::DeleteUnchunked { key }
                        } else {
                            let mut value = attempt
                                .get(&key, crate::ReadProtection::Conflict)
                                .await?
                                .unwrap();
                            value[0] ^= 1;
                            crate::KvMutation::PutUnchunked { key, value }
                        };
                        attempt.stage(vec![change])
                    })
                },
            )
            .await
            .unwrap();
        let error = store
            .get_system_stream_page(
                stream_provider::SystemStreamPageRequest::try_new(scope.clone(), None, 100)
                    .unwrap(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.into_storage_error().as_ref(),
            storage_types::StorageEnum::HistoryUnavailable
        ));
    }
}
