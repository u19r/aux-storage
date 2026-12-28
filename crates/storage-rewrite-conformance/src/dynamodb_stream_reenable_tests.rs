//! A new enable gets a distinct stream and retains the earlier generation until
//! expiry.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::{FutureExt as _, future::BoxFuture};
use serde_json::json;
use storage_types::{
    DeleteTableRequest, DescribeStreamRequest, DescribeTableRequest, GetRecordsRequest,
    GetShardIteratorRequest, ListStreamsRequest, StorageEnum, StorageError, StreamViewType,
    TableName, context::WrappedError as _,
};

use super::{
    dynamodb_stream_history_tests::{
        create_stream_table, find_populated_shard, iterator, put_value,
    },
    table_history_retention_tests::read_standard,
    test_support::TestStore,
};

async fn set_stream(store: &TestStore, table: &TableName, specification: serde_json::Value) {
    store
        .operations
        .update_table(
            serde_json::from_value(
                json!({"TableName": table, "StreamSpecification": specification}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
}

async fn latest_stream(store: &TestStore, table: &TableName) -> (String, String) {
    let table = store
        .operations
        .describe_table(DescribeTableRequest {
            table_name: table.clone(),
        })
        .await
        .unwrap()
        .table;
    (
        table.latest_stream_arn.expect("enabled stream has an ARN"),
        table
            .latest_stream_label
            .expect("enabled stream has a label"),
    )
}

fn assert_stream_not_found(error: StorageError, request: &str) {
    assert!(
        matches!(
            error.to_enum(),
            StorageEnum::ResourceNotFound {
                resource_type: "stream",
                ..
            }
        ),
        "{request} through an earlier stream ARN must find no stream"
    );
}

/// Run `body` and release the store even when an assertion fails.
async fn with_store(body: impl for<'a> FnOnce(&'a TestStore) -> BoxFuture<'a, ()>) {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(body(&store)).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

async fn describe_stream(
    store: &TestStore,
    arn: &str,
) -> Result<storage_types::StreamDescription, StorageError> {
    store
        .operations
        .describe_stream(DescribeStreamRequest {
            stream_arn: arn.into(),
            exclusive_start_shard_id: None,
            limit: None,
            shard_filter: None,
        })
        .await
        .map(|response| response.stream_description)
}

#[tokio::test]
async fn given_disabled_stream_when_reenabled_then_stream_label_and_arn_are_new() {
    with_store(|store| {
        Box::pin(async move {
            let (table, first_arn) = create_stream_table(store, "NEW_IMAGE").await;
            let (_, first_label) = latest_stream(store, &table).await;
            put_value(store, &table, "item", "one").await;
            put_value(store, &table, "item", "two").await;
            store.wait_until_changes_are_readable().await;
            let shard = find_populated_shard(store, &first_arn).await;
            let first_iterator = iterator(store, &first_arn, &shard, "TRIM_HORIZON", None).await;
            set_stream(store, &table, json!({"StreamEnabled": false})).await;
            // AWS behavioral/dynamodbstreams/
            // check_writes_while_stream_disabled_reach_neither_old_nor_new_stream.py
            put_value(store, &table, "item", "offline").await;
            let stored = store
                .operations
                .get_item(
                    storage_types::GetItemRequest::try_from(json!({
                        "TableName": table.as_ref(), "Key":{"pk":{"S":"item"}}, "ConsistentRead":true
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(stored).unwrap()["Item"]["value"],
                json!({"S":"offline"})
            );
            set_stream(
                store,
                &table,
                json!({"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}),
            )
            .await;
            let (arn, label) = latest_stream(store, &table).await;
            super::describe_table_conformance_tests::assert_iso_stream_label(
                &label,
                "re-enabled stream",
            );
            // The test clock does not move: the store issues the next
            // millisecond.
            assert!(label > first_label, "{label} must follow {}", first_label);
            assert_ne!(arn, first_arn);
            assert_eq!(
                arn,
                format!(
                    "arn:aws:dynamodb:us-east-1:123456789012:table/{}/stream/{label}",
                    table
                )
            );
            let described = describe_stream(store, &arn).await.unwrap();
            assert_eq!(described.stream_arn, arn);
            assert_eq!(described.stream_label, label);
            assert_eq!(described.stream_view_type, StreamViewType::NewAndOldImages);
            let listed = store
                .operations
                .list_streams(ListStreamsRequest {
                    table_name: Some(table.clone()),
                    exclusive_start_stream_arn: None,
                    limit: None,
                })
                .await
                .unwrap()
                .streams;
            assert_eq!(listed.len(), 2);
            assert!(
                listed
                    .iter()
                    .any(|generation| generation.stream_arn == arn
                        && generation.stream_label == label)
            );
            assert!(
                listed
                    .iter()
                    .any(|generation| generation.stream_arn == first_arn
                        && generation.stream_label == first_label)
            );

            // The new stream starts empty, as on AWS.
            assert!(read_standard(store, &arn).await.unwrap().is_empty());
            put_value(store, &table, "item", "three").await;
            store.wait_until_changes_are_readable().await;
            let records = read_standard(store, &arn).await.unwrap();
            assert_eq!(
                records.len(),
                1,
                "only the write after the enable is served"
            );
            let record = &records[0];
            assert_eq!(record.event_name, "MODIFY");
            assert_eq!(record.event_source_arn, arn);
            assert_eq!(
                record.dynamodb.stream_view_type,
                StreamViewType::NewAndOldImages
            );
            assert_eq!(
                record.dynamodb.old_image,
                Some(
                    serde_json::from_value(json!({"pk": {"S": "item"}, "value": {"S": "offline"}}))
                        .unwrap()
                )
            );
            assert_eq!(
                record.dynamodb.new_image,
                Some(
                    serde_json::from_value(json!({"pk": {"S": "item"}, "value": {"S": "three"}}))
                        .unwrap()
                )
            );

            let closed = describe_stream(store, &first_arn).await.unwrap();
            assert_eq!(closed.stream_status, "DISABLED");
            assert_eq!(closed.stream_view_type, StreamViewType::NewImage);
            let issued = store
                .operations
                .get_shard_iterator(GetShardIteratorRequest {
                    stream_arn: first_arn.clone(),
                    shard_id: shard,
                    shard_iterator_type: "TRIM_HORIZON".into(),
                    sequence_number: None,
                })
                .await
                .unwrap()
                .shard_iterator;
            for token in [first_iterator, issued] {
                let page = store
                    .operations
                    .get_records(GetRecordsRequest {
                        shard_iterator: token,
                        limit: Some(100),
                    })
                    .await
                    .unwrap();
                assert_eq!(page.records.len(), 2);
                assert!(page.next_shard_iterator.is_none());
                for record in page.records {
                    assert_eq!(record.dynamodb.stream_view_type, StreamViewType::NewImage);
                }
            }
            store.advance_time(std::time::Duration::from_secs(24 * 60 * 60));
            assert_stream_not_found(
                describe_stream(store, &first_arn).await.unwrap_err(),
                "DescribeStream",
            );
        })
    })
    .await;
}

#[tokio::test]
async fn given_table_recreated_in_an_earlier_millisecond_when_stream_enabled_then_arn_is_new() {
    with_store(|store| {
        Box::pin(async move {
            let (table, first_arn) = create_stream_table(store, "NEW_IMAGE").await;
            let (_, first_label) = latest_stream(store, &table).await;
            store
                .operations
                .delete_table(DeleteTableRequest {
                    table_name: table.clone(),
                })
                .await
                .unwrap();
            // Another node's clock lags this one's: the recreate sees an
            // earlier time.
            store.set_time(store.now() - 1_000);
            let mut request = super::test_support::hash_table_request(table.clone());
            request.stream_specification = Some(storage_types::StreamSpecification {
                stream_enabled: true,
                stream_view_type: Some(StreamViewType::NewImage),
            });
            let created = store
                .operations
                .create_table(request)
                .await
                .unwrap()
                .table_description;
            let label = created.latest_stream_label.unwrap();
            assert_ne!(created.latest_stream_arn.unwrap(), first_arn);
            assert!(label > first_label, "{label} must follow {first_label}");
            assert_eq!(
                describe_stream(store, &first_arn)
                    .await
                    .unwrap()
                    .stream_status,
                "DISABLED"
            );
            store.advance_time(std::time::Duration::from_secs(24 * 60 * 60 + 1));
            assert_stream_not_found(
                describe_stream(store, &first_arn).await.unwrap_err(),
                "DescribeStream",
            );
        })
    })
    .await;
}
