//! Public transitions persist with their pending work and complete
//! independently of reads.

use std::time::Duration;

use serde_json::json;
use storage_types::{
    CreateTableRequest, DeleteTableRequest, DescribeTableRequest, GetItemRequest, PutItemRequest,
    TableName, TableStatus, UpdateTableRequest,
};

use super::test_support::{TestStore, unique_table_name};

fn request(table: &TableName) -> CreateTableRequest {
    CreateTableRequest::try_from(json!({
        "TableName": table.as_ref(),
        "AttributeDefinitions": [{"AttributeName":"pk", "AttributeType":"S"}, {"AttributeName":"g", "AttributeType":"S"}],
        "GlobalSecondaryIndexes": [{"IndexName":"by_g", "KeySchema":[{"AttributeName":"g","KeyType":"HASH"}], "Projection":{"ProjectionType":"ALL"}}],
        "KeySchema": [{"AttributeName":"pk", "KeyType":"HASH"}],
        "StreamSpecification": {"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}
    })).unwrap()
}

async fn status(store: &TestStore, name: &TableName) -> TableStatus {
    store
        .operations
        .describe_table(DescribeTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap()
        .table
        .table_status
}

#[tokio::test]
async fn given_pending_creation_when_reopened_then_only_due_maintenance_activates_it() {
    let mut store = TestStore::new_durable().await;
    let name = unique_table_name();
    let created = store
        .operations
        .create_table_endpoint(request(&name))
        .await
        .unwrap();
    assert_eq!(
        created.table_description.table_status,
        TableStatus::Creating
    );
    let stream = created.table_description.latest_stream_arn.unwrap();
    assert_eq!(status(&store, &name).await, TableStatus::Creating);
    let initial = store
        .operations
        .describe_table(DescribeTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap()
        .table;
    assert_eq!(
        initial.global_secondary_indexes.unwrap()[0].index_status,
        Some(storage_types::IndexStatus::Creating)
    );
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    assert!(
        store
            .operations
            .create_table_endpoint(request(&name))
            .await
            .is_err()
    );
    let error = store
        .operations
        .delete_table_endpoint(DeleteTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "Attempt to change a resource which is still in use: Table is being created: {name}"
        )
    );
    let update = UpdateTableRequest::try_from(
        json!({"TableName":name.as_ref(), "DeletionProtectionEnabled":true}),
    )
    .unwrap();
    let error = store.operations.update_table(update).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "Attempt to change a resource which is still in use: Table is being created: {name}"
        )
    );
    let put = PutItemRequest::try_from(json!({"TableName":name.as_ref(),"Item":{"pk":{"S":"x"}}}))
        .unwrap();
    assert!(store.operations.put_item(put.clone()).await.is_err());
    let get = GetItemRequest::try_from(json!({"TableName":name.as_ref(),"Key":{"pk":{"S":"x"}}}))
        .unwrap();
    assert!(store.operations.get_item(get.clone()).await.is_err());
    store = store.reopen().await;
    assert_eq!(status(&store, &name).await, TableStatus::Creating);
    store.advance_time(Duration::from_millis(999));
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    store.advance_time(Duration::from_millis(1));
    // The due work finishes without a DescribeTable or data request triggering
    // it.
    assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    // Write immediately, before a new DescribeTable can refresh cached CREATING
    // metadata.
    store
        .operations
        .put_item(put)
        .await
        .expect("first write after activation");
    let description = store
        .operations
        .describe_table(DescribeTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap()
        .table;
    assert_eq!(description.table_status, TableStatus::Active);
    assert_eq!(
        description.latest_stream_arn.as_deref(),
        Some(stream.as_str())
    );
    assert!(store.operations.get_item(get).await.unwrap().item.is_some());
    store.finish().await;
}

#[tokio::test]
async fn given_pending_deletion_when_reopened_then_name_is_reserved_until_atomic_retirement() {
    let mut store = TestStore::new_durable().await;
    let name = unique_table_name();
    let created = store.operations.create_table(request(&name)).await.unwrap();
    let stream = created.table_description.latest_stream_arn.unwrap();
    let put = PutItemRequest::try_from(json!({"TableName":name.as_ref(),"Item":{"pk":{"S":"x"}}}))
        .unwrap();
    store.operations.put_item(put).await.unwrap();
    let deleted = store
        .operations
        .delete_table_endpoint(DeleteTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        deleted.table_description.table_status,
        TableStatus::Deleting
    );
    assert_eq!(status(&store, &name).await, TableStatus::Deleting);
    assert!(
        store
            .operations
            .create_table_endpoint(request(&name))
            .await
            .is_err()
    );
    let error = store
        .operations
        .delete_table_endpoint(DeleteTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "Attempt to change a resource which is still in use: Table is being deleted: {name}"
        )
    );
    let get = GetItemRequest::try_from(json!({"TableName":name.as_ref(),"Key":{"pk":{"S":"x"}}}))
        .unwrap();
    assert!(
        store
            .operations
            .get_item(get.clone())
            .await
            .unwrap()
            .item
            .is_some()
    );
    store = store.reopen().await;
    store.advance_time(Duration::from_secs(1));
    assert_eq!(status(&store, &name).await, TableStatus::Deleting);
    assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    assert!(
        store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: name.clone()
            })
            .await
            .is_err()
    );
    store.operations.create_table(request(&name)).await.unwrap();
    let shard = super::dynamodb_stream_history_tests::find_populated_shard(&store, &stream).await;
    let iterator = super::dynamodb_stream_history_tests::iterator(
        &store,
        &stream,
        &shard,
        "TRIM_HORIZON",
        None,
    )
    .await;
    let records = store
        .operations
        .get_records(storage_types::GetRecordsRequest {
            shard_iterator: iterator,
            limit: Some(100),
        })
        .await
        .unwrap();
    assert_eq!(records.records.len(), 1);
    assert_eq!(records.records[0].event_name, "INSERT");
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    assert_eq!(status(&store, &name).await, TableStatus::Active);
    assert!(store.operations.get_item(get).await.unwrap().item.is_none());
    store.finish().await;
}

#[tokio::test]
async fn given_many_due_transitions_when_maintenance_drains_then_each_record_is_finished_once() {
    let store = TestStore::new().await;
    let mut names = Vec::new();
    for _ in 0..12 {
        let name = unique_table_name();
        store
            .operations
            .create_table_endpoint(request(&name))
            .await
            .unwrap();
        names.push(name);
    }
    store.advance_time(Duration::from_secs(1));
    for _ in &names {
        assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    }
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    for name in &names {
        assert_eq!(status(&store, name).await, TableStatus::Active);
    }
    store.finish().await;
}

#[tokio::test]
async fn given_stale_transition_when_name_is_reused_then_replacement_keeps_its_own_state() {
    let store = TestStore::new().await;
    let name = unique_table_name();
    let mut definition = request(&name);
    definition.stream_specification = None;
    store
        .operations
        .create_table_endpoint(definition.clone())
        .await
        .unwrap();
    store.advance_time(Duration::from_millis(500));
    // An internal retirement can detach the incarnation independently of its
    // public job.
    (store.detach_table_without_lifecycle)(name.clone())
        .await
        .unwrap();
    store
        .operations
        .create_table_endpoint(definition.clone())
        .await
        .unwrap();
    store.advance_time(Duration::from_millis(500));
    assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    assert_eq!(status(&store, &name).await, TableStatus::Creating);
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    store.advance_time(Duration::from_millis(500));
    assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    store
        .operations
        .delete_table_endpoint(DeleteTableRequest {
            table_name: name.clone(),
        })
        .await
        .unwrap();
    (store.detach_table_without_lifecycle)(name.clone())
        .await
        .unwrap();
    store.operations.create_table(definition).await.unwrap();
    store.advance_time(Duration::from_secs(1));
    assert!(store.maintenance.advance_table_lifecycle().await.unwrap());
    assert_eq!(status(&store, &name).await, TableStatus::Active);
    assert!(!store.maintenance.advance_table_lifecycle().await.unwrap());
    store.finish().await;
}
