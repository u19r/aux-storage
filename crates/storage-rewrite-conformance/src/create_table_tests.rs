//! Customer-visible CreateTable lifecycle rules retained from the legacy
//! provider suites.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::json;
use storage_observability_test_support::observation::observe;
use storage_types::{
    CreateTableRequest, DescribeTableRequest, GetItemRequest, ListTablesRequest, PutItemRequest,
    QueryRequest, TableStatus,
};

use super::test_support::{TestStore, unique_table_name};

// Business rule: creation publishes a usable schema, description, and catalog
// entry.
#[tokio::test]
async fn given_new_table_when_created_then_description_listing_and_item_round_trip_succeed() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        let request = CreateTableRequest::try_from(json!({
            "TableName": table.as_ref(),
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        let created = observe(store.operations.create_table(request)).await;
        created.assert_no_warning_or_error();
        let description = created.result.unwrap().table_description;
        assert_eq!(description.table_name, table);
        assert_eq!(description.table_status, TableStatus::Creating);

        let stored = store
            .operations
            .get_table_info(table.clone())
            .await
            .unwrap();
        assert_eq!(stored.table_name, table);
        assert_eq!(stored.table_status, TableStatus::Active);
        assert_eq!(stored.key_schema.len(), 1);

        let described = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .unwrap();
        // AWS P13: only the status differs; the create answers CREATING.
        let mut created = serde_json::to_value(&description).unwrap();
        created["TableStatus"] = json!("ACTIVE");
        assert_eq!(
            serde_json::to_value(&described.table).unwrap(),
            created,
            "create and describe must show the same table"
        );
        let listed = store
            .operations
            .list_tables(ListTablesRequest {
                exclusive_start_table_name: None,
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(listed.table_names, vec![table.clone()]);

        let put = PutItemRequest::try_from(json!({
            "TableName": table.as_ref(),
            "Item": {"pk": {"S": "customer-1"}}
        }))
        .unwrap();
        store.operations.put_item(put).await.unwrap();
        let get = GetItemRequest::try_from(json!({
            "TableName": table.as_ref(),
            "Key": {"pk": {"S": "customer-1"}}
        }))
        .unwrap();
        let fetched = store.operations.get_item(get).await.unwrap();
        assert_eq!(
            serde_json::to_value(fetched).unwrap(),
            json!({"Item": {"pk": {"S": "customer-1"}}})
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Business and format rules: a new GSI is published in table descriptions and
// accepts a query.
#[tokio::test]
async fn given_table_with_gsi_when_created_then_active_index_is_described_and_queryable() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        let request = CreateTableRequest::try_from(json!({
            "TableName": table.as_ref(),
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": "ByGroup",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        let created = observe(store.operations.create_table(request)).await;
        created.assert_no_warning_or_error();
        let description = created.result.unwrap().table_description;
        let indexes = description.global_secondary_indexes.as_ref().unwrap();
        assert_eq!(indexes.len(), 1);
        let index_arn = format!("{}/index/ByGroup", description.table_arn);
        // AWS P13: the CreateTable response shows the index CREATING without
        // `Backfilling`; DescribeTable then shows it ACTIVE. Capacity is
        // intentionally unsupported, so no `ProvisionedThroughput`.
        let mut expected = json!({
            "IndexName": "ByGroup",
            "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "IndexStatus": "CREATING",
            "IndexSizeBytes": 0,
            "ItemCount": 0,
            "IndexArn": index_arn
        });
        assert_eq!(serde_json::to_value(&indexes[0]).unwrap(), expected);

        let described = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .unwrap();
        expected["IndexStatus"] = json!("ACTIVE");
        assert_eq!(
            serde_json::to_value(described.table.global_secondary_indexes).unwrap(),
            json!([expected]),
        );

        let query = QueryRequest::try_from(json!({
            "TableName": table.as_ref(),
            "IndexName": "ByGroup",
            "KeyConditionExpression": "gpk = :group",
            "ExpressionAttributeValues": {":group": {"S": "group-1"}}
        }))
        .unwrap();
        let queried = store.operations.query(query).await.unwrap();
        assert_eq!(
            serde_json::to_value(queried).unwrap(),
            json!({
                "Items": [], "Count": 0, "ScannedCount": 0
            })
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Boundary and validation rules from the Cucumber CreateTable matrix: an
// omitted capacity is zero, while a capacity above 32 is rejected before I/O.
#[tokio::test]
async fn given_default_and_oversized_indexer_capacity_when_tables_are_created_then_zero_is_reported_and_invalid_request_does_no_io()
 {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = unique_table_name();
        let valid_request = CreateTableRequest::try_from(json!({
            "TableName": table.as_ref(),
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap();
        let created = observe(store.operations.create_table(valid_request)).await;
        created.assert_no_warning_or_error();
        let span = created.one_span_with("dynamo_operation", &[("operation", "CreateTable")]);
        assert_eq!(span.fields.len(), 1);
        assert_eq!(
            serde_json::to_value(created.result.unwrap()).unwrap()["TableDescription"]
                ["MaxIndexers"],
            0,
        );

        let described = store
            .operations
            .describe_table(DescribeTableRequest {
                table_name: table.clone(),
            })
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(described).unwrap()["Table"]["MaxIndexers"],
            0,
        );

        let rejected_name = unique_table_name();
        let rejected = observe(async {
            CreateTableRequest::try_from(json!({
                "TableName": rejected_name.as_ref(),
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST",
                "MaxIndexers": 33
            }))
        })
        .await;
        rejected.assert_no_warning_or_error();
        rejected.assert_database_calls_exact(&[]);
        assert_eq!(
            rejected.result.unwrap_err(),
            "Invalid request format: MaxIndexers:too_many",
        );

        let listed = store
            .operations
            .list_tables(ListTablesRequest {
                exclusive_start_table_name: None,
                limit: None,
            })
            .await
            .unwrap();
        assert_eq!(listed.table_names, vec![table]);
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn given_native_create_with_invalid_index_schema_when_executed_then_catalog_remains_absent()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let result = async {
        for invalid in ["empty-index", "two-hash-keys", "duplicate-definitions"] {
            let table = unique_table_name();
            let mut request = super::test_support::hash_table_request(table.clone());
            let key = storage_types::KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: storage_types::KeyType::Hash,
            };
            let schema = if invalid == "empty-index" {
                Vec::new()
            } else {
                vec![key.clone(), key]
            };
            if invalid == "duplicate-definitions" {
                request
                    .attribute_definitions
                    .push(request.attribute_definitions[0].clone());
            } else {
                request.global_secondary_indexes =
                    Some(vec![storage_types::CreateGlobalSecondaryIndex {
                        index_name: storage_types::IndexName::new("invalid-index"),
                        key_schema: schema,
                        projection: storage_types::Projection {
                            projection_type: Some(storage_types::ProjectionType::All),
                            non_key_attributes: None,
                        },
                        provisioned_throughput: None,
                    }]);
            }
            let Err(error) = store.operations.create_table(request).await else {
                anyhow::bail!("{invalid} was accepted");
            };
            anyhow::ensure!(
                matches!(
                    error.as_ref(),
                    storage_types::StorageEnum::Validation { .. }
                ),
                "unexpected creation error: {error}"
            );
            let Err(error) = store
                .operations
                .describe_table(DescribeTableRequest { table_name: table })
                .await
            else {
                anyhow::bail!("invalid schema left a catalog row");
            };
            anyhow::ensure!(
                matches!(
                    error.as_ref(),
                    storage_types::StorageEnum::TableNotFound { .. }
                ),
                "unexpected description error: {error}"
            );
        }
        Ok(())
    }
    .await;
    store.finish().await;
    result
}

#[tokio::test]
async fn given_partial_statistics_walk_when_reopened_then_only_complete_estimates_are_published() {
    use storage_provider::table_statistics::StatisticsCursor;

    let store = TestStore::new_durable().await;
    let table = unique_table_name();
    let request = CreateTableRequest::try_from(json!({
        "TableName":table.as_ref(),"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"gpk","AttributeType":"S"}],
        "GlobalSecondaryIndexes":[{"IndexName":"ByGroup","KeySchema":[{"AttributeName":"gpk","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}]
    })).unwrap();
    store.operations.create_table(request).await.unwrap();
    let describe = || DescribeTableRequest {
        table_name: table.clone(),
    };
    for n in 0..70 {
        let mut item = json!({"pk":{"S":format!("{n:02}")},"data":{"S":"payload"}});
        if n % 2 == 0 {
            item["gpk"] = json!({"S":"k"});
        }
        store
            .operations
            .put_item(
                PutItemRequest::try_from(json!({"TableName":table.as_ref(),"Item":item})).unwrap(),
            )
            .await
            .unwrap();
    }
    let mut cursor = store
        .maintenance
        .advance_table_statistics(StatisticsCursor::NextTable(None))
        .await
        .unwrap()
        .unwrap();
    let before = store
        .operations
        .describe_table(describe())
        .await
        .unwrap()
        .table;
    assert_eq!(before.item_count, 0);
    let persisted = serde_json::to_vec(&cursor).unwrap();
    let store = store.reopen().await;
    cursor = serde_json::from_slice(&persisted).unwrap();
    for _ in 0..12 {
        match store
            .maintenance
            .advance_table_statistics(cursor)
            .await
            .unwrap()
        {
            Some(next) => cursor = next,
            None => break,
        }
    }
    let after = store
        .operations
        .describe_table(describe())
        .await
        .unwrap()
        .table;
    assert_eq!(after.item_count, 70);
    // 100 bytes of index/storage overhead per entry, plus UTF-8 names and
    // values.
    assert_eq!(
        after.table_size_bytes,
        70 * (100 + 2 + 2 + 4 + 7) + 35 * (3 + 1)
    );
    let indexes = after.global_secondary_indexes.unwrap();
    assert_eq!(indexes[0].item_count, Some(35));
    assert_eq!(
        indexes[0].index_size_bytes,
        Some(35 * (100 + 2 + 2 + 3 + 1))
    );
    store.finish().await;
}

#[tokio::test]
async fn given_table_recreated_during_statistics_refresh_when_old_cursor_resumes_then_only_replacement_is_counted()
 {
    use storage_provider::table_statistics::StatisticsCursor;
    let store = TestStore::new().await;
    let table = unique_table_name();
    let create = || {
        CreateTableRequest::try_from(json!({
            "TableName":table.as_ref(), "BillingMode":"PAY_PER_REQUEST",
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
            "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]
        }))
        .unwrap()
    };
    let put = |key: &str| {
        PutItemRequest::try_from(json!({"TableName":table.as_ref(),"Item":{"pk":{"S":key}}}))
            .unwrap()
    };
    store.operations.create_table(create()).await.unwrap();
    for n in 0..66 {
        store
            .operations
            .put_item(put(&format!("old-{n}")))
            .await
            .unwrap();
    }
    let old_cursor = store
        .maintenance
        .advance_table_statistics(StatisticsCursor::NextTable(None))
        .await
        .unwrap()
        .unwrap();
    store
        .operations
        .delete_table(storage_types::DeleteTableRequest {
            table_name: table.clone(),
        })
        .await
        .unwrap();
    store.operations.create_table(create()).await.unwrap();
    store.operations.put_item(put("new")).await.unwrap();
    let mut cursor = Some(old_cursor);
    for _ in 0..6 {
        let Some(previous) = cursor else { break };
        cursor = store
            .maintenance
            .advance_table_statistics(previous)
            .await
            .unwrap();
    }
    assert!(cursor.is_none());
    let replacement = store
        .operations
        .describe_table(DescribeTableRequest { table_name: table })
        .await
        .unwrap()
        .table;
    assert_eq!(replacement.item_count, 1);
    assert_eq!(replacement.table_size_bytes, 105);
    store.finish().await;
}
