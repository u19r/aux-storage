//! Write observations match physical keys independently of wire encoding.

use serde_json::json;
use storage_types::{
    BatchWriteItemRequest, CreateTableRequest, GetItemRequest, PutItemRequest,
    TransactWriteItemsRequest, UpdateItemRequest,
};

use super::test_support::{TestStore, unique_table_name};

#[tokio::test]
async fn given_unpadded_binary_key_when_item_is_replaced_then_observation_matches_native_key()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let table = unique_table_name();
        fixture
            .operations
            .create_table(
                CreateTableRequest::try_from(json!({
                    "TableName": table,
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "B"}],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "BillingMode": "PAY_PER_REQUEST"
                }))
                .unwrap(),
            )
            .await?;
        for value in ["before", "after"] {
            fixture
                .operations
                .put_item(
                    PutItemRequest::try_from(json!({
                        "TableName": table, "Item": {"pk": {"B": "YQ"}, "value": {"S": value}}
                    }))
                    .unwrap(),
                )
                .await?;
        }
        let result = fixture
            .operations
            .get_item(
                GetItemRequest::try_from(json!({
                    "TableName": table, "Key": {"pk": {"B": "YQ"}}, "ConsistentRead": true
                }))
                .unwrap(),
            )
            .await?;
        anyhow::ensure!(serde_json::to_value(result)?["Item"]["value"] == json!({"S": "after"}));
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

/// One binary key and set member has a padded and an unpadded spelling.
#[tokio::test]
async fn given_another_binary_spelling_when_items_are_addressed_then_bytes_identify_them()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    let outcome = async {
        let table = unique_table_name();
        fixture
            .operations
            .create_table(serde_json::from_value::<CreateTableRequest>(json!({
                "TableName": table,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "B"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))?)
            .await?;
        fixture
            .operations
            .put_item(serde_json::from_value::<PutItemRequest>(json!({
                "TableName": table,
                "Item": {"pk": {"B": "YQ=="}, "bins": {"BS": ["YQ=="]}}
            }))?)
            .await?;
        fixture
            .operations
            .update_item(serde_json::from_value::<UpdateItemRequest>(json!({
                "TableName": table,
                "Key": {"pk": {"B": "YQ"}},
                "UpdateExpression": "SET touched = :t",
                "ConditionExpression": "contains(bins, :b)",
                "ExpressionAttributeValues": {":t": {"S": "yes"}, ":b": {"B": "YQ"}}
            }))?)
            .await?;
        let read = fixture
            .operations
            .get_item(serde_json::from_value::<GetItemRequest>(json!({
                "TableName": table, "Key": {"pk": {"B": "YQ"}}, "ConsistentRead": true
            }))?)
            .await?;
        anyhow::ensure!(serde_json::to_value(read)?["Item"]["touched"] == json!({"S": "yes"}));

        let transaction =
            serde_json::from_value::<TransactWriteItemsRequest>(json!({"TransactItems": [
                {"Put": {"TableName": table, "Item": {"pk": {"B": "ZA"}}}},
                {"Delete": {"TableName": table, "Key": {"pk": {"B": "ZA=="}}}}
            ]}));
        let rejected = match transaction {
            Ok(request) => fixture
                .operations
                .transact_write_items(request)
                .await
                .err()
                .map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        anyhow::ensure!(
            rejected.is_some_and(|error| error.contains("multiple operations on one item"))
        );

        let batch = serde_json::from_value::<BatchWriteItemRequest>(
            json!({"RequestItems": {table.to_string(): [
                {"PutRequest": {"Item": {"pk": {"B": "Yw=="}}}},
                {"PutRequest": {"Item": {"pk": {"B": "Yw"}}}}
            ]}}),
        );
        let rejected = match batch {
            Ok(request) => fixture
                .operations
                .batch_write_item(request)
                .await
                .err()
                .map(|error| error.to_string()),
            Err(error) => Some(error.to_string()),
        };
        anyhow::ensure!(
            rejected.is_some_and(|error| error.contains("list of item keys contains duplicates"))
        );
        // Non-zero trailing bits would be a second text for one byte.
        let loose = serde_json::from_value::<GetItemRequest>(json!({
            "TableName": table, "Key": {"pk": {"B": "YR=="}}
        }));
        let refused = match loose {
            Ok(request) => fixture.operations.get_item(request).await.is_err(),
            Err(_) => true,
        };
        anyhow::ensure!(refused, "non-canonical Base64 was accepted");
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}
