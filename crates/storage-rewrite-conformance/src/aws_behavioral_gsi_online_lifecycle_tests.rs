//! Exact online-index lifecycle controls from the pinned AWS behavioral
//! scripts.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_index_estate_tests::{create_estate, index_page},
    aws_behavioral_item_a_tests::{assert_ok, call},
    gsi_lifecycle_tests::finish_backfill,
    test_support::TestStore,
};

fn base_estate() -> Value {
    json!({"create":{"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"},"items":[]})
}

async fn describe(store: &TestStore, table: &str) -> Value {
    assert_ok(call(store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone()
}

/// check_composite_gsi_omits_item_missing_only_the_sort_key.py:69,86,93.
#[tokio::test]
async fn given_composite_gsi_when_only_sort_key_is_missing_then_query_and_scan_omit_the_base_item()
{
    let store = TestStore::new().await;
    let missing = json!({"pk":{"S":"no-sort"},"sk":{"S":"1"},"gpk":{"S":"group-A"}});
    let full = json!({"pk":{"S":"full"},"sk":{"S":"1"},"gpk":{"S":"group-A"},"gsk":{"S":"a"}});
    let estate = json!({"create":{"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gpk","AttributeType":"S"},{"AttributeName":"gsk","AttributeType":"S"}],"GlobalSecondaryIndexes":[{"IndexName":"gsi-1","KeySchema":[{"AttributeName":"gpk","KeyType":"HASH"},{"AttributeName":"gsk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],"BillingMode":"PAY_PER_REQUEST"},"items":[]});
    let table = create_estate(&store, &estate).await;
    for item in [&missing, &full] {
        assert_ok(call(&store, "PutItem", json!({"TableName":table,"Item":item})).await);
    }
    let base = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    let mut ids: Vec<_> = base["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["pk"]["S"].as_str().unwrap())
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["full", "no-sort"]);
    let query=index_page(&store,"Query",json!({"TableName":table,"IndexName":"gsi-1","KeyConditionExpression":"gpk = :g","ExpressionAttributeValues":{":g":{"S":"group-A"}}}),1).await;
    let scan = index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"gsi-1"}),
        1,
    )
    .await;
    assert_eq!(query["Items"], json!([full]));
    assert_eq!(scan["Items"], json!([full]));
    store.finish().await;
}

/// check_on_demand_table_accepts_a_new_index_with_no_throughput.py:49,50,54.
#[tokio::test]
async fn given_on_demand_table_when_index_added_without_throughput_then_description_starts_creating()
 {
    let store = TestStore::new().await;
    let table = create_estate(&store, &base_estate()).await;
    assert_ok(call(&store,"UpdateTable",json!({"TableName":table,"AttributeDefinitions":[{"AttributeName":"g1","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"idx1","KeySchema":[{"AttributeName":"g1","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]})).await);
    let desc = describe(&store, &table).await;
    let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
    assert_eq!(
        indexes
            .iter()
            .map(|i| i["IndexName"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["idx1"]
    );
    assert_eq!(indexes[0]["IndexStatus"], "CREATING");
    assert_eq!(desc["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST");
    store.finish().await;
}

/// check_online_gsi_add_echoes_include_projection_with_composite_key.py:86,90,
/// 103,107.
#[tokio::test]
async fn given_existing_item_when_composite_include_index_added_then_metadata_and_backfilled_projection_match()
 {
    let store = TestStore::new().await;
    let table = create_estate(&store, &base_estate()).await;
    assert_ok(call(&store,"PutItem",json!({"TableName":table,"Item":{"pk":{"S":"p"},"g1":{"S":"a1"},"g2":{"S":"a2"},"extra":{"S":"EX"},"excluded":{"S":"NO"}}})).await);
    let schema =
        json!([{"AttributeName":"g1","KeyType":"HASH"},{"AttributeName":"g2","KeyType":"RANGE"}]);
    let projection = json!({"ProjectionType":"INCLUDE","NonKeyAttributes":["extra"]});
    assert_ok(call(&store,"UpdateTable",json!({"TableName":table,"AttributeDefinitions":[{"AttributeName":"g1","AttributeType":"S"},{"AttributeName":"g2","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gsi-include-composite","KeySchema":schema,"Projection":projection}}]})).await);
    finish_backfill(&store, 8).await.unwrap();
    let desc = describe(&store, &table).await;
    let index = &desc["GlobalSecondaryIndexes"][0];
    assert_eq!(index["IndexStatus"], "ACTIVE");
    assert_eq!(index["Projection"], projection);
    assert_eq!(index["KeySchema"], schema);
    let page=index_page(&store,"Query",json!({"TableName":table,"IndexName":"gsi-include-composite","KeyConditionExpression":"g1 = :g1 AND g2 = :g2","ExpressionAttributeValues":{":g1":{"S":"a1"},":g2":{"S":"a2"}}}),1).await;
    let item = &page["Items"][0];
    let mut names: Vec<_> = item
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    names.sort();
    assert_eq!(names, vec!["extra", "g1", "g2", "pk"]);
    assert_eq!(item["extra"], json!({"S":"EX"}));
    store.finish().await;
}

/// check_update_table_gsi_add_drops_unused_attribute_definition_in_the_response.py:94,101,120.
#[tokio::test]
async fn given_unused_new_definition_when_index_added_then_immediate_and_settled_metadata_drop_it_and_query_serves()
 {
    let store = TestStore::new().await;
    let table = create_estate(&store, &base_estate()).await;
    let response=assert_ok(call(&store,"UpdateTable",json!({"TableName":table,"AttributeDefinitions":[{"AttributeName":"g1","AttributeType":"S"},{"AttributeName":"unused","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"gsi-main","KeySchema":[{"AttributeName":"g1","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]})).await);
    let definitions = |table: &Value| -> std::collections::BTreeMap<String, String> {
        table["AttributeDefinitions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| {
                (
                    a["AttributeName"].as_str().unwrap().to_owned(),
                    a["AttributeType"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let immediate = definitions(&response["TableDescription"]);
    assert_eq!(
        immediate,
        std::collections::BTreeMap::from([
            ("pk".to_owned(), "S".to_owned()),
            ("g1".to_owned(), "S".to_owned())
        ])
    );
    finish_backfill(&store, 8).await.unwrap();
    let settled = describe(&store, &table).await;
    assert_eq!(
        settled["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "ACTIVE"
    );
    assert_eq!(definitions(&settled), immediate);
    let item = json!({"pk":{"S":"row-1"},"g1":{"S":"alpha"}});
    assert_ok(call(&store, "PutItem", json!({"TableName":table,"Item":item})).await);
    let found=index_page(&store,"Query",json!({"TableName":table,"IndexName":"gsi-main","KeyConditionExpression":"g1 = :v","ExpressionAttributeValues":{":v":{"S":"alpha"}}}),1).await;
    assert_eq!(found["Items"], json!([item]));
    store.finish().await;
}
