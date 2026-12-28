//! Remaining ordinary GSI read assertions from the pinned AWS behavioral
//! scripts.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_index_estate_tests::{create_estate, index_page},
    aws_behavioral_item_a_tests::{assert_ok, assert_validation, call, get},
    test_support::TestStore,
};

fn read_estate(projection: Value, item: Value) -> Value {
    json!({"create":{
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gsi1pk","AttributeType":"S"}],
        "GlobalSecondaryIndexes":[{"IndexName":"gsi1","KeySchema":[{"AttributeName":"gsi1pk","KeyType":"HASH"}],"Projection":projection}],
        "BillingMode":"PAY_PER_REQUEST"
    },"items":[item]})
}

fn query_request(table: &str) -> Value {
    json!({"TableName":table,"IndexName":"gsi1","KeyConditionExpression":"gsi1pk = :g","ExpressionAttributeValues":{":g":{"S":"A"}}})
}

fn assert_no_page(reply: &(u16, Value), message: &str) {
    assert_validation(reply, message);
    assert!(reply.1.get("Items").is_none());
    assert!(reply.1.get("Count").is_none());
}

/// check_ddbgsi_scan_consistent_read_on_an_index_rejected_while_base_scan_succeeds.py.
#[tokio::test]
async fn given_global_index_when_scanned_consistently_then_rejection_preserves_base_and_index_rows()
{
    let store = TestStore::new().await;
    let item = json!({"pk":{"S":"ITEM#1"},"sk":{"S":"S1"},"gsi1pk":{"S":"BUCKET#A"},"body":{"S":"payload"}});
    let table = create_estate(
        &store,
        &read_estate(json!({"ProjectionType":"ALL"}), item.clone()),
    )
    .await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(
        description["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "ACTIVE"
    );
    let base = json!({"TableName":table,"ConsistentRead":true});
    let index = json!({"TableName":table,"IndexName":"gsi1"});
    assert_eq!(
        assert_ok(call(&store, "Scan", base.clone()).await)["Items"],
        json!([item])
    );
    assert_eq!(
        index_page(&store, "Scan", index.clone(), 1).await["Items"],
        json!([item])
    );
    let mut rejected = index.clone();
    rejected["ConsistentRead"] = json!(true);
    assert_no_page(
        &call(&store, "Scan", rejected).await,
        "Consistent reads are not supported on global secondary indexes",
    );
    for request in [base, index] {
        assert_eq!(
            assert_ok(call(&store, "Scan", request).await)["Items"],
            json!([item])
        );
    }
    store.finish().await;
}

/// check_gsi_consistent_read_rejected_while_lsi_consistent_read_succeeds.py;
/// ordinary GSI arm only.
#[tokio::test]
async fn given_global_index_when_queried_consistently_then_error_has_no_items_and_eventual_query_succeeds()
 {
    let store = TestStore::new().await;
    let item = json!({"pk":{"S":"PART#1"},"sk":{"S":"S1"},"lsi_sk":{"S":"L1"},"gsi1pk":{"S":"A"}});
    let table = create_estate(
        &store,
        &read_estate(json!({"ProjectionType":"ALL"}), item.clone()),
    )
    .await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(
        description["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "ACTIVE"
    );
    let mut request = query_request(&table);
    request["ConsistentRead"] = json!(true);
    assert_no_page(
        &call(&store, "Query", request).await,
        "Consistent reads are not supported on global secondary indexes",
    );
    assert_eq!(
        index_page(&store, "Query", query_request(&table), 1).await["Items"],
        json!([item])
    );
    store.finish().await;
}

/// check_gsi_query_omits_attributes_the_projection_excludes.py.
#[tokio::test]
async fn given_include_projection_when_querying_then_excluded_attribute_stays_on_base_and_explicit_request_is_refused()
 {
    let store = TestStore::new().await;
    let item = json!({"pk":{"S":"CUSTOMER#1"},"sk":{"S":"S1"},"gsi1pk":{"S":"A"},"kept":{"S":"yes"},"dropped":{"S":"no"}});
    let table = create_estate(
        &store,
        &read_estate(
            json!({"ProjectionType":"INCLUDE","NonKeyAttributes":["kept"]}),
            item.clone(),
        ),
    )
    .await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(
        description["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "ACTIVE"
    );
    let mut projected = item.clone();
    projected.as_object_mut().unwrap().remove("dropped");
    assert_eq!(
        index_page(&store, "Query", query_request(&table), 1).await["Items"],
        json!([projected])
    );
    assert_eq!(
        get(&store, &table, json!({"pk":item["pk"],"sk":item["sk"]})).await,
        Some(item)
    );
    let mut request = query_request(&table);
    request["ProjectionExpression"] = json!("pk, dropped");
    assert_no_page(
        &call(&store, "Query", request).await,
        "One or more parameter values were invalid: Global secondary index gsi1 does not project \
         [dropped]",
    );
    store.finish().await;
}

/// check_ddbgsi_query_filter_on_a_non_projected_attribute_rejected_while_scan_matches_nothing.py; GSI arm.
#[tokio::test]
async fn given_excluded_attribute_when_filtering_then_query_rejects_and_index_scan_is_empty_while_base_matches()
 {
    let store = TestStore::new().await;
    let item = json!({"pk":{"S":"ITEM#1"},"sk":{"S":"S1"},"gsi1pk":{"S":"A"},"lsk":{"S":"L1"},"kept":{"S":"projected-value"},"dropped":{"S":"excluded-value"}});
    let table = create_estate(
        &store,
        &read_estate(
            json!({"ProjectionType":"INCLUDE","NonKeyAttributes":["kept"]}),
            item.clone(),
        ),
    )
    .await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(
        description["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "ACTIVE"
    );
    let mut request = query_request(&table);
    request["FilterExpression"] = json!("kept = :k");
    request["ExpressionAttributeValues"][":k"] = json!({"S":"projected-value"});
    let kept = index_page(&store, "Query", request, 1).await;
    assert_eq!(kept["Items"][0]["pk"], item["pk"]);
    assert!(kept["Items"][0].get("dropped").is_none());
    let mut request = query_request(&table);
    request["FilterExpression"] = json!("dropped = :d");
    request["ExpressionAttributeValues"][":d"] = json!({"S":"excluded-value"});
    assert_no_page(
        &call(&store, "Query", request).await,
        "One or more parameter values were invalid: Secondary index gsi1 does not project one or \
         more filter attributes: [dropped]",
    );
    let mut scan = json!({"TableName":table,"IndexName":"gsi1","FilterExpression":"dropped = :d","ExpressionAttributeValues":{":d":{"S":"excluded-value"}}});
    let page = assert_ok(call(&store, "Scan", scan.clone()).await);
    assert_eq!(page["Items"], json!([]));
    assert_eq!(page["ScannedCount"], 1);
    scan.as_object_mut().unwrap().remove("IndexName");
    scan["ConsistentRead"] = json!(true);
    assert_eq!(
        assert_ok(call(&store, "Scan", scan).await)["Items"],
        json!([item])
    );
    store.finish().await;
}

/// check_gsi_hash_only_query_orders_by_two_range_keys_sparse_range_item_excluded.py.
#[tokio::test]
async fn given_two_index_range_keys_when_querying_hash_only_then_schema_order_and_sparse_exclusion_hold()
 {
    let store = TestStore::new().await;
    let schema = json!([{"AttributeName":"gpk","KeyType":"HASH"},{"AttributeName":"gsk1","KeyType":"RANGE"},{"AttributeName":"gsk2","KeyType":"RANGE"}]);
    let mut items = Vec::new();
    for (pk, first, second) in [
        ("p1", "a", "x"),
        ("p2", "a", "y"),
        ("p3", "b", "x"),
        ("p5", "c", "y"),
    ] {
        items.push(json!({"pk":{"S":pk},"gpk":{"S":"g1"},"gsk1":{"S":first},"gsk2":{"S":second}}));
    }
    let sparse = json!({"pk":{"S":"p4"},"gpk":{"S":"g1"},"gsk1":{"S":"b"}});
    items.push(sparse.clone());
    let estate = json!({"create":{"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"gpk","AttributeType":"S"},{"AttributeName":"gsk1","AttributeType":"S"},{"AttributeName":"gsk2","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"by-group","KeySchema":schema,"Projection":{"ProjectionType":"ALL"}}]},"items":items});
    let table = create_estate(&store, &estate).await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(
        description["Table"]["GlobalSecondaryIndexes"][0]["KeySchema"],
        schema
    );
    let query = json!({"TableName":table,"IndexName":"by-group","KeyConditionExpression":"gpk = :g","ExpressionAttributeValues":{":g":{"S":"g1"}}});
    let page = index_page(&store, "Query", query, 4).await;
    let pks: Vec<&str> = page["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["pk"]["S"].as_str().unwrap())
        .collect();
    assert_eq!(pks, ["p1", "p2", "p3", "p5"]);
    assert!(page.get("LastEvaluatedKey").is_none());
    let page = index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"by-group"}),
        4,
    )
    .await;
    let mut pks: Vec<&str> = page["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["pk"]["S"].as_str().unwrap())
        .collect();
    pks.sort();
    assert_eq!(pks, ["p1", "p2", "p3", "p5"]);
    assert!(page.get("LastEvaluatedKey").is_none());
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"p4"}})).await,
        Some(sparse)
    );
    store.finish().await;
}
