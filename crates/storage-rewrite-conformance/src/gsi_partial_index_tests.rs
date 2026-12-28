//! A KEYS_ONLY GSI applies its projection before FilterExpression and
//! consumed capacity.

use serde_json::{Value, json};
use storage_types::{CreateTableRequest, PutItemRequest, QueryRequest, ScanRequest};

use super::test_support::TestStore;

fn request<T>(value: Value) -> T
where
    T: TryFrom<Value>,
    T::Error: std::fmt::Debug,
{
    T::try_from(value).expect("valid GSI request")
}

/// Table `table` with GSI `by_g` (`g` HASH, `s` RANGE, `KEYS_ONLY`).
async fn create_keys_only_table(store: &TestStore, table: &str) {
    store
        .operations
        .create_table(request::<CreateTableRequest>(json!({
            "TableName": table,
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "s", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "GlobalSecondaryIndexes": [{
                "IndexName": "by_g",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "s", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        })))
        .await
        .expect("create KEYS_ONLY GSI table");
}

async fn put(store: &TestStore, table: &str, item: Value) {
    store
        .operations
        .put_item(request::<PutItemRequest>(
            json!({"TableName": table, "Item": item}),
        ))
        .await
        .expect("put GSI item");
}

/// AWS probe (2026-11-13,
/// `docs/evidence/gsi-filter-aws-probe.md`): a Scan filter on
/// an attribute the index does not project sees the projected index item, so
/// the attribute is missing. `payload = :p` returns no items and
/// `attribute_not_exists(payload)` returns the item; both scan the one index
/// item.
#[tokio::test]
async fn given_keys_only_gsi_when_scan_filter_reads_unprojected_attribute_then_attribute_is_missing()
 {
    let store = TestStore::new().await;
    let table = "gsi_keys_only_scan_filter";
    create_keys_only_table(&store, table).await;
    put(
        &store,
        table,
        json!({
            "pk": {"S": "item"}, "g": {"S": "g"}, "s": {"S": "1"},
            "payload": {"S": "x"}
        }),
    )
    .await;
    let scan = |filter: &str, values: Option<Value>| {
        let mut body = json!({
            "TableName": table,
            "IndexName": "by_g",
            "FilterExpression": filter
        });
        if let Some(values) = values {
            body["ExpressionAttributeValues"] = values;
        }
        store.operations.scan(request::<ScanRequest>(body))
    };
    let equal = scan("payload = :p", Some(json!({":p": {"S": "x"}})))
        .await
        .expect("a Scan filter on an unprojected attribute is accepted");
    assert_eq!(equal.count, 0);
    assert_eq!(equal.scanned_count, 1);
    assert_eq!(equal.items.unwrap_or_default().len(), 0);
    let missing = scan("attribute_not_exists(payload)", None)
        .await
        .expect("attribute_not_exists on an unprojected attribute is accepted");
    assert_eq!(missing.count, 1);
    assert_eq!(missing.scanned_count, 1);
    let response = serde_json::to_value(&missing).expect("response json");
    assert_eq!(
        response["Items"],
        json!([{"pk": {"S": "item"}, "g": {"S": "g"}, "s": {"S": "1"}}])
    );
    store.finish().await;
}

/// AWS probe (2026-11-13): a Query filter on an attribute the index does
/// not project is rejected before the read.
#[tokio::test]
async fn given_keys_only_gsi_when_query_filter_reads_unprojected_attribute_then_rejected() {
    let store = TestStore::new().await;
    let table = "gsi_keys_only_query_filter";
    create_keys_only_table(&store, table).await;
    for filter in ["payload = :p", "attribute_not_exists(payload)"] {
        let mut values = json!({":g": {"S": "g"}});
        if filter.contains(":p") {
            values[":p"] = json!({"S": "x"});
        }
        let error = store
            .operations
            .query(request::<QueryRequest>(json!({
                "TableName": table,
                "IndexName": "by_g",
                "KeyConditionExpression": "g = :g",
                "FilterExpression": filter,
                "ExpressionAttributeValues": values
            })))
            .await
            .expect_err("a Query filter on an unprojected attribute is rejected");
        assert_eq!(
            error.to_string(),
            "One or more parameter values were invalid: Secondary index by_g does not project one \
             or more filter attributes: [payload]",
            "{filter}"
        );
    }
    store.finish().await;
}

/// Experiment (h): the GSI page returns the projected item, and the
/// consumed capacity is the zero shape.
#[tokio::test]
async fn given_keys_only_gsi_when_filter_reads_projected_attribute_then_zero_capacity() {
    let store = TestStore::new().await;
    let table = "gsi_keys_only_filter";
    create_keys_only_table(&store, table).await;
    put(
        &store,
        table,
        json!({
            "pk": {"S": "item"}, "g": {"S": "g"}, "s": {"S": "1"},
            "payload": {"S": "x".repeat(10_000)}
        }),
    )
    .await;
    let response = store
        .operations
        .query(request::<QueryRequest>(json!({
            "TableName": table,
            "IndexName": "by_g",
            "KeyConditionExpression": "g = :g",
            "FilterExpression": "pk = :other",
            "ExpressionAttributeValues": {":g": {"S": "g"}, ":other": {"S": "2"}},
            "ReturnConsumedCapacity": "TOTAL"
        })))
        .await
        .expect("filtered KEYS_ONLY query");
    assert_eq!(response.count, 0);
    assert_eq!(response.scanned_count, 1);
    let capacity =
        serde_json::to_value(&response).expect("response json")["ConsumedCapacity"].take();
    assert_eq!(
        capacity["CapacityUnits"],
        json!(0.0),
        "consumed capacity is always zero: {capacity}"
    );
    let unfiltered = store
        .operations
        .query(request::<QueryRequest>(json!({
            "TableName": table,
            "IndexName": "by_g",
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": "g"}}
        })))
        .await
        .expect("KEYS_ONLY query");
    let response = serde_json::to_value(&unfiltered).expect("response json");
    assert_eq!(
        response["Items"],
        json!([{"pk": {"S": "item"}, "g": {"S": "g"}, "s": {"S": "1"}}])
    );
    store.finish().await;
}
