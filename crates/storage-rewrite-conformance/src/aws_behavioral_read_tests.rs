//! AWS emulator behavioural suite ports.
//!
//! Query and Scan behaviour: key conditions, ordering, paging, filters,
//! projections and index reads. Expected values are AWS's, taken from the
//! scripts of `behavioral/dynamodb`; capacity values, legacy `QueryFilter` /
//! `ScanFilter` / `KeyConditions` and local secondary indexes are out of scope
//! (`writing/dynamodb_parity.md`, Query, Scan and Local secondary indexes).

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::{Value, json};
use storage_types::{
    CreateTableRequest, DeleteItemRequest, DeleteTableRequest, DescribeTableRequest,
    GetItemRequest, PutItemRequest, QueryRequest, ScanRequest,
};

use crate::test_support::{TestStore, unique_table_name};

const ONE_MB: usize = 1024 * 1024;

#[derive(Debug)]
struct Failure {
    kind: String,
    message: String,
}

fn failure_from_body(body: &Value) -> Failure {
    let kind = body["__type"].as_str().unwrap_or_default();
    let message = body
        .get("message")
        .or_else(|| body.get("Message"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    Failure {
        kind: kind.rsplit('#').next().unwrap_or_default().to_owned(),
        message: message.to_owned(),
    }
}

fn failure<E>(error: E) -> Failure
where http_error::HttpApiError: From<E> {
    let (_status, axum::Json(body)): (_, axum::Json<http_error::ErrorResponse>) =
        http_error::HttpApiError::from(error).into();
    failure_from_body(&serde_json::to_value(body).unwrap())
}

fn parse_failure(message: String) -> Failure {
    Failure {
        kind: "ValidationException".to_owned(),
        message,
    }
}

async fn query(store: &TestStore, request: Value) -> Result<Value, Failure> {
    let request = QueryRequest::try_from(request).map_err(parse_failure)?;
    let response = store.operations.query(request).await.map_err(failure)?;
    Ok(serde_json::to_value(response).unwrap())
}

async fn scan(store: &TestStore, request: Value) -> Result<Value, Failure> {
    let request = ScanRequest::try_from(request).map_err(parse_failure)?;
    let response = store.operations.scan(request).await.map_err(failure)?;
    Ok(serde_json::to_value(response).unwrap())
}

/// Every page of a Query or Scan, following `LastEvaluatedKey`.
async fn pages(store: &TestStore, operation: &str, mut request: Value) -> Vec<Value> {
    let mut out = Vec::new();
    loop {
        let page = if operation == "Query" {
            query(store, request.clone()).await
        } else {
            scan(store, request.clone()).await
        }
        .expect("page succeeds");
        let next = page.get("LastEvaluatedKey").cloned();
        out.push(page);
        match next {
            Some(key) => request["ExclusiveStartKey"] = key,
            None => return out,
        }
        assert!(out.len() < 200, "paging did not terminate");
    }
}

fn items(page: &Value) -> Vec<Value> {
    page["Items"].as_array().cloned().unwrap_or_default()
}

fn all_items(pages: &[Value]) -> Vec<Value> {
    pages.iter().flat_map(items).collect()
}

fn strs(items: &[Value], attribute: &str, kind: &str) -> Vec<String> {
    items
        .iter()
        .map(|item| {
            item[attribute][kind]
                .as_str()
                .expect("attribute")
                .to_owned()
        })
        .collect()
}

fn names(item: &Value) -> Vec<String> {
    let mut names: Vec<String> = item.as_object().unwrap().keys().cloned().collect();
    names.sort();
    names
}

fn expect_failure(label: &str, result: Result<Value, Failure>, kind: &str, message: &str) {
    match result {
        Ok(value) => panic!("{label}: expected {kind} but the call succeeded: {value}"),
        Err(found) => assert_eq!(
            (found.kind.as_str(), found.message.as_str()),
            (kind, message),
            "{label}"
        ),
    }
}

fn gsi(name: &str, keys: &[(&str, &str)], projection: Value) -> Value {
    let key_schema: Vec<Value> = keys
        .iter()
        .map(|(attribute, key_type)| json!({"AttributeName": attribute, "KeyType": key_type}))
        .collect();
    json!({"IndexName": name, "KeySchema": key_schema, "Projection": projection})
}

/// `keys` are `(attribute, type, key type)`; `extra` are index key attributes.
async fn make_table(
    store: &TestStore,
    keys: &[(&str, &str, &str)],
    extra: &[(&str, &str)],
    gsis: Vec<Value>,
) -> String {
    let name = unique_table_name().to_string();
    let mut definitions: Vec<Value> = keys
        .iter()
        .map(|(attribute, kind, _)| json!({"AttributeName": attribute, "AttributeType": kind}))
        .collect();
    definitions.extend(
        extra
            .iter()
            .map(|(attribute, kind)| json!({"AttributeName": attribute, "AttributeType": kind})),
    );
    let key_schema: Vec<Value> = keys
        .iter()
        .map(|(attribute, _, key_type)| json!({"AttributeName": attribute, "KeyType": key_type}))
        .collect();
    let mut request = json!({
        "TableName": name,
        "AttributeDefinitions": definitions,
        "KeySchema": key_schema,
        "BillingMode": "PAY_PER_REQUEST"
    });
    if !gsis.is_empty() {
        request["GlobalSecondaryIndexes"] = Value::Array(gsis);
    }
    store
        .operations
        .create_table(CreateTableRequest::try_from(request).expect("valid CreateTable"))
        .await
        .expect("create table");
    name
}

async fn hash_range(store: &TestStore, sort_type: &str) -> String {
    make_table(
        store,
        &[("pk", "S", "HASH"), ("sk", sort_type, "RANGE")],
        &[],
        vec![],
    )
    .await
}

async fn hash_only(store: &TestStore) -> String {
    make_table(store, &[("pk", "S", "HASH")], &[], vec![]).await
}

async fn put(store: &TestStore, table: &str, item: Value) {
    let request =
        PutItemRequest::try_from(json!({"TableName": table, "Item": item})).expect("valid PutItem");
    store.operations.put_item(request).await.expect("put item");
}

fn item_bytes(item: &Value) -> usize {
    item.as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| name.len() + value["S"].as_str().expect("string attribute").len())
        .sum()
}

fn page_bytes(items: &[Value]) -> usize {
    items.iter().map(item_bytes).sum()
}

/// aux deliberately differs from AWS: AWS includes the item that crosses 1 MB
/// in a page, aux (`RangeReadBudget::admit`) stops before it. A truncated page
/// is therefore the longest prefix within 1 MB: adding the next item exceeds
/// it.
fn assert_maximal_prefix(items: &[Value], next: &Value, page: usize) {
    let total = page_bytes(items);
    assert!(
        total <= ONE_MB,
        "page {page} holds {total} bytes, over the 1 MB budget"
    );
    let with_next = total + item_bytes(next);
    assert!(
        with_next > ONE_MB,
        "page {page} stopped early: the next item would still fit ({with_next} bytes)"
    );
}

fn key_of(item: &Value) -> Value {
    json!({"pk": item["pk"], "sk": item["sk"]})
}

macro_rules! store_test {
    (#[ignore = $reason:literal] $name:ident, |$store:ident| $body:block) => {
        #[tokio::test]
        #[ignore = $reason]
        async fn $name() {
            let $store = TestStore::new().await;
            let outcome = AssertUnwindSafe(async $body).catch_unwind().await;
            $store.finish().await;
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
        }
    };
    ($name:ident, |$store:ident| $body:block) => {
        #[tokio::test]
        async fn $name() {
            let $store = TestStore::new().await;
            let outcome = AssertUnwindSafe(async $body).catch_unwind().await;
            $store.finish().await;
            if let Err(panic) = outcome {
                resume_unwind(panic);
            }
        }
    };
}

// Binary values: 0x01, 0x7f, 0x80, 0xff and 0x80 0x00.
const B_01: &str = "AQ==";
const B_7F: &str = "fw==";
const B_80: &str = "gA==";
const B_FF: &str = "/w==";
const B_80_00: &str = "gAA=";

// AWS behavioural:
// check_all_projected_attributes_select_serves_include_index_projection.py,
// check_gsi_projection_include.py,
// check_include_projection_governs_index_reads_on_lsi_and_gsi.py (GSI parts
// only; local secondary indexes are not implemented).
store_test!(
    given_include_and_keys_only_gsis_when_queried_and_scanned_then_only_projected_attributes_return,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gi", "S"), ("gk", "S")],
            vec![
                gsi(
                    "include-gsi",
                    &[("gi", "HASH")],
                    json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept_g"]}),
                ),
                gsi(
                    "keys-only-gsi",
                    &[("gk", "HASH")],
                    json!({"ProjectionType": "KEYS_ONLY"}),
                ),
            ],
        )
        .await;
        put(
            &store,
            &table,
            json!({
                "pk": {"S": "p"}, "sk": {"S": "s"}, "gi": {"S": "g"}, "gk": {"S": "kv"},
                "kept_g": {"S": "KG"}, "excluded": {"S": "X"}
            }),
        )
        .await;
        let stored = store.operations.get_item(GetItemRequest::try_from(json!({
            "TableName": table, "Key": {"pk": {"S": "p"}, "sk": {"S": "s"}}, "ConsistentRead": true
        })).unwrap()).await.unwrap();
        assert_eq!(
            serde_json::to_value(stored).unwrap()["Item"]["excluded"],
            json!({"S": "X"})
        );
        let description = store
            .operations
            .describe_table(DescribeTableRequest::try_from(json!({"TableName": table})).unwrap())
            .await
            .unwrap();
        let description = serde_json::to_value(description).unwrap();
        let indexes = description["Table"]["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap();
        for (name, projection) in [
            (
                "include-gsi",
                json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept_g"]}),
            ),
            ("keys-only-gsi", json!({"ProjectionType": "KEYS_ONLY"})),
        ] {
            let index = indexes
                .iter()
                .find(|index| index["IndexName"] == name)
                .unwrap();
            assert_eq!(index["Projection"], projection);
        }
        let base = json!({"TableName": table, "IndexName": "include-gsi"});
        let by_gi = json!({
            "KeyConditionExpression": "gi = :g",
            "ExpressionAttributeValues": {":g": {"S": "g"}}
        });
        let mut selected = base.clone();
        selected["Select"] = json!("ALL_PROJECTED_ATTRIBUTES");
        let mut query_selected = selected.clone();
        query_selected["KeyConditionExpression"] = by_gi["KeyConditionExpression"].clone();
        query_selected["ExpressionAttributeValues"] = by_gi["ExpressionAttributeValues"].clone();
        let mut query_default = base.clone();
        query_default["KeyConditionExpression"] = by_gi["KeyConditionExpression"].clone();
        query_default["ExpressionAttributeValues"] = by_gi["ExpressionAttributeValues"].clone();

        let from_query = query(&store, query_selected).await.unwrap();
        let from_default = query(&store, query_default).await.unwrap();
        let from_scan = scan(&store, selected).await.unwrap();
        for (label, response) in [
            ("Query ALL_PROJECTED_ATTRIBUTES", from_query),
            ("Query default select", from_default),
            ("Scan ALL_PROJECTED_ATTRIBUTES", from_scan),
        ] {
            assert_eq!(response["Count"], 1, "{label}");
            let found = items(&response);
            assert_eq!(found.len(), 1, "{label}");
            assert_eq!(names(&found[0]), ["gi", "kept_g", "pk", "sk"], "{label}");
            assert_eq!(found[0]["kept_g"], json!({"S": "KG"}), "{label}");
        }
        let keys_only_response = query(
            &store,
            json!({
                "TableName": table, "IndexName": "keys-only-gsi",
                "KeyConditionExpression": "gk = :g",
                "ExpressionAttributeValues": {":g": {"S": "kv"}}
            }),
        )
        .await
        .unwrap();
        assert_eq!(keys_only_response["Count"], 1);
        let keys_only = items(&keys_only_response);
        assert_eq!(keys_only.len(), 1);
        assert_eq!(names(&keys_only[0]), ["gk", "pk", "sk"]);
    }
);

// AWS behavioural:
// check_scan_all_projected_attributes_rejects_attributes_to_get.py
store_test!(
    given_include_gsi_when_scan_pairs_all_projected_with_attributes_to_get_then_validation_error,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gi", "S")],
            vec![gsi(
                "include-gsi",
                &[("gi", "HASH")],
                json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}),
            )],
        )
        .await;
        put(
            &store,
            &table,
            json!({
                "pk": {"S": "p"}, "sk": {"S": "s"}, "gi": {"S": "g"},
                "kept": {"S": "K"}, "excluded": {"S": "X"}
            }),
        )
        .await;
        let control = scan(
            &store,
            json!({
                "TableName": table, "IndexName": "include-gsi",
                "Select": "ALL_PROJECTED_ATTRIBUTES"
            }),
        )
        .await
        .unwrap();
        assert_eq!(names(&items(&control)[0]), ["gi", "kept", "pk", "sk"]);
        expect_failure(
            "Select ALL_PROJECTED_ATTRIBUTES with AttributesToGet",
            scan(
                &store,
                json!({
                    "TableName": table, "IndexName": "include-gsi",
                    "Select": "ALL_PROJECTED_ATTRIBUTES", "AttributesToGet": ["kept"]
                }),
            )
            .await,
            "ValidationException",
            "1 validation error detected: Cannot specify the AttributesToGet when choosing to get \
             ALL_PROJECTED_ATTRIBUTES",
        );
    }
);

// AWS behavioural:
// check_scan_select_all_attributes_on_partial_projection_index_rejected.py
store_test!(
    given_partial_projection_gsis_when_scan_selects_all_attributes_then_validation_error_names_the_index,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gk", "S")],
            vec![
                gsi(
                    "keys-only-index",
                    &[("gk", "HASH")],
                    json!({"ProjectionType": "KEYS_ONLY"}),
                ),
                gsi(
                    "include-index",
                    &[("gk", "HASH")],
                    json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["inc"]}),
                ),
            ],
        )
        .await;
        let item = json!({
            "pk": {"S": "P"}, "sk": {"S": "S"}, "gk": {"S": "G"},
            "inc": {"S": "i"}, "body": {"S": "b"}
        });
        put(&store, &table, item.clone()).await;
        for index in ["keys-only-index", "include-index"] {
            expect_failure(
                index,
                scan(
                    &store,
                    json!({"TableName": table, "IndexName": index, "Select": "ALL_ATTRIBUTES"}),
                )
                .await,
                "ValidationException",
                &format!(
                    "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not supported for global secondary index {index} because its projection type is not ALL"
                ),
            );
        }
        let keys = json!({"pk": {"S": "P"}, "sk": {"S": "S"}, "gk": {"S": "G"}});
        let with_inc = json!({
            "pk": {"S": "P"}, "sk": {"S": "S"}, "gk": {"S": "G"}, "inc": {"S": "i"}
        });
        for (index, expected) in [("keys-only-index", keys), ("include-index", with_inc)] {
            let found = scan(
                &store,
                json!({
                    "TableName": table, "IndexName": index,
                    "Select": "ALL_PROJECTED_ATTRIBUTES"
                }),
            )
            .await
            .unwrap();
            assert_eq!(items(&found), [expected], "{index}");
        }
        let full = scan(
            &store,
            json!({"TableName": table, "Select": "ALL_ATTRIBUTES", "ConsistentRead": true}),
        )
        .await
        .unwrap();
        assert_eq!(items(&full), [item]);
    }
);

// AWS behavioural: check_binary_sort_key_orders_by_unsigned_bytes.py
store_test!(
    given_binary_sort_keys_when_queried_then_unsigned_byte_order_holds_in_both_directions,
    |store| {
        let table = hash_range(&store, "B").await;
        for sk in [B_FF, B_80, B_7F, B_01] {
            put(
                &store,
                &table,
                json!({"pk": {"S": "SPAN"}, "sk": {"B": sk}}),
            )
            .await;
        }
        let run = |partition: &'static str,
                   condition: &'static str,
                   forward: bool,
                   high: Option<&'static str>| {
            let mut values = json!({":p": {"S": partition}});
            if let Some(high) = high {
                values[":hi"] = json!({"B": high});
            }
            json!({
                "TableName": table, "KeyConditionExpression": condition,
                "ExpressionAttributeValues": values, "ScanIndexForward": forward,
                "ConsistentRead": true
            })
        };
        let order = [B_01, B_7F, B_80, B_FF];
        for (pivot, forward, expected) in [
            (B_7F, true, vec![B_80, B_FF]),
            (B_7F, false, vec![B_FF, B_80]),
            ("AA==", true, order.to_vec()),
        ] {
            let reply = query(
                &store,
                run("SPAN", "pk = :p AND sk > :hi", forward, Some(pivot)),
            )
            .await
            .unwrap();
            assert_eq!(strs(&items(&reply), "sk", "B"), expected);
        }
        let found = query(&store, run("SPAN", "pk = :p", true, None))
            .await
            .unwrap();
        assert_eq!(strs(&items(&found), "sk", "B"), order);
        let found = query(&store, run("SPAN", "pk = :p", false, None))
            .await
            .unwrap();
        let mut reversed = order;
        reversed.reverse();
        assert_eq!(strs(&items(&found), "sk", "B"), reversed);
        let found = query(
            &store,
            run("SPAN", "pk = :p AND sk <= :hi", true, Some(B_7F)),
        )
        .await
        .unwrap();
        assert_eq!(strs(&items(&found), "sk", "B"), [B_01, B_7F]);
        for sk in [B_80_00, B_80] {
            put(
                &store,
                &table,
                json!({"pk": {"S": "PREFIX"}, "sk": {"B": sk}}),
            )
            .await;
        }
        let found = query(&store, run("PREFIX", "pk = :p", true, None))
            .await
            .unwrap();
        assert_eq!(strs(&items(&found), "sk", "B"), [B_80, B_80_00]);
        let above_prefix = query(
            &store,
            run("PREFIX", "pk = :p AND sk > :hi", true, Some(B_80)),
        )
        .await
        .unwrap();
        assert_eq!(strs(&items(&above_prefix), "sk", "B"), [B_80_00]);
    }
);

// AWS behavioural: check_e2e_event_sourcing.py
store_test!(
    given_ten_events_when_queried_and_paged_then_order_holds_and_deleted_table_is_not_found,
    |store| {
        let table = make_table(
            &store,
            &[("aggregate_id", "S", "HASH"), ("event_id", "S", "RANGE")],
            &[],
            vec![],
        )
        .await;
        let event_types = [
            "order_created",
            "item_added",
            "item_added",
            "item_removed",
            "address_set",
            "item_added",
            "payment_submitted",
            "payment_confirmed",
            "shipped",
            "delivered",
        ];
        for (index, event_type) in event_types.iter().enumerate() {
            put(
                &store,
                &table,
                json!({
                    "aggregate_id": {"S": "order-abc-123"},
                    "event_id": {"S": format!("evt-{index:04}")},
                    "event_type": {"S": event_type},
                    "seq": {"N": index.to_string()}
                }),
            )
            .await;
        }
        let request = json!({
            "TableName": table, "KeyConditionExpression": "aggregate_id = :agg",
            "ExpressionAttributeValues": {":agg": {"S": "order-abc-123"}},
            "ScanIndexForward": true, "ConsistentRead": true
        });
        let found = query(&store, request.clone()).await.unwrap();
        assert_eq!(found["Count"], 10);
        let ids = strs(&items(&found), "event_id", "S");
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(ids, sorted);
        let mut paged = request;
        paged["Limit"] = json!(3);
        let walked = pages(&store, "Query", paged).await;
        assert!(walked.len() >= 3, "got {} pages", walked.len());
        assert_eq!(strs(&all_items(&walked), "event_type", "S"), event_types);

        store
            .operations
            .delete_table(DeleteTableRequest::try_from(json!({"TableName": table})).unwrap())
            .await
            .expect("delete table");
        let described = store
            .operations
            .describe_table(DescribeTableRequest::try_from(json!({"TableName": table})).unwrap())
            .await
            .map(|_| Value::Null)
            .map_err(failure);
        expect_failure(
            "DescribeTable after delete",
            described,
            "ResourceNotFoundException",
            &format!("Requested resource not found: Table: {table} not found"),
        );
        let written = store
            .operations
            .put_item(
                PutItemRequest::try_from(json!({
                    "TableName": table,
                    "Item": {"aggregate_id": {"S": "order-abc-123"}, "event_id": {"S": "evt-post-delete"}}
                }))
                .unwrap(),
            )
            .await
            .map(|_| Value::Null)
            .map_err(failure);
        expect_failure(
            "PutItem after delete",
            written,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
    }
);

// AWS behavioural: check_e2e_paginated_export.py
store_test!(
    given_thirty_items_when_scanned_with_limit_ten_then_every_item_appears_once,
    |store| {
        let table = hash_only(&store).await;
        for index in 0..30 {
            put(
                &store,
                &table,
                json!({"pk": {"S": format!("export-{index:03}")}, "seq": {"N": index.to_string()}}),
            )
            .await;
        }
        let walked = pages(
            &store,
            "Scan",
            json!({"TableName": table, "Limit": 10, "ConsistentRead": true}),
        )
        .await;
        assert!(walked.len() >= 3, "got {} pages", walked.len());
        assert!(walked.iter().all(|page| items(page).len() <= 10));
        let mut keys = strs(&all_items(&walked), "pk", "S");
        keys.sort();
        let expected: Vec<String> = (0..30).map(|index| format!("export-{index:03}")).collect();
        assert_eq!(keys, expected);
    }
);

// AWS behavioural:
// check_empty_value_filter_expression_and_legacy_scan_filter_selection.py
// (legacy ScanFilter half dropped: writing/dynamodb_parity.md, Scan row).
store_test!(
    given_empty_string_and_binary_attributes_when_filtered_then_table_and_gsi_select_the_same_items,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH")],
            &[("gpk", "S")],
            vec![gsi(
                "by-gpk",
                &[("gpk", "HASH")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        for item in [
            json!({"pk": {"S": "both-empty"}, "gpk": {"S": "g1"}, "s": {"S": ""}, "b": {"B": ""}}),
            json!({"pk": {"S": "s-empty"}, "gpk": {"S": "g2"}, "s": {"S": ""}, "b": {"B": "eg=="}}),
            json!({"pk": {"S": "b-empty"}, "gpk": {"S": "g3"}, "s": {"S": "w"}, "b": {"B": ""}}),
            json!({"pk": {"S": "neither-empty"}, "gpk": {"S": "g4"}, "s": {"S": "x"}, "b": {"B": "eQ=="}}),
        ] {
            put(&store, &table, item).await;
        }
        let selected = |index: Option<&str>, filter: &str, values: Value| {
            let mut request = json!({
                "TableName": table, "FilterExpression": filter,
                "ExpressionAttributeValues": values
            });
            match index {
                Some(index) => request["IndexName"] = json!(index),
                None => request["ConsistentRead"] = json!(true),
            }
            request
        };
        for index in [None, Some("by-gpk")] {
            for (filter, values, expected) in [
                (
                    "s = :e",
                    json!({":e": {"S": ""}}),
                    vec!["both-empty", "s-empty"],
                ),
                (
                    "begins_with(s, :e)",
                    json!({":e": {"S": ""}}),
                    vec!["b-empty", "both-empty", "neither-empty", "s-empty"],
                ),
                (
                    "size(b) = :z",
                    json!({":z": {"N": "0"}}),
                    vec!["b-empty", "both-empty"],
                ),
            ] {
                let walked = pages(&store, "Scan", selected(index, filter, values)).await;
                let mut keys = strs(&all_items(&walked), "pk", "S");
                keys.sort();
                assert_eq!(keys, expected, "{filter} on index {index:?}");
            }
        }
    }
);

// AWS behavioural:
// check_exclusive_start_key_outside_range_and_missing_attribute_rejected.py
// (the missing-sort-key halves are covered by query_cases.jsonl and
// scan_cases.jsonl).
store_test!(
    given_range_key_condition_when_start_key_is_outside_the_range_then_validation_error_in_both_directions,
    |store| {
        let table = hash_range(&store, "S").await;
        for index in 0..10 {
            put(
                &store,
                &table,
                json!({"pk": {"S": "x"}, "sk": {"S": format!("{index:03}")}}),
            )
            .await;
        }
        let request = |start: &str, forward: bool| {
            json!({
                "TableName": table,
                "KeyConditionExpression": "pk = :p AND sk BETWEEN :lo AND :hi",
                "ExpressionAttributeValues": {
                    ":p": {"S": "x"}, ":lo": {"S": "003"}, ":hi": {"S": "006"}
                },
                "ExclusiveStartKey": {"pk": {"S": "x"}, "sk": {"S": start}},
                "ScanIndexForward": forward, "ConsistentRead": true
            })
        };
        let found = query(&store, request("004", true)).await.unwrap();
        assert_eq!(strs(&items(&found), "sk", "S"), ["005", "006"]);
        let found = query(&store, request("005", false)).await.unwrap();
        assert_eq!(strs(&items(&found), "sk", "S"), ["004", "003"]);
        for (label, start, forward) in [("forward", "020", true), ("backward", "002", false)] {
            expect_failure(
                label,
                query(&store, request(start, forward)).await,
                "ValidationException",
                "The provided starting key does not match the range key predicate",
            );
        }
        let resumed = scan(
            &store,
            json!({
                "TableName": table,
                "ExclusiveStartKey": {"pk": {"S": "x"}, "sk": {"S": "003"}}
            }),
        )
        .await
        .unwrap();
        assert!(resumed.get("Items").is_some());
        let all = scan(&store, json!({"TableName": table, "ConsistentRead": true}))
            .await
            .unwrap();
        let mut found=strs(&items(&all),"sk","S");
        found.sort();
        assert_eq!(found,(0..10).map(|n|format!("{n:03}")).collect::<Vec<_>>());
        expect_failure("incomplete Scan cursor",scan(&store,json!({"TableName":table,"ExclusiveStartKey":{"pk":{"S":"x"}}})).await,
            "ValidationException","The provided starting key is invalid: The provided key element does not match the schema");
    }
);

// AWS behavioural:
// check_filter_and_key_condition_expression_size_limit_rejected.py
store_test!(
    given_expressions_over_4096_bytes_when_run_then_validation_error_and_exact_size_is_accepted,
    |store| {
        let table = hash_only(&store).await;
        let item = json!({"pk": {"S": "k1"}, "foo": {"S": "a"}});
        put(&store, &table, item.clone()).await;
        let path = |total: usize| format!("a{}", "z".repeat(total - 1));
        let suffix = " = :v";
        let over_filter = format!("{}{suffix}", path(4097 - suffix.len()));
        let at_filter = format!("{}{suffix}", path(4096 - suffix.len()));
        let over_key = format!(
            "pk = :p AND {} = :q",
            path(4097 - "pk = :p AND  = :q".len())
        );
        assert_eq!(
            (over_filter.len(), at_filter.len(), over_key.len()),
            (4097, 4096, 4097)
        );
        let filter_message =
            "Invalid FilterExpression: Expression size has exceeded the maximum allowed size;";
        expect_failure(
            "Scan 4097-byte FilterExpression",
            scan(
                &store,
                json!({
                    "TableName": table, "FilterExpression": over_filter,
                    "ExpressionAttributeValues": {":v": {"S": "x"}}
                }),
            )
            .await,
            "ValidationException",
            filter_message,
        );
        expect_failure(
            "Query 4097-byte FilterExpression",
            query(
                &store,
                json!({
                    "TableName": table, "KeyConditionExpression": "pk = :p",
                    "FilterExpression": over_filter,
                    "ExpressionAttributeValues": {":p": {"S": "k1"}, ":v": {"S": "x"}}
                }),
            )
            .await,
            "ValidationException",
            filter_message,
        );
        expect_failure(
            "Query 4097-byte KeyConditionExpression",
            query(
                &store,
                json!({
                    "TableName": table, "KeyConditionExpression": over_key,
                    "ExpressionAttributeValues": {":p": {"S": "k1"}, ":q": {"S": "x"}}
                }),
            )
            .await,
            "ValidationException",
            "Invalid KeyConditionExpression: Expression size has exceeded the maximum allowed \
             size;",
        );
        let accepted = scan(
            &store,
            json!({
                "TableName": table, "FilterExpression": at_filter,
                "ExpressionAttributeValues": {":v": {"S": "x"}}, "ConsistentRead": true
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            (accepted["Count"].clone(), accepted["ScannedCount"].clone()),
            (json!(0), json!(1))
        );
        let found = query(
            &store,
            json!({
                "TableName": table, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "k1"}}, "ConsistentRead": true
            }),
        )
        .await
        .unwrap();
        assert_eq!(items(&found), [item]);
    }
);

// AWS behavioural: check_filter_expression_operator_limit_in_counts_as_one.py
store_test!(
    given_filter_with_301_operators_when_scanned_then_rejected_and_in_counts_as_one_operator,
    |store| {
        let table = hash_only(&store).await;
        put(&store, &table, json!({"pk": {"S": "x"}, "a": {"S": "v"}})).await;
        let chain = |count: usize| vec!["#a = :v"; count].join(" AND ");
        let chain_with_in = |count: usize, operands: usize| {
            let mut values = json!({":v": {"S": "v"}});
            let mut clauses = vec!["#a = :v".to_owned(); count - 1];
            let placeholders: Vec<String> =
                (0..operands).map(|index| format!(":w{index}")).collect();
            clauses.push(format!("#a IN ({})", placeholders.join(", ")));
            for (index, placeholder) in placeholders.iter().enumerate() {
                values[placeholder] = json!({"S": format!("other{index}")});
            }
            (clauses.join(" AND "), values)
        };
        let request = |filter: String, values: Value| {
            json!({
                "TableName": table, "FilterExpression": filter,
                "ExpressionAttributeNames": {"#a": "a"}, "ExpressionAttributeValues": values
            })
        };
        let message = "Invalid FilterExpression: The expression contains too many operators; \
                       operator count: 301";
        expect_failure(
            "301 operators",
            scan(&store, request(chain(151), json!({":v": {"S": "v"}}))).await,
            "ValidationException",
            message,
        );
        let accepted = scan(&store, request(chain(150), json!({":v": {"S": "v"}})))
            .await
            .unwrap();
        assert_eq!(accepted["Count"], 1);
        let (filter, values) = chain_with_in(151, 100);
        expect_failure(
            "151 clauses with a 100-operand IN",
            scan(&store, request(filter, values)).await,
            "ValidationException",
            message,
        );
        let (filter, values) = chain_with_in(150, 100);
        let accepted = scan(&store, request(filter, values)).await.unwrap();
        assert_eq!(accepted["Count"], 0);
    }
);

// AWS behavioural:
// check_get_item_query_unaliased_dotted_name_is_a_nested_path.py
store_test!(
    given_attribute_named_with_a_dot_when_projected_then_only_an_alias_reaches_it,
    |store| {
        let table = hash_only(&store).await;
        let meta = json!({"M": {"x": {"S": "nested-value"}, "y": {"S": "other"}}});
        put(
            &store,
            &table,
            json!({"pk": {"S": "rec1"}, "Safety.Warning": {"S": "flat-value"}, "meta": meta}),
        )
        .await;
        let get = |extra: Value| {
            let mut request = json!({
                "TableName": table, "Key": {"pk": {"S": "rec1"}}, "ConsistentRead": true
            });
            for (name, value) in extra.as_object().unwrap() {
                request[name] = value.clone();
            }
            let request = GetItemRequest::try_from(request).expect("valid GetItem");
            let operations = store.operations.clone();
            async move {
                serde_json::to_value(operations.get_item(request).await.expect("get item")).unwrap()
            }
        };
        assert_eq!(
            get(json!({"ProjectionExpression": "Safety.Warning"})).await["Item"],
            json!({})
        );
        assert_eq!(
            get(json!({
                "ProjectionExpression": "#sw",
                "ExpressionAttributeNames": {"#sw": "Safety.Warning"}
            }))
            .await["Item"],
            json!({"Safety.Warning": {"S": "flat-value"}})
        );
        assert_eq!(
            get(json!({"AttributesToGet": ["meta.x"]})).await["Item"],
            json!({})
        );
        assert_eq!(
            get(json!({"AttributesToGet": ["meta"]})).await["Item"],
            json!({"meta": meta})
        );
        let projected = |extra: Value| {
            let mut request = json!({
                "TableName": table, "ConsistentRead": true,
                "KeyConditionExpression": "pk = :pk",
                "ExpressionAttributeValues": {":pk": {"S": "rec1"}}
            });
            for (name, value) in extra.as_object().unwrap() {
                request[name] = value.clone();
            }
            request
        };
        let found = query(
            &store,
            projected(json!({"ProjectionExpression": "Safety.Warning"})),
        )
        .await
        .unwrap();
        assert_eq!(
            (found["Count"].clone(), items(&found)),
            (json!(1), vec![json!({})])
        );
        let found = query(
            &store,
            projected(json!({
                "ProjectionExpression": "#sw",
                "ExpressionAttributeNames": {"#sw": "Safety.Warning"}
            })),
        )
        .await
        .unwrap();
        assert_eq!(
            (found["Count"].clone(), items(&found)),
            (
                json!(1),
                vec![json!({"Safety.Warning": {"S": "flat-value"}})]
            )
        );
    }
);

// AWS behavioural: check_gsi_scan_all_projection_and_filtered_limit_paging.py
store_test!(
    given_all_projection_gsi_when_scanned_with_filter_and_limit_then_matching_rows_cover_all_pages,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gpk", "S")],
            vec![gsi(
                "gsi-all",
                &[("gpk", "HASH")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        let rows: Vec<Value> = (0..7)
            .map(|index| {
                json!({
                    "pk": {"S": format!("p{index}")}, "sk": {"S": "fixed"},
                    "gpk": {"S": format!("g{index}")},
                    "category": {"S": if index % 2 == 0 { "even" } else { "odd" }},
                    "body": {"S": format!("body{index}")}
                })
            })
            .collect();
        for row in &rows {
            put(&store, &table, row.clone()).await;
        }
        let everything = scan(&store, json!({"TableName": table, "IndexName": "gsi-all"}))
            .await
            .unwrap();
        let mut found = items(&everything);
        found.sort_by_key(|item| item["pk"]["S"].as_str().unwrap().to_owned());
        assert_eq!(found, rows);
        let walked = pages(
            &store,
            "Scan",
            json!({
                "TableName": table, "IndexName": "gsi-all", "Limit": 2,
                "FilterExpression": "category = :c",
                "ExpressionAttributeValues": {":c": {"S": "even"}}
            }),
        )
        .await;
        let matched = all_items(&walked);
        let mut keys = strs(&matched, "pk", "S");
        keys.sort();
        assert_eq!(keys, ["p0", "p2", "p4", "p6"]);
        assert!(
            matched
                .iter()
                .all(|item| item["category"] == json!({"S": "even"}))
        );
    }
);

// AWS behavioural:
// check_gsi_scan_filter_expression_parenthesized_or_under_and.py
store_test!(
    given_gsi_scan_when_filter_groups_or_under_and_then_grouping_changes_the_selection,
    |store| {
        let table = make_table(
            &store,
            &[("id", "S", "HASH")],
            &[("category", "S")],
            vec![gsi(
                "category-index",
                &[("category", "HASH")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        let rows: Vec<Value> = [
            ("item-001", "books", "new", true),
            ("item-002", "books", "used", true),
            ("item-003", "toys", "new", true),
            ("item-004", "toys", "used", false),
            ("item-005", "games", "new", false),
            ("item-006", "games", "used", false),
        ]
        .into_iter()
        .map(|(id, category, status, flagged)| {
            json!({"PutRequest": {"Item": {
                "id": {"S": id}, "category": {"S": category},
                "status": {"S": status}, "flagged": {"BOOL": flagged}
            }}})
        })
        .collect();
        let seeded = super::aws_behavioral_item_a_tests::assert_ok(
            super::aws_behavioral_item_a_tests::call(
                &store,
                "BatchWriteItem",
                json!({"RequestItems": {&table: rows}}),
            )
            .await,
        );
        assert_eq!(seeded["UnprocessedItems"], json!({}));
        let run = |filter: &str| {
            let request = json!({
                "TableName": table, "IndexName": "category-index", "FilterExpression": filter,
                "ExpressionAttributeNames": {"#s": "status", "#f": "flagged"},
                "ExpressionAttributeValues": {
                    ":s1": {"S": "new"}, ":s2": {"S": "used"}, ":yes": {"BOOL": true}
                }
            });
            pages(&store, "Scan", request)
        };
        let grouped = run("(#s = :s1 OR #s = :s2) AND #f = :yes").await;
        let mut ids = strs(&all_items(&grouped), "id", "S");
        ids.sort();
        assert_eq!(ids, ["item-001", "item-002", "item-003"]);
        let count: u64 = grouped
            .iter()
            .map(|page| page["Count"].as_u64().unwrap())
            .sum();
        let scanned: u64 = grouped
            .iter()
            .map(|page| page["ScannedCount"].as_u64().unwrap())
            .sum();
        assert_eq!((count, scanned), (3, 6));
        let loose = run("#s = :s1 OR #s = :s2 AND #f = :yes").await;
        let mut ids = strs(&all_items(&loose), "id", "S");
        ids.sort();
        assert_eq!(ids, ["item-001", "item-002", "item-003", "item-005"]);
    }
);

// AWS behavioural: check_gsi_scan_pagination_over_tied_index_sort_key.py
store_test!(
    given_gsi_partition_tied_on_the_index_sort_key_when_scanned_with_limits_then_every_walk_matches_the_unpaged_scan,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gk", "S"), ("gs", "S")],
            vec![gsi(
                "gsi1",
                &[("gk", "HASH"), ("gs", "RANGE")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        let ranks = ["x", "X", "_x"];
        let mut count = 0;
        for pk in ["p0", "p1", "p2", "p3"] {
            for sk in ["s0", "s1", "s2"] {
                put(
                    &store,
                    &table,
                    json!({
                        "pk": {"S": pk}, "sk": {"S": sk}, "gk": {"S": "G"},
                        "gs": {"S": ranks[count % 3]}
                    }),
                )
                .await;
                count += 1;
            }
        }
        put(
            &store,
            &table,
            json!({"pk": {"S": "p9"}, "sk": {"S": "s0"}, "gk": {"S": "H"}, "gs": {"S": "x"}}),
        )
        .await;
        let walk = |limit: Option<u64>| {
            let mut request = json!({"TableName": table, "IndexName": "gsi1"});
            if let Some(limit) = limit {
                request["Limit"] = json!(limit);
            }
            pages(&store, "Scan", request)
        };
        let unpaged_pages = walk(None).await;
        let unpaged = all_items(&unpaged_pages);
        let keys = |found: &[Value]| -> Vec<(String, String)> {
            found
                .iter()
                .map(|item| {
                    (
                        item["pk"]["S"].as_str().unwrap().to_owned(),
                        item["sk"]["S"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        };
        let unpaged_keys = keys(&unpaged);
        assert_eq!(unpaged_keys.len(), 13);
        let mut distinct = unpaged_keys.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), 13);
        let again = walk(None).await;
        assert_eq!(keys(&all_items(&again)), unpaged_keys);
        let group_ranks: Vec<&str> = unpaged
            .iter()
            .filter(|item| item["gk"]["S"] == "G")
            .map(|item| item["gs"]["S"].as_str().unwrap())
            .collect();
        let expected_ranks: Vec<&str> = ["X", "_x", "x"]
            .iter()
            .flat_map(|rank| std::iter::repeat_n(*rank, 4))
            .collect();
        assert_eq!(group_ranks, expected_ranks);
        for limit in [1u64, 2, 3, 5, 7, 10] {
            let walked = walk(Some(limit)).await;
            assert_eq!(keys(&all_items(&walked)), unpaged_keys, "Limit={limit}");
            assert!(
                walked.iter().all(|page| items(page).len() as u64 <= limit),
                "Limit={limit}"
            );
            let continuations: Vec<&Value> = walked
                .iter()
                .filter_map(|page| page.get("LastEvaluatedKey"))
                .collect();
            assert!(!continuations.is_empty(), "Limit={limit}");
            for key in continuations {
                assert_eq!(names(key), ["gk", "gs", "pk", "sk"], "Limit={limit}");
            }
        }
    }
);

// AWS behavioural:
// check_keys_only_gsi_query_and_scan_page_by_projected_entry_size_not_base_item_size.
// py
store_test!(
    given_keys_only_gsi_when_base_items_exceed_one_megabyte_then_index_reads_return_one_page,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gsi1pk", "S")],
            vec![gsi(
                "idx-keys-only",
                &[("gsi1pk", "HASH")],
                json!({"ProjectionType": "KEYS_ONLY"}),
            )],
        )
        .await;
        let payload = "x".repeat(48_000);
        let expected: Vec<String> = (0..23).map(|index| format!("{index:03}")).collect();
        for sk in &expected {
            put(
                &store,
                &table,
                json!({
                    "pk": {"S": "base"}, "sk": {"S": sk}, "gsi1pk": {"S": "G#1"},
                    "payload": {"S": payload}
                }),
            )
            .await;
        }
        let base = query(
            &store,
            json!({
                "TableName": table, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "base"}}, "ConsistentRead": true
            }),
        )
        .await
        .unwrap();
        assert!(base.get("LastEvaluatedKey").is_some());
        assert!(base["Count"].as_u64().unwrap() < 23);

        let indexed = query(
            &store,
            json!({
                "TableName": table, "IndexName": "idx-keys-only",
                "KeyConditionExpression": "gsi1pk = :g",
                "ExpressionAttributeValues": {":g": {"S": "G#1"}}
            }),
        )
        .await
        .unwrap();
        assert_eq!(indexed["Count"], 23);
        assert!(indexed.get("LastEvaluatedKey").is_none());
        let mut found = strs(&items(&indexed), "sk", "S");
        found.sort();
        assert_eq!(found, expected);
        assert!(
            items(&indexed)
                .iter()
                .all(|item| names(item) == ["gsi1pk", "pk", "sk"])
        );

        let scanned = scan(
            &store,
            json!({"TableName": table, "IndexName": "idx-keys-only"}),
        )
        .await
        .unwrap();
        assert_eq!(scanned["Count"], 23);
        assert_eq!(scanned["ScannedCount"], scanned["Count"]);
        assert!(scanned.get("LastEvaluatedKey").is_none());
        let mut found = strs(&items(&scanned), "sk", "S");
        found.sort();
        assert_eq!(found, expected);
    }
);

// AWS behavioural: check_numeric_sort_key_orders_numerically.py
store_test!(
    given_numeric_sort_keys_when_queried_then_order_ranges_and_get_item_are_numeric,
    |store| {
        let table = hash_range(&store, "N").await;
        for sk in ["100", "-3", "1000", "9.5", "0", "10", "-20", "2"] {
            put(&store, &table, json!({"pk": {"S": "n"}, "sk": {"N": sk}})).await;
        }
        let run = |condition: &str, values: Value, forward: bool| {
            let mut all = json!({":p": {"S": "n"}});
            for (name, value) in values.as_object().unwrap() {
                all[name] = value.clone();
            }
            query(
                &store,
                json!({
                    "TableName": table, "KeyConditionExpression": condition,
                    "ExpressionAttributeValues": all, "ScanIndexForward": forward,
                    "ConsistentRead": true
                }),
            )
        };
        let numeric = ["-20", "-3", "0", "2", "9.5", "10", "100", "1000"];
        let found = run("pk = :p", json!({}), true).await.unwrap();
        assert_eq!(strs(&items(&found), "sk", "N"), numeric);
        let found = run("pk = :p", json!({}), false).await.unwrap();
        let mut reversed = numeric;
        reversed.reverse();
        assert_eq!(strs(&items(&found), "sk", "N"), reversed);
        let found = run(
            "pk = :p AND sk BETWEEN :lo AND :hi",
            json!({":lo": {"N": "0"}, ":hi": {"N": "100"}}),
            true,
        )
        .await
        .unwrap();
        assert_eq!(
            strs(&items(&found), "sk", "N"),
            ["0", "2", "9.5", "10", "100"]
        );
        let found = run("pk = :p AND sk > :v", json!({":v": {"N": "9"}}), true)
            .await
            .unwrap();
        assert_eq!(
            strs(&items(&found), "sk", "N"),
            ["9.5", "10", "100", "1000"]
        );
        let found = run("pk = :p AND sk < :v", json!({":v": {"N": "0"}}), true)
            .await
            .unwrap();
        assert_eq!(strs(&items(&found), "sk", "N"), ["-20", "-3"]);
        let got = store
            .operations
            .get_item(
                GetItemRequest::try_from(json!({
                    "TableName": table, "Key": {"pk": {"S": "n"}, "sk": {"N": "9.5"}},
                    "ConsistentRead": true
                }))
                .unwrap(),
            )
            .await
            .expect("get item");
        assert_eq!(
            serde_json::to_value(got).unwrap()["Item"]["sk"],
            json!({"N": "9.5"})
        );
    }
);

// AWS behavioural: check_query_filter_expression.py
store_test!(
    given_five_items_when_query_filters_then_count_is_post_filter_and_scanned_count_is_pre_filter,
    |store| {
        let table = hash_range(&store, "S").await;
        for index in 0..5 {
            put(
                &store,
                &table,
                json!({
                    "pk": {"S": "f"}, "sk": {"S": format!("{index:03}")},
                    "status": {"S": if index % 2 == 0 { "active" } else { "inactive" }}
                }),
            )
            .await;
        }
        let found = query(
            &store,
            json!({
                "TableName": table, "KeyConditionExpression": "pk = :pk",
                "FilterExpression": "#st = :s", "ExpressionAttributeNames": {"#st": "status"},
                "ExpressionAttributeValues": {":pk": {"S": "f"}, ":s": {"S": "active"}},
                "ConsistentRead": true
            }),
        )
        .await
        .unwrap();
        assert_eq!(
            (found["Count"].clone(), found["ScannedCount"].clone()),
            (json!(3), json!(5))
        );
    }
);

// AWS behavioural:
// check_query_filter_expression_never_and_partly_matching_costs_nothing.py
// Both accepted filters report the same zero capacity as the unfiltered query.
store_test!(
    given_never_and_partly_matching_filters_when_queried_then_only_count_drops,
    |store| {
        let table = hash_range(&store, "S").await;
        let rows = [("o1", "pending"), ("o2", "complete"), ("o3", "pending")];
        for (sk, status) in rows {
            put(
                &store,
                &table,
                json!({"pk": {"S": "u1"}, "sk": {"S": sk}, "status": {"S": status}}),
            )
            .await;
        }
        let run = |extra: Value| {
            let mut request = json!({
                "TableName": table, "KeyConditionExpression": "pk = :pk",
                "ConsistentRead": true, "ReturnConsumedCapacity":"TOTAL"
            });
            let mut values = json!({":pk": {"S": "u1"}});
            if let Some(filter) = extra.get("filter") {
                request["FilterExpression"] = filter.clone();
                request["ExpressionAttributeNames"] = json!({"#s": "status"});
                values[":v"] = extra["value"].clone();
            }
            request["ExpressionAttributeValues"] = values;
            query(&store, request)
        };
        let unfiltered = run(json!({})).await.unwrap();
        assert_eq!(unfiltered["Count"], 3);
        assert_eq!(unfiltered["ScannedCount"], unfiltered["Count"]);
        let never = run(json!({"filter": "#s = :v", "value": {"S": "archived"}}))
            .await
            .unwrap();
        assert_eq!(
            (never["Count"].clone(), never["ScannedCount"].clone()),
            (json!(0), json!(3))
        );
        let partly = run(json!({"filter": "#s = :v", "value": {"S": "pending"}}))
            .await
            .unwrap();
        assert_eq!(
            (partly["Count"].clone(), partly["ScannedCount"].clone()),
            (json!(2), json!(3))
        );
        let capacity = &unfiltered["ConsumedCapacity"]["CapacityUnits"];
        assert_eq!(capacity.as_f64(), Some(0.0));
        assert_eq!(&never["ConsumedCapacity"]["CapacityUnits"], capacity);
        assert_eq!(&partly["ConsumedCapacity"]["CapacityUnits"], capacity);
        assert_eq!(strs(&items(&partly), "sk", "S"), ["o1", "o3"]);
    }
);

// AWS behavioural:
// check_query_filter_expression_undefined_value_rejected_over_a_1mb_partition.
// py
store_test!(
    given_partition_over_one_megabyte_when_filter_uses_an_undefined_value_then_validation_error_precedes_paging,
    |store| {
        let table = hash_range(&store, "S").await;
        let payload = "x".repeat(50 * 1024);
        for index in 0..40 {
            put(
                &store,
                &table,
                json!({
                    "pk": {"S": "big"}, "sk": {"S": format!("{index:03}")},
                    "payload": {"S": payload}
                }),
            )
            .await;
        }
        let request = |filter: &str| {
            json!({
                "TableName": table, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "big"}}, "ConsistentRead": true,
                "FilterExpression": filter
            })
        };
        let control = query(&store, request("attribute_exists(no_such_attr)")).await.unwrap();
        assert_eq!(control["Count"], 0);
        assert!(items(&control).is_empty());
        assert!(control.get("LastEvaluatedKey").is_some());
        expect_failure(
            "undefined filter value",
            query(&store, request("tag = :missing_tag")).await,
            "ValidationException",
            "Invalid FilterExpression: An expression attribute value used in expression is not defined; attribute value: :missing_tag",
        );
    }
);

// AWS behavioural: check_query_filter_legacy_comparison_operators_beyond_eq.py
// (expression twins only; legacy QueryFilter and KeyConditions are rejected by
// design, writing/dynamodb_parity.md, Query row; capacity assertions dropped).
store_test!(
    given_mixed_item_types_when_filter_expressions_compare_then_items_count_and_scanned_count_match,
    |store| {
        let table = hash_range(&store, "S").await;
        let rows = [
            ("s0", "catalog", 1, 8, "gold", true, Some("a")),
            ("s1", "banana", 2, 9, "silver", false, Some("b")),
            ("s2", "category", 1, 10, "bronze", true, None),
            ("s3", "dog", 3, 11, "gold", false, None),
            ("s4", "cathedral", 1, 100, "platinum", true, Some("c")),
        ];
        for (sk, label, code, points, plan, enabled, memo) in rows {
            let mut item = json!({
                "pk": {"S": "p1"}, "sk": {"S": sk}, "label": {"S": label},
                "code": {"N": code.to_string()}, "points": {"N": points.to_string()},
                "plan": {"S": plan}, "enabled": {"BOOL": enabled}
            });
            if let Some(memo) = memo {
                item["memo"] = json!({"S": memo});
            }
            put(&store, &table, item).await;
        }
        let cases = [
            (
                "CONTAINS",
                "contains(#f, :v)",
                "label",
                json!({":v": {"S": "cat"}}),
                vec!["s0", "s2", "s4"],
            ),
            (
                "NE",
                "#f <> :v",
                "code",
                json!({":v": {"N": "1"}}),
                vec!["s1", "s3"],
            ),
            (
                "GT",
                "#f > :v",
                "points",
                json!({":v": {"N": "9"}}),
                vec!["s2", "s3", "s4"],
            ),
            (
                "BETWEEN",
                "#f BETWEEN :lo AND :hi",
                "points",
                json!({":lo": {"N": "9"}, ":hi": {"N": "11"}}),
                vec!["s1", "s2", "s3"],
            ),
            (
                "IN",
                "#f IN (:a, :b)",
                "plan",
                json!({":a": {"S": "gold"}, ":b": {"S": "silver"}}),
                vec!["s0", "s1", "s3"],
            ),
            (
                "EQ-BOOL",
                "#f = :v",
                "enabled",
                json!({":v": {"BOOL": true}}),
                vec!["s0", "s2", "s4"],
            ),
            (
                "NULL",
                "attribute_not_exists(#f)",
                "memo",
                json!({}),
                vec!["s2", "s3"],
            ),
            (
                "NOT_NULL",
                "attribute_exists(#f)",
                "memo",
                json!({}),
                vec!["s0", "s1", "s4"],
            ),
        ];
        for (label, filter, attribute, extra_values, expected) in cases {
            let mut values = json!({":pk": {"S": "p1"}});
            for (name, value) in extra_values.as_object().unwrap() {
                values[name] = value.clone();
            }
            let found = query(
                &store,
                json!({
                    "TableName": table, "KeyConditionExpression": "pk = :pk",
                    "FilterExpression": filter, "ExpressionAttributeNames": {"#f": attribute},
                    "ExpressionAttributeValues": values, "ConsistentRead": true
                }),
            )
            .await
            .unwrap();
            let mut keys = strs(&items(&found), "sk", "S");
            keys.sort();
            assert_eq!(keys, expected, "{label}");
            assert_eq!(found["Count"], expected.len(), "{label}");
            assert_eq!(found["ScannedCount"], 5, "{label}");
        }
    }
);

// AWS behavioural:
// check_query_key_condition_operand_type_vs_schema_type_rejected.py
store_test!(
    given_sort_key_condition_when_operand_type_is_wrong_then_operator_or_schema_error_is_reported,
    |store| {
        let operand = |kind: &str| match kind {
            "S" => json!({"S": "x"}),
            "N" => json!({"N": "1"}),
            _ => json!({"BOOL": true}),
        };
        let schema_mismatch = "One or more parameter values were invalid: Condition parameter \
                               type does not match schema type";
        let operators = [
            ("begins_with", "pk = :p AND begins_with(sk, :v)"),
            ("<", "pk = :p AND sk < :v"),
            ("BETWEEN", "pk = :p AND sk BETWEEN :v AND :v"),
            ("=", "pk = :p AND sk = :v"),
        ];
        for (sort_type, wrong_types) in [("S", ["N", "BOOL"]), ("N", ["S", "BOOL"])] {
            let table = hash_range(&store, sort_type).await;
            let control = query(
                &store,
                json!({
                    "TableName": table, "KeyConditionExpression": "pk = :p AND sk = :s",
                    "ExpressionAttributeValues": {":p": {"S": "p"}, ":s": operand(sort_type)}
                }),
            )
            .await
            .unwrap();
            assert_eq!(control["Count"], 0);
            for (name, condition) in operators {
                for wrong in wrong_types {
                    let operator_illegal =
                        (name == "begins_with" && wrong == "N") || (name != "=" && wrong == "BOOL");
                    let expected = if operator_illegal {
                        format!(
                            "Invalid KeyConditionExpression: Incorrect operand type for operator \
                             or function; operator or function: {name}, operand type: {wrong}"
                        )
                    } else {
                        schema_mismatch.to_owned()
                    };
                    expect_failure(
                        &format!("{sort_type} sort key, {name}, {wrong}"),
                        query(
                            &store,
                            json!({
                                "TableName": table, "KeyConditionExpression": condition,
                                "ExpressionAttributeValues": {":p": {"S": "p"}, ":v": operand(wrong)}
                            }),
                        )
                        .await,
                        "ValidationException",
                        &expected,
                    );
                }
            }
            let rest = scan(&store, json!({"TableName": table, "ConsistentRead": true}))
                .await
                .unwrap();
            assert_eq!(rest["Count"], 0);
        }
    }
);

const UNDEFINED_VALUE: &str = "Invalid KeyConditionExpression: An expression attribute value used \
                               in expression is not defined; attribute value: :undef";
const BAD_OPERAND: &str = "Invalid KeyConditionExpression: Incorrect operand type for operator or \
                           function; operator or function: begins_with, operand type: N";

// AWS behavioural:
// check_query_key_condition_undefined_value_vs_bad_operand_precedence.py
store_test!(
    given_key_condition_with_undefined_value_and_bad_operand_when_queried_then_first_written_error_wins,
    |store| {
        let table = hash_range(&store, "S").await;
        put(
            &store,
            &table,
            json!({"pk": {"S": "x"}, "sk": {"S": "y"}, "extra": {"S": "z"}}),
        )
        .await;
        let run = |name: &str, condition: &str, values: Value| {
            query(
                &store,
                json!({
                    "TableName": name, "KeyConditionExpression": condition,
                    "ExpressionAttributeValues": values
                }),
            )
        };
        let control = run(
            &table,
            "pk = :pk AND sk = :sk",
            json!({":pk": {"S": "x"}, ":sk": {"S": "y"}}),
        )
        .await
        .unwrap();
        assert_eq!(control["Count"], 1);
        expect_failure(
            "undefined first",
            run(&table, "pk = :undef AND begins_with(sk, :bad)", json!({":bad": {"N": "1"}})).await,
            "ValidationException",
            UNDEFINED_VALUE,
        );
        expect_failure(
            "operand first",
            run(&table, "begins_with(sk, :bad) AND pk = :undef", json!({":bad": {"N": "1"}})).await,
            "ValidationException",
            BAD_OPERAND,
        );
        expect_failure(
            "operand vs third clause",
            run(
                &table,
                "pk = :pk AND begins_with(sk, :bad) AND extra = :extra",
                json!({":pk": {"S": "x"}, ":bad": {"N": "1"}, ":extra": {"S": "z"}}),
            )
            .await,
            "ValidationException",
            BAD_OPERAND,
        );
        expect_failure(
            "well-typed third clause",
            run(
                &table,
                "pk = :pk AND sk = :sk AND extra = :extra",
                json!({":pk": {"S": "x"}, ":sk": {"S": "y"}, ":extra": {"S": "z"}}),
            )
            .await,
            "ValidationException",
            "The number of query conditions (3) exceeds the number of key attributes defined in the schema (2)",
        );
        let absent = unique_table_name().to_string();
        expect_failure(
            "operand vs missing table",
            run(
                &absent,
                "pk = :pk AND begins_with(sk, :bad)",
                json!({":pk": {"S": "x"}, ":bad": {"N": "1"}}),
            )
            .await,
            "ValidationException",
            BAD_OPERAND,
        );
        expect_failure(
            "well-formed call against a missing table",
            run(
                &absent,
                "pk = :pk AND sk = :sk",
                json!({":pk": {"S": "x"}, ":sk": {"S": "y"}}),
            )
            .await,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
        let control = run(
            &table,
            "pk = :pk AND sk = :sk",
            json!({":pk": {"S": "x"}, ":sk": {"S": "y"}}),
        )
        .await
        .unwrap();
        assert_eq!(control["Count"], 1);
    }
);

// AWS behavioural:
// check_query_undefined_expression_value_precedes_resource_not_found.py
store_test!(
    given_absent_table_when_key_condition_has_an_undefined_value_then_validation_error_precedes_not_found,
    |store| {
        let table = hash_range(&store, "S").await;
        put(&store, &table, json!({"pk": {"S": "x"}, "sk": {"S": "y"}})).await;
        let control = query(
            &store,
            json!({
                "TableName": table, "KeyConditionExpression": "pk = :pk AND sk = :sk",
                "ExpressionAttributeValues": {":pk": {"S": "x"}, ":sk": {"S": "y"}}
            }),
        )
        .await
        .unwrap();
        assert_eq!(control["Count"], 1);
        let absent = unique_table_name().to_string();
        let run = |condition: &str, values: Value| {
            query(
                &store,
                json!({
                    "TableName": absent, "KeyConditionExpression": condition,
                    "ExpressionAttributeValues": values
                }),
            )
        };
        expect_failure(
            "well-formed expression",
            run(
                "pk = :pk AND sk = :sk",
                json!({":pk": {"S": "x"}, ":sk": {"S": "y"}}),
            )
            .await,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
        expect_failure(
            "wrong-typed operand and a third clause",
            run(
                "pk = :pk AND sk = :sk AND extra = :extra",
                json!({":pk": {"L": [{"S": "x"}]}, ":sk": {"S": "y"}, ":extra": {"S": "z"}}),
            )
            .await,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
        expect_failure(
            "undefined placeholder",
            run(
                "pk = :pk AND sk = :sk AND extra = :extra",
                json!({":pk": {"L": [{"S": "x"}]}, ":sk": {"S": "y"}}),
            )
            .await,
            "ValidationException",
            "Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; attribute value: :extra",
        );
    }
);

// AWS behavioural:
// check_query_limit_at_partition_count_keeps_lastevaluatedkey_scan_limit_above_count_drops_it.
// py
store_test!(
    given_limit_equal_to_partition_size_when_queried_then_key_is_kept_and_scan_limit_above_count_drops_it,
    |store| {
        let table = hash_range(&store, "S").await;
        for sk in ["001", "002", "003"] {
            put(&store, &table, json!({"pk": {"S": "p1"}, "sk": {"S": sk}})).await;
        }
        let request = json!({
            "TableName": table, "KeyConditionExpression": "pk = :pk",
            "ExpressionAttributeValues": {":pk": {"S": "p1"}}, "Limit": 3,
            "ConsistentRead": true
        });
        let first = query(&store, request.clone()).await.unwrap();
        assert_eq!(first["Count"], 3);
        assert_eq!(strs(&items(&first), "sk", "S"), ["001", "002", "003"]);
        assert_eq!(
            first["LastEvaluatedKey"],
            json!({"pk": {"S": "p1"}, "sk": {"S": "003"}})
        );
        let mut resumed = request;
        resumed["ExclusiveStartKey"] = first["LastEvaluatedKey"].clone();
        let second = query(&store, resumed).await.unwrap();
        assert_eq!(second["Count"], 0);
        assert!(items(&second).is_empty());
        assert!(second.get("LastEvaluatedKey").is_none());
        let scanned = scan(
            &store,
            json!({"TableName": table, "Limit": 5, "ConsistentRead": true}),
        )
        .await
        .unwrap();
        assert_eq!((scanned["Count"].clone(), scanned["ScannedCount"].clone()), (json!(3), json!(3)));
        let mut keys=strs(&items(&scanned),"sk","S");keys.sort();assert_eq!(keys,["001","002","003"]);
        assert!(scanned.get("LastEvaluatedKey").is_none());
    }
);

async fn big_partition(
    store: &TestStore,
    count: usize,
    payload_bytes: usize,
) -> (String, Vec<String>) {
    let table = hash_range(store, "S").await;
    let payload = "x".repeat(payload_bytes);
    let sort_keys: Vec<String> = (0..count).map(|index| format!("{index:03}")).collect();
    for sk in &sort_keys {
        put(
            store,
            &table,
            json!({"pk": {"S": "big"}, "sk": {"S": sk}, "payload": {"S": payload}}),
        )
        .await;
    }
    (table, sort_keys)
}

fn big_query(table: &str, forward: bool) -> Value {
    json!({
        "TableName": table, "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "big"}}, "ConsistentRead": true,
        "ScanIndexForward": forward
    })
}

// AWS behavioural: check_query_natural_1mb_page_truncation.py
store_test!(
    given_two_megabyte_partition_when_queried_without_limit_then_pages_are_maximal_prefixes_within_one_megabyte,
    |store| {
        let (table, expected) = big_partition(&store, 40, 50 * 1024).await;
        let walked = pages(&store, "Query", big_query(&table, true)).await;
        assert!(walked.len() >= 2);
        let everything = all_items(&walked);
        let mut consumed = 0;
        for (index, page) in walked.iter().enumerate() {
            let found = items(page);
            consumed += found.len();
            assert_eq!(page["Count"], found.len());
            assert_eq!(page["ScannedCount"], page["Count"]);
            if let Some(key) = page.get("LastEvaluatedKey") {
                assert_maximal_prefix(&found, &everything[consumed], index + 1);
                assert_eq!(key, &key_of(found.last().unwrap()));
            }
        }
        assert!(walked[0]["Count"].as_u64().unwrap() < 40);
        assert_eq!(strs(&all_items(&walked), "sk", "S"), expected);
    }
);

// AWS behavioural: check_query_pages_at_1mb_before_a_never_matching_filter.py
store_test!(
    given_two_megabyte_partition_when_a_never_matching_filter_runs_then_pages_break_at_the_same_keys,
    |store| {
        let (table, expected) = big_partition(&store, 40, 50 * 1024).await;
        let unfiltered = pages(&store, "Query", big_query(&table, true)).await;
        assert_eq!(unfiltered.len(), 2);
        assert_eq!(strs(&all_items(&unfiltered),"sk","S"),expected);
        for page in &unfiltered {
            assert_eq!(page["Count"],items(page).len());
            assert_eq!(page["ScannedCount"],page["Count"]);
        }
        assert!(unfiltered.last().unwrap().get("LastEvaluatedKey").is_none());
        let mut filtered_request = big_query(&table, true);
        filtered_request["FilterExpression"] = json!("attribute_exists(no_such_attr)");
        let filtered = pages(&store, "Query", filtered_request).await;
        assert_eq!(filtered.len(), unfiltered.len());
        for (plain, hidden) in unfiltered.iter().zip(&filtered) {
            assert_eq!(hidden["Count"], 0);
            assert!(items(hidden).is_empty());
            assert_eq!(hidden["ScannedCount"], plain["Count"]);
            assert_eq!(hidden.get("LastEvaluatedKey"), plain.get("LastEvaluatedKey"));
        }
        let scanned: u64 = filtered.iter().map(|page| page["ScannedCount"].as_u64().unwrap()).sum();
        assert_eq!(scanned, 40);
    }
);

// AWS behavioural:
// check_query_pagination_covers_every_item_exactly_once_in_key_order.py
store_test!(
    given_two_hundred_numeric_sort_keys_when_paged_with_limit_seven_then_every_key_appears_once_in_order,
    |store| {
        let table = hash_range(&store, "N").await;
        use super::aws_behavioral_item_a_tests::{assert_ok, call};
        for start in (0..200).step_by(25) {
            let batch: Vec<_> = (start..start + 25)
                .map(|n| json!({"PutRequest":{"Item":{"pk":{"S":"P"},"sk":{"N":n.to_string()}}}}))
                .collect();
            let response = assert_ok(call(&store, "BatchWriteItem", json!({"RequestItems":{&table:batch}})).await);
            assert_eq!(response["UnprocessedItems"], json!({}));
        }
        let request = |forward: bool| {
            json!({
                "TableName": table, "Limit": 7, "ConsistentRead": true,
                "ScanIndexForward": forward, "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "P"}}
            })
        };
        let forward = pages(&store, "Query", request(true)).await;
        let backward = pages(&store, "Query", request(false)).await;
        let expected: Vec<String> = (0..200).map(|index| index.to_string()).collect();
        assert_eq!(strs(&all_items(&forward), "sk", "N"), expected);
        let mut reversed = expected;
        reversed.reverse();
        assert_eq!(strs(&all_items(&backward), "sk", "N"), reversed);
        assert!(forward.len() >= 29, "got {} pages", forward.len());
    }
);

// AWS behavioural: check_query_reverse_pages_at_1mb_in_descending_key_order.py
store_test!(
    given_two_megabyte_partition_when_queried_in_both_directions_then_pages_break_within_one_item_of_one_megabyte,
    |store| {
        let (table, ascending) = big_partition(&store, 45, 50 * 1024).await;
        for forward in [false, true] {
            let walked = pages(&store, "Query", big_query(&table, forward)).await;
            assert!(walked.len() >= 2, "forward={forward}");
            let largest = item_bytes(&items(&walked[0])[0]);
            for (index, page) in walked.iter().enumerate() {
                let found = items(page);
                assert!(page_bytes(&found) <= ONE_MB + largest, "forward={forward} page {index}");
                if let Some(key) = page.get("LastEvaluatedKey") {
                    assert_eq!(key, &key_of(found.last().unwrap()), "forward={forward}");
                }
            }
            let mut expected = ascending.clone();
            if !forward {
                expected.reverse();
            }
            assert_eq!(strs(&all_items(&walked), "sk", "S"), expected, "forward={forward}");
        }
    }
);

// AWS behavioural: check_query_scan_exclusive_start_key_empty_value_rejected.py
store_test!(
    given_table_and_gsi_when_start_key_has_an_empty_key_value_then_query_and_scan_name_the_attribute,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "B", "RANGE")],
            &[("gpk", "B"), ("gsk", "S")],
            vec![gsi(
                "gsi1",
                &[("gpk", "HASH"), ("gsk", "RANGE")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        let item1 = json!({"pk": {"S": "x"}, "sk": {"B": "MQ=="}, "gpk": {"B": "Zw=="}, "gsk": {"S": "h"}});
        let item2 = json!({"pk": {"S": "x"}, "sk": {"B": "Mg=="}, "gpk": {"B": "Zw=="}, "gsk": {"S": "i"}});
        put(&store, &table, item1.clone()).await;
        put(&store, &table, item2.clone()).await;
        let table_query = json!({
            "TableName": table, "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}}
        });
        let gsi_query = json!({
            "TableName": table, "IndexName": "gsi1", "KeyConditionExpression": "gpk = :g",
            "ExpressionAttributeValues": {":g": {"B": "Zw=="}}
        });
        let with = |base: &Value, extra: Vec<(&str, Value)>| {
            let mut request = base.clone();
            for (name, value) in extra {
                request[name] = value;
            }
            request
        };
        let table_scan = json!({"TableName": table});
        let gsi_scan = json!({"TableName": table, "IndexName": "gsi1"});
        let table_esk = query(&store, with(&table_query, vec![("Limit", json!(1)), ("ConsistentRead", json!(true))]))
            .await.unwrap()["LastEvaluatedKey"].clone();
        let scan_esk = scan(&store, with(&table_scan, vec![("Limit", json!(1)), ("ConsistentRead", json!(true))]))
            .await.unwrap()["LastEvaluatedKey"].clone();
        let gsi_query_esk = query(&store, with(&gsi_query, vec![("Limit", json!(1))]))
            .await.unwrap()["LastEvaluatedKey"].clone();
        let gsi_scan_esk = scan(&store, with(&gsi_scan, vec![("Limit", json!(1))]))
            .await.unwrap()["LastEvaluatedKey"].clone();
        assert!(!items(&query(&store, with(&table_query, vec![("ExclusiveStartKey", table_esk.clone())])).await.unwrap()).is_empty());
        assert!(!items(&query(&store, with(&gsi_query, vec![("ExclusiveStartKey", gsi_query_esk.clone())])).await.unwrap()).is_empty());
        scan(&store, with(&table_scan, vec![("ExclusiveStartKey", scan_esk.clone())])).await.unwrap();
        scan(&store, with(&gsi_scan, vec![("ExclusiveStartKey", gsi_scan_esk.clone())])).await.unwrap();

        let replaced = |key: &Value, attribute: &str, value: Value| {
            let mut bad = key.clone();
            bad[attribute] = value;
            bad
        };
        let query_cases = [
            ("table hash", false, replaced(&table_esk, "pk", json!({"S": ""})), "pk", "string"),
            ("table range", false, replaced(&table_esk, "sk", json!({"B": ""})), "sk", "binary"),
            ("GSI hash", true, replaced(&gsi_query_esk, "gpk", json!({"B": ""})), "gpk", "binary"),
            ("GSI range", true, replaced(&gsi_query_esk, "gsk", json!({"S": ""})), "gsk", "string"),
        ];
        for (label, on_index, bad, attribute, kind) in query_cases {
            let base = if on_index { &gsi_query } else { &table_query };
            expect_failure(
                &format!("Query {label}"),
                query(&store, with(base, vec![("ExclusiveStartKey", bad)])).await,
                "ValidationException",
                &format!(
                    "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty {kind} value. Key: {attribute}"
                ),
            );
        }
        let scan_cases = [
            ("table hash", false, replaced(&scan_esk, "pk", json!({"S": ""})), "pk", "string"),
            ("table range", false, replaced(&scan_esk, "sk", json!({"B": ""})), "sk", "binary"),
            ("GSI hash", true, replaced(&gsi_scan_esk, "gpk", json!({"B": ""})), "gpk", "binary"),
            ("GSI range", true, replaced(&gsi_scan_esk, "gsk", json!({"S": ""})), "gsk", "string"),
        ];
        for (label, on_index, bad, attribute, kind) in scan_cases {
            let base = if on_index { &gsi_scan } else { &table_scan };
            expect_failure(
                &format!("Scan {label}"),
                scan(&store, with(base, vec![("ExclusiveStartKey", bad)])).await,
                "ValidationException",
                &format!(
                    "One or more parameter values are not valid. A value specified for a secondary index key is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: gsi1, IndexKey: {attribute}"
                ),
            );
        }
        let rest = scan(&store, json!({"TableName": table, "ConsistentRead": true}))
            .await
            .unwrap();
        assert_eq!(items(&rest), [item1, item2]);
    }
);

// AWS behavioural:
// check_query_value_first_sort_key_comparison_and_size_of_absent_attribute.py
store_test!(
    given_numeric_sort_keys_when_value_leads_the_comparison_then_selection_matches_and_size_of_absent_matches_nothing,
    |store| {
        let table = hash_range(&store, "N").await;
        for index in 1..=10 {
            put(
                &store,
                &table,
                json!({
                    "pk": {"S": "u"}, "sk": {"N": index.to_string()},
                    "tag": {"S": if index == 4 { String::new() } else { format!("t{index}") }}
                }),
            )
            .await;
        }
        let run = |condition: &str, values: Value, filter: Option<&str>| {
            let mut all = json!({":p": {"S": "u"}});
            for (name, value) in values.as_object().unwrap() {
                all[name] = value.clone();
            }
            let mut request = json!({
                "TableName": table, "KeyConditionExpression": condition,
                "ConsistentRead": true, "ExpressionAttributeValues": all
            });
            if let Some(filter) = filter {
                request["FilterExpression"] = json!(filter);
            }
            query(&store, request)
        };
        let found = run("pk = :p AND :lo <= sk", json!({":lo": {"N": "3"}}), None).await.unwrap();
        let expected: Vec<String> = (3..=10).map(|index| index.to_string()).collect();
        assert_eq!(strs(&items(&found), "sk", "N"), expected);
        let key_first = run("pk = :p AND sk >= :lo", json!({":lo": {"N": "3"}}), None).await.unwrap();
        assert_eq!(items(&found), items(&key_first));
        let found = run("pk = :p AND :hi > sk", json!({":hi": {"N": "4"}}), None).await.unwrap();
        assert_eq!(strs(&items(&found), "sk", "N"), ["1", "2", "3"]);
        let zero = json!({":zero": {"N": "0"}});
        let absent = run("pk = :p", zero.clone(), Some("size(nonexistent_attr) = :zero")).await.unwrap();
        assert_eq!((absent["Count"].clone(), absent["ScannedCount"].clone()), (json!(0), json!(10)));
        let empty = run("pk = :p", zero, Some("size(tag) = :zero")).await.unwrap();
        assert_eq!(strs(&items(&empty), "sk", "N"), ["4"]);
    }
);

// AWS behavioural:
// check_scan_and_query_filter_set_equality_compares_members_not_order_or_subset.
// py
store_test!(
    given_set_attributes_when_filter_compares_equality_then_members_decide_not_order_or_subset,
    |store| {
        let table = hash_range(&store, "S").await;
        let rows = [
            ("exact_ss", json!({"ssattr": {"SS": ["b", "a"]}})),
            ("subset_ss", json!({"ssattr": {"SS": ["a"]}})),
            ("superset_ss", json!({"ssattr": {"SS": ["a", "b", "c"]}})),
            ("exact_ns", json!({"nsattr": {"NS": ["2", "1"]}})),
            ("subset_ns", json!({"nsattr": {"NS": ["1"]}})),
            ("superset_ns", json!({"nsattr": {"NS": ["1", "2", "3"]}})),
            ("exact_bs", json!({"bsattr": {"BS": ["eQ==", "eA=="]}})),
            ("subset_bs", json!({"bsattr": {"BS": ["eA=="]}})),
            (
                "superset_bs",
                json!({"bsattr": {"BS": ["eA==", "eQ==", "eg=="]}}),
            ),
            ("missing_all", json!({})),
        ];
        let all: Vec<&str> = {
            let mut names: Vec<&str> = rows.iter().map(|(sk, _)| *sk).collect();
            names.sort();
            names
        };
        for (sk, attributes) in &rows {
            let mut item = json!({"pk": {"S": "p1"}, "sk": {"S": sk}});
            for (name, value) in attributes.as_object().unwrap() {
                item[name] = value.clone();
            }
            put(&store, &table, item).await;
        }
        let sorted_sks = |found: &Value| {
            let mut sks = strs(&items(found), "sk", "S");
            sks.sort();
            sks
        };
        for (attribute, value, exact) in [
            ("ssattr", json!({"SS": ["a", "b"]}), "exact_ss"),
            ("nsattr", json!({"NS": ["1", "2"]}), "exact_ns"),
            ("bsattr", json!({"BS": ["eA==", "eQ=="]}), "exact_bs"),
        ] {
            let complement: Vec<&str> = all.iter().copied().filter(|sk| *sk != exact).collect();
            for (operator, expected) in [("=", vec![exact]), ("<>", complement)] {
                let filter = format!("{attribute} {operator} :v");
                let scanned = scan(
                    &store,
                    json!({
                        "TableName": table, "FilterExpression": filter,
                        "ExpressionAttributeValues": {":v": value}, "ConsistentRead": true
                    }),
                )
                .await
                .unwrap();
                assert_eq!(sorted_sks(&scanned), expected, "Scan {filter}");
                if attribute == "ssattr" {
                    let queried = query(
                        &store,
                        json!({
                            "TableName": table, "KeyConditionExpression": "pk = :pk",
                            "FilterExpression": filter,
                            "ExpressionAttributeValues": {":v": value, ":pk": {"S": "p1"}},
                            "ConsistentRead": true
                        }),
                    )
                    .await
                    .unwrap();
                    assert_eq!(sorted_sks(&queried), expected, "Query {filter}");
                }
            }
        }
    }
);

// AWS behavioural:
// check_scan_exclusive_start_key_naming_a_deleted_item_resumes_without_error.py
store_test!(
    given_start_key_of_a_deleted_item_when_scan_resumes_then_exactly_the_unseen_items_return,
    |store| {
        let table = hash_only(&store).await;
        let all: std::collections::BTreeSet<String> =
            (0..16).map(|index| format!("item-{index:03}")).collect();
        for pk in &all {
            put(
                &store,
                &table,
                json!({"pk": {"S": pk}, "category": {"S": "keep"}}),
            )
            .await;
        }
        let first = scan(
            &store,
            json!({"TableName": table, "Limit": 5, "ConsistentRead": true}),
        )
        .await
        .unwrap();
        assert_eq!(items(&first).len(), 5);
        let key = first["LastEvaluatedKey"].clone();
        let seen: std::collections::BTreeSet<String> =
            strs(&items(&first), "pk", "S").into_iter().collect();
        let deleted = key["pk"]["S"].as_str().unwrap().to_owned();
        assert!(seen.contains(&deleted));
        let key_input = json!({"pk":{"S":deleted}});
        let changed=super::aws_behavioral_item_a_tests::call(&store,"UpdateItem",json!({"TableName":table,"Key":key_input,"UpdateExpression":"SET category = :drop","ExpressionAttributeValues":{":drop":{"S":"drop"}}})).await;
        super::aws_behavioral_item_a_tests::assert_ok(changed);
        assert_eq!(
            super::aws_behavioral_item_a_tests::get(&store, &table, key_input.clone())
                .await
                .unwrap()["category"],
            json!({"S":"drop"})
        );
        store
            .operations
            .delete_item(
                DeleteItemRequest::try_from(json!({
                    "TableName": table, "Key": {"pk": {"S": deleted}}
                }))
                .unwrap(),
            )
            .await
            .expect("delete item");
        assert!(
            super::aws_behavioral_item_a_tests::get(&store, &table, key_input)
                .await
                .is_none()
        );
        let resumed = pages(
            &store,
            "Scan",
            json!({
                "TableName": table, "ConsistentRead": true, "ExclusiveStartKey": key, "Limit":5,
                "FilterExpression": "category = :want",
                "ExpressionAttributeValues": {":want": {"S": "keep"}}
            }),
        )
        .await;
        for page in &resumed {
            assert!(items(page).iter().all(|row| row["category"]["S"] == "keep"
                && !seen.contains(row["pk"]["S"].as_str().unwrap())));
        }
        let found: std::collections::BTreeSet<String> =
            strs(&all_items(&resumed), "pk", "S").into_iter().collect();
        let expected: std::collections::BTreeSet<String> = all.difference(&seen).cloned().collect();
        assert_eq!(found, expected);
        let rest = pages(
            &store,
            "Scan",
            json!({"TableName": table, "ConsistentRead": true}),
        )
        .await;
        let remaining: std::collections::BTreeSet<String> =
            strs(&all_items(&rest), "pk", "S").into_iter().collect();
        let mut without = all.clone();
        without.remove(&deleted);
        assert_eq!(remaining, without);
    }
);

// AWS behavioural:
// check_scan_pages_at_1mb_with_and_without_never_matching_filter.py
store_test!(
    given_mixed_size_items_over_one_megabyte_when_scanned_then_pages_break_at_one_megabyte_with_and_without_a_filter,
    |store| {
        let table = hash_only(&store).await;
        let mut written = Vec::new();
        for index in 0..52 {
            let payload = if index % 2 == 0 { "x".repeat(50 * 1024) } else { "t".to_owned() };
            let item = json!({"pk": {"S": format!("i{index:03}")}, "payload": {"S": payload}});
            put(&store, &table, item.clone()).await;
            written.push(item);
        }
        let largest = written.iter().map(item_bytes).max().unwrap();
        let walked = pages(&store, "Scan", json!({"TableName": table, "ConsistentRead": true})).await;
        assert!(walked.len() >= 2);
        assert!(walked[0].get("LastEvaluatedKey").is_some());
        for page in &walked {
            let found = items(page);
            assert!(page_bytes(&found) <= ONE_MB + largest);
            assert_eq!(page["ScannedCount"], page["Count"]);
            assert_eq!(page["Count"], found.len());
        }
        let mut keys = strs(&all_items(&walked), "pk", "S");
        keys.sort();
        let expected: Vec<String> = (0..52).map(|index| format!("i{index:03}")).collect();
        assert_eq!(keys, expected);

        let filtered = pages(
            &store,
            "Scan",
            json!({
                "TableName": table, "ConsistentRead": true,
                "FilterExpression": "attribute_exists(no_such_attr)"
            }),
        )
        .await;
        assert!(filtered.len() >= 2);
        assert!(filtered[0].get("LastEvaluatedKey").is_some());
        assert!(filtered.iter().all(|page| page["Count"] == 0 && items(page).is_empty()));
        let scanned: u64 = filtered.iter().map(|page| page["ScannedCount"].as_u64().unwrap()).sum();
        assert_eq!(scanned, 52);
    }
);

// AWS behavioural:
// check_string_sort_key_ascii_byte_order_in_ranges_prefixes_and_paging.py
store_test!(
    given_string_sort_keys_when_queried_then_utf8_byte_order_governs_ranges_prefixes_and_paging,
    |store| {
        let table = hash_range(&store, "S").await;
        let byte_order = [
            "A", "B", "Z", "_", "a", "a b", "a-b", "aZ", "a_z", "ab", "b", "\u{e9}", "\u{4e2d}",
        ];
        for sk in byte_order.iter().rev() {
            put(&store, &table, json!({"pk": {"S": "p"}, "sk": {"S": sk}})).await;
        }
        let request = |condition: &str, values: Value, forward: bool, limit: Option<u64>| {
            let mut all = json!({":p": {"S": "p"}});
            for (name, value) in values.as_object().unwrap() {
                all[name] = value.clone();
            }
            let mut request = json!({
                "TableName": table, "KeyConditionExpression": condition,
                "ExpressionAttributeValues": all, "ConsistentRead": true,
                "ScanIndexForward": forward
            });
            if let Some(limit) = limit {
                request["Limit"] = json!(limit);
            }
            request
        };
        let sks = |walked: Vec<Value>| strs(&all_items(&walked), "sk", "S");
        let mut reversed = byte_order;
        reversed.reverse();
        assert_eq!(
            sks(pages(&store, "Query", request("pk = :p", json!({}), true, None)).await),
            byte_order
        );
        assert_eq!(
            sks(pages(&store, "Query", request("pk = :p", json!({}), false, None)).await),
            reversed
        );
        assert_eq!(
            sks(pages(
                &store,
                "Query",
                request(
                    "pk = :p AND sk BETWEEN :lo AND :hi",
                    json!({":lo": {"S": "_"}, ":hi": {"S": "b"}}),
                    true,
                    None
                )
            )
            .await),
            ["_", "a", "a b", "a-b", "aZ", "a_z", "ab", "b"]
        );
        assert_eq!(
            sks(pages(
                &store,
                "Query",
                request(
                    "pk = :p AND begins_with(sk, :pre)",
                    json!({":pre": {"S": "a"}}),
                    true,
                    None
                )
            )
            .await),
            ["a", "a b", "a-b", "aZ", "a_z", "ab"]
        );
        assert_eq!(
            sks(pages(
                &store,
                "Query",
                request("pk = :p", json!({}), true, Some(1))
            )
            .await),
            byte_order
        );
        assert_eq!(
            sks(pages(
                &store,
                "Query",
                request("pk = :p", json!({}), false, Some(1))
            )
            .await),
            reversed
        );
    }
);

// check_query_limit.py, check_query_pagination_exclusive_start_key.py,
// check_query_pagination_no_duplicates.py,
// check_scan_pagination_exclusive_start_key.py
store_test!(
    given_partitions_larger_than_the_requested_limit_when_paged_then_each_key_is_returned_once,
    |store| {
        let table = hash_range(&store, "S").await;
        for (group, total, limit) in [("lim", 10, 3), ("nodup", 15, 4)] {
            let expected: Vec<_> = (0..total).map(|n| format!("{n:03}")).collect();
            for k in &expected {
                put(&store, &table, json!({"pk":{"S":group},"sk":{"S":k}})).await;
            }
            let request = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":group}},"Limit":limit,"ConsistentRead":true});
            let paged = pages(&store, "Query", request.clone()).await;
            assert_eq!(paged.len(), 4);
            assert_eq!(strs(&all_items(&paged), "sk", "S"), expected);
            for page in &paged {
                let found = items(page);
                assert!(found.len() <= limit);
                assert_eq!(page["Count"], found.len());
                assert_eq!(page["ScannedCount"], found.len());
                if let Some(key) = page.get("LastEvaluatedKey") {
                    assert_eq!(key, &key_of(found.last().unwrap()));
                }
            }
            if group == "lim" {
                let first = &paged[0];
                assert_eq!(first["Count"], 3);
                assert_eq!(strs(&items(first), "sk", "S"), ["000", "001", "002"]);
                let mut rest = request;
                rest.as_object_mut().unwrap().remove("Limit");
                rest["ExclusiveStartKey"] = first["LastEvaluatedKey"].clone();
                let tail = query(&store, rest).await.unwrap();
                assert!(tail.get("LastEvaluatedKey").is_none());
                assert_eq!(strs(&items(&tail), "sk", "S"), expected[3..]);
            }
        }
        let scans = hash_only(&store).await;
        let expected: std::collections::BTreeSet<_> = (0..12).map(|n| format!("item{n}")).collect();
        for key in &expected {
            put(&store, &scans, json!({"pk":{"S":key}})).await;
        }
        let reads = pages(&store, "Scan", json!({"TableName":scans,"Limit":4})).await;
        assert!(reads.len() > 1);
        assert!(reads.iter().all(|page| items(page).len() <= 4));
        let values = strs(&all_items(&reads), "pk", "S");
        assert_eq!(values.len(), 12);
        assert_eq!(
            values
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
            expected
        );
    }
);

// check_query_limit_applied_before_filter_expression.py
// check_query_base_table_exclusive_start_key_partition_key_type_mismatch_rejected.py
store_test!(
    given_filtered_or_invalid_query_pages_when_resumed_then_the_cursor_follows_evaluated_keys,
    |store| {
        let table = hash_range(&store, "S").await;
        for i in 1..=5 {
            put(&store,&table,json!({"pk":{"S":"u1"},"sk":{"S":format!("{i:03}")},"state":{"S":if i==5 {"match"}else{"other"}}})).await;
        }
        let request = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"u1"},":m":{"S":"match"}},"FilterExpression":"#st = :m","ExpressionAttributeNames":{"#st":"state"},"ConsistentRead":true});
        let mut limited = request.clone();
        limited["Limit"] = json!(2);
        let walked = pages(&store, "Query", limited).await;
        assert_eq!(walked.len(), 3);
        assert_eq!(walked[0]["Count"], 0);
        assert!(items(&walked[0]).is_empty());
        assert_eq!(walked[0]["ScannedCount"], 2);
        assert_eq!(
            walked[0]["LastEvaluatedKey"],
            json!({"pk":{"S":"u1"},"sk":{"S":"002"}})
        );
        assert_eq!(
            walked
                .iter()
                .map(|page| page["ScannedCount"].as_u64().unwrap())
                .sum::<u64>(),
            5
        );
        assert_eq!(strs(&all_items(&walked), "sk", "S"), ["005"]);
        let plain = query(&store, request).await.unwrap();
        assert_eq!(plain["Count"], 1);
        assert_eq!(plain["ScannedCount"], 5);
        assert!(plain.get("LastEvaluatedKey").is_none());
        assert_eq!(strs(&items(&plain), "sk", "S"), ["005"]);
        for k in ["s0", "s1", "s2"] {
            put(&store, &table, json!({"pk":{"S":"p0"},"sk":{"S":k}})).await;
        }
        let request = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"p0"}},"ConsistentRead":true});
        let mut first = request.clone();
        first["Limit"] = json!(1);
        let page = query(&store, first).await.unwrap();
        assert_eq!(strs(&items(&page), "sk", "S"), ["s0"]);
        let mut resumed = request.clone();
        resumed["ExclusiveStartKey"] = page["LastEvaluatedKey"].clone();
        let mut bad = resumed.clone();
        bad["ExclusiveStartKey"]["pk"] = json!({"N":"1"});
        expect_failure(
            "wrong partition type",
            query(&store, bad).await,
            "ValidationException",
            "The provided starting key is invalid",
        );
        let tail = query(&store, resumed).await.unwrap();
        assert_eq!(strs(&items(&tail), "sk", "S"), ["s1", "s2"]);
        assert!(tail.get("LastEvaluatedKey").is_none());
    }
);

// check_scan_1mb_page_boundary_counts_attribute_name_bytes_not_only_values.py
// check_scan_1mb_page_is_the_minimal_byte_prefix_crossing_the_limit.py
// check_scan_1mb_page_boundary_on_a_hash_only_table_with_small_attributes.py
store_test!(
    given_name_or_value_heavy_rows_when_a_scan_reaches_one_mib_then_the_next_item_resumes_on_the_following_page,
    |store| {
        const ROW_BYTES:usize=87_400;
        for names in [true,false] {
            let table=hash_range(&store,"S").await;
            let base=|n:usize|json!({"pk":{"S":"shard"},"sk":{"S":format!("{n:03}")}});
            let remaining=ROW_BYTES-item_bytes(&base(0))-2;
            let names_a="a".repeat(remaining/2);
            let names_b="b".repeat(remaining-remaining/2);
            for i in 0..13 {
                let mut record=base(i);
                if names {record[&names_a]=json!({"S":"x"});record[&names_b]=json!({"S":"y"});}
                else {record["v"]=json!({"S":"x".repeat(ROW_BYTES-item_bytes(&record)-1)});}
                assert_eq!(item_bytes(&record),ROW_BYTES);
                put(&store,&table,record).await;
                if i>=10 {
                    let walked=pages(&store,"Scan",json!({"TableName":table,"ConsistentRead":true})).await;
                    assert_eq!(walked[0]["Count"],11);assert_eq!(walked[0]["ScannedCount"],11);assert_eq!(page_bytes(&items(&walked[0])),11*ROW_BYTES);
                    assert_eq!(walked.len(),if i==10 {1}else{2});
                    if i>10 {
                        assert!(walked[0].get("LastEvaluatedKey").is_some());assert_eq!(walked[1]["Count"],i-10);assert_eq!(walked[1]["ScannedCount"],i-10);
                    }
                    assert!(walked.last().unwrap().get("LastEvaluatedKey").is_none());
                    let mut keys=strs(&all_items(&walked),"sk","S");keys.sort();assert_eq!(keys,(0..=i).map(|n|format!("{n:03}")).collect::<Vec<_>>());
                }
            }
        }
        let table=hash_only(&store).await;
        for n in 0..30 {
            put(&store,&table,json!({"pk":{"S":format!("item-{n:04}")},"v":{"S":"x".repeat(50*1024)}})).await;
            if n==9 {
                for strong in [true,false] {
                    let first=scan(&store,json!({"TableName":table,"ConsistentRead":strong,"ReturnConsumedCapacity":"TOTAL"})).await.unwrap();
                    assert_eq!(first["Count"],10);assert_eq!(first["ScannedCount"],10);assert!(first.get("LastEvaluatedKey").is_none());assert_eq!(first["ConsumedCapacity"]["CapacityUnits"].as_f64(),Some(0.0));
                }
            }
        }
        let all=pages(&store,"Scan",json!({"TableName":table,"ConsistentRead":true})).await;
        assert!(all.len()>=2);
        let everything=all_items(&all);let mut consumed=0;
        for (i,page) in all.iter().enumerate() {
            let rows=items(page);assert_eq!(page["Count"],rows.len());assert_eq!(page["ScannedCount"],rows.len());
            consumed+=rows.len();
            if page.get("LastEvaluatedKey").is_some(){assert_maximal_prefix(&rows,&everything[consumed],i+1);}
        }
        let mut keys=strs(&everything,"pk","S");keys.sort();assert_eq!(keys,(0..30).map(|n|format!("item-{n:04}")).collect::<Vec<_>>());
    }
);

// check_query_key_condition_clause_order_matches_across_operators.py
store_test!(
    given_sort_key_predicates_before_or_after_the_partition_key_when_queried_then_both_directions_match,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok, call};
        let table = hash_range(&store, "S").await;
        let desc = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
        assert_eq!(desc["Table"]["TableStatus"], "ACTIVE");
        assert_eq!(desc["Table"]["KeySchema"], json!([
            {"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}
        ]));
        let row = |pk: &str, sk: &str| json!({"pk":{"S":pk},"sk":{"S":sk}});
        for (partition, key) in [("p1","a"),("p1","b0"),("p1","b1"),("p2","b0")] {
            put(&store, &table, row(partition,key)).await;
        }
        for (predicate, mut values) in [
            ("sk >= :s", json!({":s":{"S":"b0"}})),
            ("sk BETWEEN :lo AND :hi", json!({":lo":{"S":"b0"},":hi":{"S":"b1"}})),
            ("begins_with(sk, :q)", json!({":q":{"S":"b"}})),
        ] {
            values[":p"] = json!({"S":"p1"});
            for condition in [format!("{predicate} AND pk = :p"), format!("pk = :p AND {predicate}")] {
                for forward in [true, false] {
                    let result=query(&store,json!({"TableName":table,"KeyConditionExpression":condition,
                        "ExpressionAttributeValues":values,"ScanIndexForward":forward,"ConsistentRead":true})).await.unwrap();
                    let mut expected=[row("p1","b0"),row("p1","b1")];
                    if !forward {expected.reverse();}
                    assert_eq!(result["Items"],json!(expected),"{condition}, forward={forward}");
                }
            }
        }
    }
);

// check_query_exclusive_start_key_never_written_item_returns_empty_page_and_missing_sort_key_rejected.py
store_test!(
    given_an_unwritten_query_cursor_when_resumed_then_rows_follow_its_position,
    |store| {
        let table = hash_range(&store, "S").await;
        let row = |sk: &str| json!({"pk":{"S":"x"},"sk":{"S":sk}});
        let records: Vec<_> = (0..10).map(|n| row(&format!("{n:03}"))).collect();
        for item in &records {
            put(&store, &table, item.clone()).await;
        }
        let base = json!({"TableName":table,"KeyConditionExpression":"pk = :p",
            "ExpressionAttributeValues":{":p":{"S":"x"}},"ConsistentRead":true});
        for (key, expected) in [("004a", &records[5..]), ("999", &records[10..])] {
            let mut request = base.clone();
            request["ExclusiveStartKey"] = row(key);
            let output = query(&store, request).await.unwrap();
            assert_eq!(output["Items"], json!(expected));
            assert_eq!(output["Count"], expected.len());
            assert!(output.get("LastEvaluatedKey").is_none());
        }
        let mut invalid = base.clone();
        invalid["ExclusiveStartKey"] = json!({"pk":{"S":"x"}});
        expect_failure(
            "missing sort key",
            query(&store, invalid).await,
            "ValidationException",
            "The provided starting key is invalid",
        );
        assert_eq!(query(&store, base).await.unwrap()["Items"], json!(records));
    }
);

// check_query_filter_expression_operators_match_scan_twin_in_partition.py
store_test!(
    given_the_same_filter_when_query_and_scan_read_one_partition_then_matching_keys_agree,
    |store| {
        let table = hash_range(&store, "S").await;
        for item in [
            json!({"pk":{"S":"p1"},"sk":{"S":"i1"},"desc":{"S":"fast shipping notice"},"category":{"S":"alpha-priority"},"roles":{"SS":["admin","packer"]},"score":{"N":"5"},"state":{"S":"placed"}}),
            json!({"pk":{"S":"p1"},"sk":{"S":"i2"},"desc":{"S":"international customs hold notice"},"category":{"S":"beta-priority"},"roles":{"SS":["packer"]},"score":{"N":"12"},"state":{"S":"held"}}),
            json!({"pk":{"S":"p1"},"sk":{"S":"i3"},"desc":{"S":"notice of refund"},"category":{"S":"alpha-priority"},"roles":{"SS":["admin"]},"score":{"N":"20"},"state":{"S":"placed"}}),
            json!({"pk":{"S":"p1"},"sk":{"S":"i4"},"desc":{"S":"late"},"category":{"S":"gamma-priority"},"roles":{"SS":["reader"]},"score":{"N":"30"},"state":{"S":"shipped"}}),
            json!({"pk":{"S":"p1"},"sk":{"S":"i5"},"desc":{"S":"notice"},"category":{"S":"alpha-priority"},"roles":{"SS":["packer","reader"]},"score":{"N":"25"},"state":{"S":"returned"}}),
            json!({"pk":{"S":"p2"},"sk":{"S":"i6"},"desc":{"S":"notice of notice"},"category":{"S":"alpha-priority"},"roles":{"SS":["admin"]},"score":{"N":"15"},"state":{"S":"placed"}}),
        ] {
            put(&store, &table, item).await;
        }
        for (expr, aliases, values, expected) in [
            (
                "contains(#d, :v)",
                json!({"#d":"desc"}),
                json!({":v":{"S":"notice"}}),
                json!(["i1", "i2", "i3", "i5"]),
            ),
            (
                "contains(#r, :v)",
                json!({"#r":"roles"}),
                json!({":v":{"S":"admin"}}),
                json!(["i1", "i3"]),
            ),
            (
                "contains(#r, :v)",
                json!({"#r":"roles"}),
                json!({":v":{"S":""}}),
                json!([]),
            ),
            (
                "NOT contains(#r, :v)",
                json!({"#r":"roles"}),
                json!({":v":{"S":"packer"}}),
                json!(["i3", "i4"]),
            ),
            (
                "begins_with(#c, :v)",
                json!({"#c":"category"}),
                json!({":v":{"S":"alpha"}}),
                json!(["i1", "i3", "i5"]),
            ),
            (
                "#sc BETWEEN :lo AND :hi",
                json!({"#sc":"score"}),
                json!({":lo":{"N":"10"},":hi":{"N":"25"}}),
                json!(["i2", "i3", "i5"]),
            ),
            (
                "#st IN (:a, :b)",
                json!({"#st":"state"}),
                json!({":a":{"S":"placed"},":b":{"S":"held"}}),
                json!(["i1", "i2", "i3"]),
            ),
            (
                "#st = :a OR #c = :b",
                json!({"#st":"state","#c":"category"}),
                json!({":a":{"S":"shipped"},":b":{"S":"beta-priority"}}),
                json!(["i2", "i4"]),
            ),
            (
                "size(#d) > :n",
                json!({"#d":"desc"}),
                json!({":n":{"N":"15"}}),
                json!(["i1", "i2", "i3"]),
            ),
        ] {
            let scan_request = json!({"TableName":table,"ConsistentRead":true,
                "FilterExpression":expr,"ExpressionAttributeNames":aliases,"ExpressionAttributeValues":values});
            let mut query_request = scan_request.clone();
            query_request["KeyConditionExpression"] = json!("#pk = :pk");
            query_request["ExpressionAttributeNames"]["#pk"] = json!("pk");
            query_request["ExpressionAttributeValues"][":pk"] = json!({"S":"p1"});
            let result = query(&store, query_request).await.unwrap();
            let matches = strs(&items(&result), "sk", "S");
            assert_eq!(json!(matches), expected, "{expr}");
            assert_eq!(result["Count"], matches.len());
            assert_eq!(result["ScannedCount"], 5);
            let scan_items = all_items(&pages(&store, "Scan", scan_request).await);
            let mut in_partition: Vec<_> = scan_items
                .iter()
                .filter(|item| item["pk"]["S"] == "p1")
                .map(|item| item["sk"]["S"].as_str().unwrap())
                .collect();
            in_partition.sort_unstable();
            assert_eq!(in_partition, matches, "{expr}");
        }
    }
);

// Ordinary batch-write and unsegmented scan controls in the source parallel
// Scan cases.
// check_parallel_scan_segment_co_locates_every_sort_key_under_one_partition_key.py
// check_parallel_scan_segments_partition_the_table_exactly_once.py
// check_parallel_scan_totalsegments_4_segments_nest_exactly_inside_totalsegments_2_halves.py
store_test!(
    given_partition_and_sort_key_batches_when_scanned_without_segments_then_all_rows_are_returned,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok, call};
        let composite = hash_range(&store, "S").await;
        let mut repeated = Vec::new();
        for n in 0..16 {
            for sk in ["sk-a", "sk-b", "sk-c", "sk-d"] {
                repeated.push(json!({"pk":{"S":format!("pk{n:03}")},"sk":{"S":sk}}));
            }
        }
        let hash_only_rows = |prefix: &str, total| {
            (0..total)
                .map(|n| json!({"pk":{"S":format!("{prefix}{n:04}")}}))
                .collect::<Vec<_>>()
        };
        for (table, records) in [
            (composite, repeated),
            (hash_only(&store).await, hash_only_rows("ITEM#", 200)),
            (hash_only(&store).await, hash_only_rows("nest-", 256)),
        ] {
            for group in records.chunks(25) {
                let writes: Vec<_> = group
                    .iter()
                    .map(|row| json!({"PutRequest":{"Item":row}}))
                    .collect();
                let response = assert_ok(
                    call(
                        &store,
                        "BatchWriteItem",
                        json!({"RequestItems":{&table:writes}}),
                    )
                    .await,
                );
                assert_eq!(response["UnprocessedItems"], json!({}));
            }
            let request = json!({"TableName":table,"ConsistentRead":true});
            let sorted = |rows: &[Value]| {
                let mut keys: Vec<_> = rows
                    .iter()
                    .map(|item| (item["pk"].clone(), item["sk"].clone()))
                    .map(|(pk, sk)| (pk.to_string(), sk.to_string()))
                    .collect();
                keys.sort();
                keys
            };
            let expected = sorted(&records);
            let initial = pages(&store, "Scan", request.clone()).await;
            assert_eq!(sorted(&all_items(&initial)), expected);
            if records.len() == 200 {
                let final_scan = pages(&store, "Scan", request).await;
                assert_eq!(sorted(&all_items(&final_scan)), expected);
            }
        }
    }
);

// check_lsi_projection_include_echoes_non_key_attributes.py
store_test!(
    given_a_table_with_local_index_definitions_when_described_then_the_global_include_projection_is_preserved,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok,call};
        let table=unique_table_name();
        let mut request=json!({"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"},{"AttributeName":"li_inc","AttributeType":"S"},{"AttributeName":"li_all","AttributeType":"S"},{"AttributeName":"li_keys","AttributeType":"S"},{"AttributeName":"gi_inc","AttributeType":"S"}],"LocalSecondaryIndexes":[{"IndexName":"lsi_include","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"li_inc","KeyType":"RANGE"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["p1","p2","p3"]}},{"IndexName":"lsi_all","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"li_all","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}},{"IndexName":"lsi_keys","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"li_keys","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}],"GlobalSecondaryIndexes":[{"IndexName":"gsi_include","KeySchema":[{"AttributeName":"gi_inc","KeyType":"HASH"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["p1","p2","p3"]}}],"BillingMode":"PAY_PER_REQUEST"});
        request["TableName"]=json!(table.as_ref());
        assert_ok(call(&store,"CreateTable",request).await);
        let response=assert_ok(call(&store,"DescribeTable",json!({"TableName":table.as_ref()})).await);
        let indexes=response["Table"]["GlobalSecondaryIndexes"].as_array().unwrap();
        assert_eq!(indexes.len(),1);
        assert_eq!(indexes[0]["IndexName"],"gsi_include");
        assert_eq!(indexes[0]["Projection"],json!({"ProjectionType":"INCLUDE","NonKeyAttributes":["p1","p2","p3"]}));
    }
);

// check_query_value_first_range_comparison_on_hash_key_wrong_type.py
// check_query_value_first_key_condition_operand_message_states_operator_as_written.py
store_test!(
    given_reversed_key_comparisons_when_operands_are_invalid_then_messages_name_the_written_operator,
    |store| {
        let composite=hash_range(&store,"S").await;
        let simple=hash_only(&store).await;
        for key in ["a","b","c"] {
            put(&store,&composite,json!({"pk":{"S":"p"},"sk":{"S":key}})).await;
            put(&store,&simple,json!({"pk":{"S":key}})).await;
        }
        for op in ["<","<=",">",">="] {
            for (field,table) in [("pk",&simple),("sk",&composite)] {
                for predicate in [format!(":v {op} {field}"),format!("{field} {op} :v")] {
                    let on_hash=field=="pk";
                    let condition=if on_hash {predicate}else{format!("pk = :p AND {predicate}")};
                    let bool_error=format!("Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: {op}, operand type: BOOL");
                    for (operand,message) in [
                        (json!({"BOOL":true}),bool_error.as_str()),
                        (json!({"S":"x"}),"Query key condition not supported"),
                        (json!({"N":"1"}),"One or more parameter values were invalid: Condition parameter type does not match schema type"),
                    ] {
                        if !on_hash && operand.get("BOOL").is_none() {continue;}
                        let mut values=json!({":v":operand});
                        if !on_hash {values[":p"]=json!({"S":"p"});}
                        let request=json!({"TableName":table,"KeyConditionExpression":condition,"ExpressionAttributeValues":values});
                        expect_failure(&condition,query(&store,request).await,"ValidationException",message);
                    }
                }
            }
        }
        let result=query(&store,json!({"TableName":simple,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"b"}},"ConsistentRead":true})).await.unwrap();
        assert_eq!(strs(&items(&result),"pk","S"),["b"]);
        let result=query(&store,json!({"TableName":composite,"KeyConditionExpression":"pk = :p AND :lo <= sk","ExpressionAttributeValues":{":p":{"S":"p"},":lo":{"S":"b"}},"ConsistentRead":true})).await.unwrap();
        assert_eq!(strs(&items(&result),"sk","S"),["b","c"]);
    }
);

// check_scan_gsi_include_projection_unprojected_attribute_rejected_base_table_contrast.py
// check_query_key_condition_expression_third_predicate_rejected.py
store_test!(
    given_a_status_index_when_scanning_projections_or_querying_extra_keys_then_the_index_schema_applies,
    |store| {
        let table=make_table(&store,&[("pk","S","HASH"),("sk","S","RANGE")],
            &[("status","S"),("createdAt","S")],
            vec![gsi("status-index",&[("status","HASH"),("createdAt","RANGE")],json!({"ProjectionType":"INCLUDE","NonKeyAttributes":["summary"]}))]).await;
        let base=json!({"TableName":table,"IndexName":"status-index"});
        for (expr,want) in [
            ("#s = :s AND #c > :c",None),
            ("#s = :s AND alternate = :a",Some("Query condition missed key schema element: createdAt")),
            ("#s = :s AND #c > :c AND alternate = :a",Some("The number of query conditions (3) exceeds the number of key attributes defined in the schema (2)")),
            ("#s = :s",None),
        ] {
            let mut req=base.clone();
            req["KeyConditionExpression"]=json!(expr);
            req["ExpressionAttributeNames"]=json!({"#s":"status"});
            req["ExpressionAttributeValues"]=json!({":s":{"S":"open"}});
            if expr.contains("#c") {req["ExpressionAttributeNames"]["#c"]=json!("createdAt");req["ExpressionAttributeValues"][":c"]=json!({"S":"2020-01-01"});}
            if expr.contains(":a") {req["ExpressionAttributeValues"][":a"]=json!({"S":"a1"});}
            let output=query(&store,req).await;
            if let Some(message)=want {expect_failure(expr,output,"ValidationException",message);}
            else {assert_eq!(output.unwrap()["Count"],0);}
        }
        let mut index_rows=Vec::new();
        let mut base_rows=Vec::new();
        for (n,status,word) in [(1,"available","one"),(2,"pending","two")] {
            let mut row=json!({"pk":{"S":format!("ITEM#{n}")},"sk":{"S":"META"},"status":{"S":status},
                "createdAt":{"S":format!("2024-01-0{n}T00:00:00Z")},"summary":{"S":format!("Summary {word}")}});
            index_rows.push(row.clone());
            row["details"]=json!({"S":format!("Detail {word}")});
            base_rows.push(json!({"pk":row["pk"],"sk":row["sk"],"details":row["details"]}));
            put(&store,&table,row).await;
        }
        for select in [None,Some("SPECIFIC_ATTRIBUTES")] {
            let mut req=base.clone();
            req["ProjectionExpression"]=json!("details");
            if let Some(select)=select {req["Select"]=json!(select);}
            expect_failure("details",scan(&store,req).await,"ValidationException",
                "One or more parameter values were invalid: Global secondary index status-index does not project [details]");
        }
        let mut projected=base;
        projected["Select"]=json!("ALL_PROJECTED_ATTRIBUTES");
        for (request,expected) in [(projected,index_rows),(json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"pk, sk, details"}),base_rows)] {
            let mut result=items(&scan(&store,request).await.unwrap());
            result.sort_by_key(|row|row["pk"]["S"].as_str().unwrap().to_owned());
            assert_eq!(result,expected);
        }
    }
);

// check_table_arn_accepted_wherever_table_name_is.py
// check_table_arn_addresses_a_table_wherever_a_name_does.py
store_test!(
    given_a_table_arn_when_reading_or_writing_then_only_well_formed_table_names_address_the_data,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok, assert_validation, call};
        let table = hash_only(&store).await;
        let desc = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
        let arn = desc["Table"]["TableArn"].as_str().unwrap();
        assert!(arn.ends_with(&format!(":table/{table}")));
        for (writing, reading, key) in [(&*table, arn, "by-name"), (arn, &*table, "by-arn")] {
            let row = json!({"pk":{"S":key},"d":{"S":format!("written-{key}")}});
            assert_ok(call(&store, "PutItem", json!({"TableName":writing,"Item":row})).await);
            let got = assert_ok(
                call(
                    &store,
                    "GetItem",
                    json!({"TableName":reading,"ConsistentRead":true,"Key":{"pk":{"S":key}}}),
                )
                .await,
            );
            assert_eq!(got["Item"], row);
        }
        let result=query(&store,json!({"TableName":arn,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"by-arn"}}})).await.unwrap();
        assert_eq!(result["Count"], 1);
        assert_eq!(result["Items"][0]["d"], json!({"S":"written-by-arn"}));
        let desc = assert_ok(call(&store, "DescribeTable", json!({"TableName":arn})).await);
        assert_eq!(desc["Table"]["TableArn"], arn);
        assert_eq!(desc["Table"]["TableName"], table);
        assert_ok(
            call(
                &store,
                "DeleteItem",
                json!({"TableName":arn,"Key":{"pk":{"S":"by-name"}}}),
            )
            .await,
        );
        let gone = assert_ok(
            call(
                &store,
                "GetItem",
                json!({"TableName":table,"ConsistentRead":true,"Key":{"pk":{"S":"by-name"}}}),
            )
            .await,
        );
        assert!(gone.get("Item").is_none());
        for (bad, reason) in [
            (
                format!("{table}/x"),
                "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ),
            (
                "not/a/name".to_owned(),
                "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            ),
            (
                arn.replacen(":dynamodb:", "::", 1),
                "Valid ARN format is \
                 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
                 where Resource name must have length less than or equal to 255, Resource name \
                 must have length greater than or equal to 3, Resource name must satisfy regular \
                 expression pattern: [a-zA-Z0-9_.-]+",
            ),
            (arn.replace(":table/", ":stream/"), "Invalid resource type"),
            (arn.replace(":table/", ":dummy/"), "Invalid resource type"),
        ] {
            let message = format!(
                "1 validation error detected: Value '{bad}' at 'tableName' failed to satisfy \
                 constraint: {reason}"
            );
            assert_validation(
                &call(
                    &store,
                    "GetItem",
                    json!({"TableName":bad,"Key":{"pk":{"S":"by-arn"}}}),
                )
                .await,
                &message,
            );
            assert_validation(
                &call(
                    &store,
                    "PutItem",
                    json!({"TableName":bad,"Item":{"pk":{"S":"smuggled"}}}),
                )
                .await,
                &message,
            );
        }
        for name in [&*table, arn] {
            let response = assert_ok(
                call(
                    &store,
                    "GetItem",
                    json!({"TableName":name,"Key":{"pk":{"S":"smuggled"}},"ConsistentRead":true}),
                )
                .await,
            );
            assert!(response.get("Item").is_none());
            assert_eq!(
                scan(
                    &store,
                    json!({"TableName":name,"Select":"COUNT","ConsistentRead":true})
                )
                .await
                .unwrap()["Count"],
                1
            );
        }
    }
);

// check_ddb_numeric_sort_key_magnitude_ceiling_rejected.py
// check_key_condition_illegal_sort_key_operator_rejected.py (the two ACTIVE
// table controls)
store_test!(
    given_numeric_sort_key_magnitude_at_the_ceiling_when_overflows_are_rejected_then_only_the_boundary_item_remains,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok,assert_validation,call};
        let table=hash_range(&store,"N").await;
        let string_table=hash_range(&store,"S").await;
        for name in [&table,&string_table] {
            let description=assert_ok(call(&store,"DescribeTable",json!({"TableName":name})).await);
            assert_eq!(description["Table"]["TableStatus"],"ACTIVE");
        }
        let record=|sk:&str|json!({"pk":{"S":"k"},"sk":{"N":sk}});
        put(&store,&table,record("9.9999999999999999999999999999999999999E+125")).await;
        let expected=record(&("9".repeat(38)+&"0".repeat(88)));
        let request=json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"k"}},"ConsistentRead":true});
        assert_eq!(query(&store,request.clone()).await.unwrap()["Items"],json!([expected]));
        for value in ["1E+126","-1E+126"] {
            let reply=call(&store,"PutItem",json!({"TableName":table,"Item":record(value)})).await;
            assert_validation(&reply,"1 validation error detected: Number overflow. Attempting to store a number with magnitude larger than supported range");
        }
        assert_eq!(query(&store,request).await.unwrap()["Items"],json!([expected]));
    }
);

#[tokio::test]
async fn given_recent_and_refused_writes_when_strong_scan_pages_then_each_committed_row_appears_once()
 {
    use super::aws_behavioral_item_a_tests::{
        assert_condition_failed, assert_ok, call, pk_table, put,
    };
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let row = |pk: &str, qty: &str| json!({"pk":{"S":pk},"qty":{"N":qty}});
    for key in ["apple", "birch", "cedar", "dune", "ember"] {
        assert_ok(put(&store, &table, row(key, "10")).await);
    }
    let update = |key: &str, expected: &str| {
        call(
            &store,
            "UpdateItem",
            json!({"TableName":table,
        "Key":{"pk":{"S":key}},"UpdateExpression":"SET qty = qty + :step","ConditionExpression":"qty = :was",
        "ExpressionAttributeValues":{":step":{"N":"5"},":was":{"N":expected}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"}),
        )
    };
    assert_ok(update("apple", "10").await);
    assert_ok(call(&store,"DeleteItem",json!({"TableName":table,"Key":{"pk":{"S":"birch"}},"ConditionExpression":"attribute_exists(pk)"})).await);
    assert_ok(call(&store,"PutItem",json!({"TableName":table,"Item":row("fjord","3"),"ConditionExpression":"attribute_not_exists(pk)"})).await);
    let denied = update("cedar", "999").await;
    assert_condition_failed(&denied);
    assert_eq!(denied.1["Item"], row("cedar", "10"));
    assert_condition_failed(&call(&store,"PutItem",json!({"TableName":table,"Item":row("ghost","1"),"ConditionExpression":"attribute_exists(pk)"})).await);
    let mut request = json!({"TableName":table,"ConsistentRead":true,"Limit":2});
    let mut seen = Vec::new();
    loop {
        let page = assert_ok(call(&store, "Scan", request.clone()).await);
        let rows = page["Items"].as_array().unwrap();
        assert!(rows.len() <= 2);
        for item in rows {
            assert!(!seen.iter().any(|prior: &Value| prior["pk"] == item["pk"]));
            seen.push(item.clone());
        }
        if let Some(key) = page.get("LastEvaluatedKey") {
            request["ExclusiveStartKey"] = key.clone();
        } else {
            break;
        }
    }
    seen.sort_by_key(|r| r["pk"]["S"].as_str().unwrap().to_owned());
    assert_eq!(
        seen,
        [
            row("apple", "15"),
            row("cedar", "10"),
            row("dune", "10"),
            row("ember", "10"),
            row("fjord", "3")
        ]
    );
    store.finish().await;
}

// check_query_base_table_primary_key_in_filter_expression_rejected.py
// check_query_filter_expression_between_reversed_bounds_rejected.py
// check_query_unbalanced_nested_key_condition_rejected.py
store_test!(
    given_source_query_refusals_when_valid_reads_repeat_then_seeded_rows_are_unchanged,
    |store| {
        let table = hash_range(&store, "S").await;
        let row = json!({"pk":{"S":"p1"},"sk":{"S":"s1"},"status":{"S":"ok"}});
        put(&store, &table, row.clone()).await;
        let control = json!({"TableName":table,"KeyConditionExpression":"pk = :p","FilterExpression":"#s = :v","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":p":{"S":"p1"},":v":{"S":"ok"}}});
        assert_eq!(query(&store, control).await.unwrap()["Count"], 1);
        for (attribute, value) in [("pk", "p1"), ("sk", "s1")] {
            let request = json!({"TableName":table,"KeyConditionExpression":"pk = :p","FilterExpression":format!("{attribute} = :v"),"ExpressionAttributeValues":{":p":{"S":"p1"},":v":{"S":value}}});
            expect_failure(
                attribute,
                query(&store, request).await,
                "ValidationException",
                &format!(
                    "Filter Expression can only contain non-primary key attributes: Primary key \
                     attribute: {attribute}"
                ),
            );
        }
        assert_eq!(
            scan(&store, json!({"TableName":table,"ConsistentRead":true}))
                .await
                .unwrap()["Items"],
            json!([row])
        );
        let balanced = json!({"TableName":table,"KeyConditionExpression":"(pk = :p AND (sk = :s))","ExpressionAttributeValues":{":p":{"S":"p1"},":s":{"S":"s1"}},"ConsistentRead":true});
        assert_eq!(query(&store, balanced.clone()).await.unwrap()["Count"], 1);
        let mut unbalanced = balanced.clone();
        unbalanced["KeyConditionExpression"] = json!("(pk = :p AND (sk = :s)");
        expect_failure(
            "unbalanced",
            query(&store, unbalanced).await,
            "ValidationException",
            "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \")\"",
        );
        assert_eq!(query(&store, balanced).await.unwrap()["Count"], 1);

        let scores = hash_range(&store, "S").await;
        for (sk, score) in [("i1", "5"), ("i2", "15"), ("i3", "30")] {
            put(
                &store,
                &scores,
                json!({"pk":{"S":"p1"},"sk":{"S":sk},"score":{"N":score}}),
            )
            .await;
        }
        let ascending = json!({"TableName":scores,"ConsistentRead":true,"KeyConditionExpression":"pk = :pk","FilterExpression":"#sc BETWEEN :lo AND :hi","ExpressionAttributeNames":{"#sc":"score"},"ExpressionAttributeValues":{":pk":{"S":"p1"},":lo":{"N":"10"},":hi":{"N":"25"}}});
        assert_eq!(
            strs(
                &items(&query(&store, ascending.clone()).await.unwrap()),
                "sk",
                "S"
            ),
            ["i2"]
        );
        let mut reversed = ascending.clone();
        reversed["FilterExpression"] = json!("#sc BETWEEN :hi AND :lo");
        expect_failure(
            "reversed",
            query(&store, reversed).await,
            "ValidationException",
            "Invalid FilterExpression: The BETWEEN operator requires upper bound to be greater \
             than or equal to lower bound; lower bound operand: AttributeValue: {N:25}, upper \
             bound operand: AttributeValue: {N:10}",
        );
        assert_eq!(
            strs(&items(&query(&store, ascending).await.unwrap()), "sk", "S"),
            ["i2"]
        );
    }
);

// check_query_limit_zero_rejected.py
// check_query_never_returns_an_empty_page_with_a_last_evaluated_key.py
// check_scan_exclusive_start_key_naming_an_attribute_outside_the_key_schema_rejected.py
store_test!(
    given_source_limit_and_resume_controls_when_invalid_reads_are_refused_then_scan_rows_remain,
    |store| {
        let table = hash_only(&store).await;
        put(&store, &table, json!({"pk":{"S":"lz-1"}})).await;
        let query_control = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"lz-1"}},"Limit":1});
        assert_eq!(
            query(&store, query_control.clone()).await.unwrap()["Count"],
            1
        );
        assert_eq!(
            scan(&store, json!({"TableName":table,"Limit":1}))
                .await
                .unwrap()["Count"],
            1
        );
        let mut invalid = query_control;
        invalid["Limit"] = json!(0);
        expect_failure(
            "query limit",
            query(&store, invalid).await,
            "ValidationException",
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member \
             must have value greater than or equal to 1",
        );
        expect_failure(
            "scan limit",
            scan(&store, json!({"TableName":table,"Limit":0})).await,
            "ValidationException",
            "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: \
             Member must have value greater than or equal to 1",
        );
        let empty = hash_only(&store).await;
        for n in 0..4 {
            put(&store, &empty, json!({"pk":{"S":format!("p{n}")}})).await;
        }
        let result = query(&store,json!({"TableName":empty,"KeyConditionExpression":"pk = :v","ExpressionAttributeValues":{":v":{"S":"no-such-key"}}})).await.unwrap();
        assert_eq!(result["Count"], 0);
        assert!(result.get("LastEvaluatedKey").is_none());
        assert!(
            scan(&store, json!({"TableName":empty,"Limit":1}))
                .await
                .unwrap()
                .get("LastEvaluatedKey")
                .is_some()
        );
        let resumed = hash_only(&store).await;
        let seed: Vec<_> = (0..5).map(|n| format!("item-{n:03}")).collect();
        for pk in &seed {
            put(&store, &resumed, json!({"pk":{"S":pk}})).await;
        }
        let first = scan(
            &store,
            json!({"TableName":resumed,"Limit":1,"ConsistentRead":true}),
        )
        .await
        .unwrap();
        let key = first["LastEvaluatedKey"].clone();
        let rest = scan(
            &store,
            json!({"TableName":resumed,"ExclusiveStartKey":key,"ConsistentRead":true}),
        )
        .await
        .unwrap();
        let mut got = strs(&items(&rest), "pk", "S");
        got.sort();
        let expected: Vec<_> = seed
            .iter()
            .filter(|pk| key["pk"]["S"] != pk.as_str())
            .cloned()
            .collect();
        assert_eq!(got, expected);
        let mut bad = key;
        bad["extra"] = json!({"S":"unexpected"});
        expect_failure(
            "extra key",
            scan(&store, json!({"TableName":resumed,"ExclusiveStartKey":bad})).await,
            "ValidationException",
            "The provided starting key is invalid",
        );
        let mut got = strs(
            &items(
                &scan(&store, json!({"TableName":resumed,"ConsistentRead":true}))
                    .await
                    .unwrap(),
            ),
            "pk",
            "S",
        );
        got.sort();
        assert_eq!(got, seed);
    }
);

// check_scan_filter_expression_ordering_comparison_non_orderable_operand_rejected.py
store_test!(
    given_source_scan_comparisons_when_non_orderable_values_are_refused_then_both_rows_remain,
    |store| {
        let table = make_table(&store, &[("id", "S", "HASH")], &[], vec![]).await;
        let rows = [
            json!({"id":{"S":"item1"},"score":{"N":"10"}}),
            json!({"id":{"S":"item2"},"score":{"N":"20"}}),
        ];
        for row in &rows {
            put(&store, &table, row.clone()).await;
        }
        for operator in ["<=", ">="] {
            for (kind, value) in [
                ("BOOL", json!({"BOOL":true})),
                ("NULL", json!({"NULL":true})),
            ] {
                let request = json!({"TableName":table,"FilterExpression":format!("score {operator} :v"),"ExpressionAttributeValues":{":v":value},"ConsistentRead":true});
                expect_failure(
                    kind,
                    scan(&store, request).await,
                    "ValidationException",
                    &format!(
                        "Invalid FilterExpression: Incorrect operand type for operator or \
                         function; operator or function: {operator}, operand type: {kind}"
                    ),
                );
            }
        }
        let unfiltered = scan(&store, json!({"TableName":table,"ConsistentRead":true}))
            .await
            .unwrap();
        assert_eq!(unfiltered["Count"], 2);
        let mut actual = items(&unfiltered);
        actual.sort_by_key(|row| row["id"]["S"].as_str().unwrap().to_owned());
        assert_eq!(actual, rows);
        let result = scan(&store,json!({"TableName":table,"FilterExpression":"score <= :v","ExpressionAttributeValues":{":v":{"N":"10"}},"ConsistentRead":true})).await.unwrap();
        assert_eq!(strs(&items(&result), "id", "S"), ["item1"]);
    }
);

// check_partiql_partition_key_predicate_is_planned_as_a_query_not_a_scan.py
// check_partiql_select_and_query_agree_on_one_partition.py
store_test!(
    given_partiql_source_native_reads_when_partitions_are_selected_then_only_matching_rows_return,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok, call};
        let table = hash_range(&store, "N").await;
        for p in 0..10 {
            let records:Vec<_> = (0..30).map(|n|json!({"pk":{"S":format!("P#{p:02}")},"sk":{"N":n.to_string()},"tag":{"S":format!("P#{p:02}")},"payload":{"S":"y".repeat(900)}})).collect();
            for group in records.chunks(25) {
                let writes: Vec<_> = group
                    .iter()
                    .map(|row| json!({"PutRequest":{"Item":row}}))
                    .collect();
                assert_eq!(
                    assert_ok(
                        call(
                            &store,
                            "BatchWriteItem",
                            json!({"RequestItems":{&table:writes}})
                        )
                        .await
                    )["UnprocessedItems"],
                    json!({})
                );
            }
        }
        let queried = query(&store,json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"P#03"}},"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"})).await.unwrap();
        let filtered = scan(&store,json!({"TableName":table,"FilterExpression":"tag = :p","ExpressionAttributeValues":{":p":{"S":"P#03"}},"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"})).await.unwrap();
        let full = scan(
            &store,
            json!({"TableName":table,"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"}),
        )
        .await
        .unwrap();
        let ids = |response: &Value| {
            let mut ids: Vec<_> = items(response)
                .iter()
                .map(|row| {
                    (
                        row["pk"]["S"].as_str().unwrap().to_owned(),
                        row["sk"]["N"].as_str().unwrap().parse::<u32>().unwrap(),
                    )
                })
                .collect();
            ids.sort();
            ids
        };
        let expected: Vec<_> = (0..30).map(|n| ("P#03".to_owned(), n)).collect();
        for response in [&queried, &filtered, &full] {
            assert!(response.get("LastEvaluatedKey").is_none());
        }
        assert_eq!(ids(&queried), expected);
        assert_eq!(ids(&filtered), expected);
        assert_eq!(full["Count"], 300);
        let small = hash_range(&store, "N").await;
        for (partition, total) in [("TARGET", 6), ("OTHER", 4)] {
            for n in 0..total {
                put(&store,&small,json!({"pk":{"S":partition},"sk":{"N":n.to_string()},"body":{"S":format!("{}-{n}",partition.to_lowercase())}})).await;
            }
        }
        let result = query(&store,json!({"TableName":small,"KeyConditionExpression":"pk = :pk","ExpressionAttributeValues":{":pk":{"S":"TARGET"}},"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"})).await.unwrap();
        assert_eq!(items(&result).len(), 6);
        assert_eq!(strs(&items(&result), "pk", "S"), vec!["TARGET"; 6]);
    }
);

// check_ddb_sfa_partiql_is_missing_and_is_not_missing_split_the_sparse_attribute.py
store_test!(
    given_sparse_source_batch_when_attribute_exists_is_scanned_then_only_present_ids_return,
    |store| {
        use super::aws_behavioral_item_a_tests::{assert_ok, call};
        let table = make_table(
            &store,
            &[("id", "S", "HASH"), ("timestamp", "N", "RANGE")],
            &[],
            vec![],
        )
        .await;
        let seed = json!([{"id": {"S": "user-001"}, "timestamp": {"N": "1700000000"}, "status": {"S": "active"}, "category": {"S": "premium"}, "score": {"N": "95"}, "name": {"S": "John Doe"}, "email": {"S": "john@example.com"}}, {"id": {"S": "user-002"}, "timestamp": {"N": "1700000001"}, "status": {"S": "inactive"}, "category": {"S": "basic"}, "score": {"N": "67"}, "name": {"S": "Jane Smith"}, "email": {"S": "jane@example.com"}}, {"id": {"S": "user-003"}, "timestamp": {"N": "1700000002"}, "status": {"S": "active"}, "category": {"S": "premium"}, "score": {"N": "88"}, "name": {"S": "Bob Wilson"}, "email": {"S": "bob@example.com"}}, {"id": {"S": "website-001"}, "timestamp": {"N": "1700000003"}, "category": {"S": "websites"}, "score": {"N": "70"}, "name": {"S": "website1.com"}}, {"id": {"S": "website-002"}, "timestamp": {"N": "1700000004"}, "category": {"S": "websites"}, "score": {"N": "50"}, "name": {"S": "website2.com"}}, {"id": {"S": "website-003"}, "timestamp": {"N": "1700000005"}, "category": {"S": "websites"}, "score": {"N": "72"}, "name": {"S": "website3.com"}}]);
        let writes: Vec<_> = seed
            .as_array()
            .unwrap()
            .iter()
            .map(|row| json!({"PutRequest":{"Item":row}}))
            .collect();
        assert_eq!(
            assert_ok(
                call(
                    &store,
                    "BatchWriteItem",
                    json!({"RequestItems":{&table:writes}})
                )
                .await
            )["UnprocessedItems"],
            json!({})
        );
        let result = pages(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"attribute_exists(#a)","ExpressionAttributeNames":{"#a":"status"}})).await;
        let mut ids = strs(&all_items(&result), "id", "S");
        ids.sort();
        assert_eq!(ids, ["user-001", "user-002", "user-003"]);
        let mut full = all_items(
            &pages(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true}),
            )
            .await,
        );
        full.sort_by_key(|row| row["id"]["S"].as_str().unwrap().to_owned());
        assert_eq!(json!(full), seed);
    }
);

store_test!(
    given_query_start_key_outside_the_key_condition_when_queried_then_validation_error_on_table_and_index,
    |store| {
        let table = make_table(
            &store,
            &[("pk", "S", "HASH"), ("sk", "S", "RANGE")],
            &[("gpk", "S"), ("gsk", "S")],
            vec![gsi(
                "gsx",
                &[("gpk", "HASH"), ("gsk", "RANGE")],
                json!({"ProjectionType": "ALL"}),
            )],
        )
        .await;
        for (pk, sk, gpk) in [("k1", "001", "G1"), ("k1", "002", "G1"), ("k2", "001", "G2")] {
            put(
                &store,
                &table,
                json!({"pk": {"S": pk}, "sk": {"S": sk}, "gpk": {"S": gpk}, "gsk": {"S": sk}}),
            )
            .await;
        }
        let outside_partition =
            "The provided starting key is outside query boundaries based on provided conditions";
        for hash in ["k0", "k2"] {
            let request = json!({
                "TableName": table,
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "k1"}},
                "ExclusiveStartKey": {"pk": {"S": hash}, "sk": {"S": "001"}}
            });
            expect_failure(
                hash,
                query(&store, request).await,
                "ValidationException",
                outside_partition,
            );
        }
        let index_request = |gpk: &str, gsk: &str| {
            json!({
                "TableName": table,
                "IndexName": "gsx",
                "KeyConditionExpression": "gpk = :g AND gsk BETWEEN :lo AND :hi",
                "ExpressionAttributeValues": {
                    ":g": {"S": "G1"}, ":lo": {"S": "001"}, ":hi": {"S": "002"}
                },
                "ExclusiveStartKey": {
                    "pk": {"S": "k1"}, "sk": {"S": "001"},
                    "gpk": {"S": gpk}, "gsk": {"S": gsk}
                }
            })
        };
        expect_failure(
            "index partition",
            query(&store, index_request("G2", "001")).await,
            "ValidationException",
            outside_partition,
        );
        // The sort key answers first when both are outside.
        expect_failure(
            "index partition and sort key",
            query(&store, index_request("G2", "003")).await,
            "ValidationException",
            "The provided starting key does not match the range key predicate",
        );
        // The base key of an index cursor need not exist.
        let mut absent = index_request("G1", "001");
        absent["ExclusiveStartKey"]["pk"] = json!({"S": "nowhere"});
        query(&store, absent).await.expect("index key is in range");
        expect_failure(
            "index sort key",
            query(&store, index_request("G1", "003")).await,
            "ValidationException",
            "The provided starting key does not match the range key predicate",
        );
    }
);
