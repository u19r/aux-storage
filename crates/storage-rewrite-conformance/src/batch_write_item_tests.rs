//! Customer-visible BatchWriteItem rules retained from the legacy multi-table
//! batch tests.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::{Map, Value, json};
use storage_observability_test_support::observation::observe;
use storage_types::{BatchWriteItemRequest, CreateTableRequest, GetItemRequest, PutItemRequest};

use super::{
    aws_behavioral_item_a_tests::{
        assert_error, assert_ok, assert_validation, call, get, pk_table, put, scan_count,
    },
    test_support::{TestStore, unique_table_name},
};

// Business and boundary rules: one batch may mutate two tables, and each
// accepted member produces a durable change without disturbing other items.
#[tokio::test]
async fn given_two_tables_and_an_unrelated_item_when_a_mixed_batch_writes_then_items_and_cdc_match()
{
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table_a = unique_table_name();
        let table_b = unique_table_name();
        for table in [&table_a, &table_b] {
            let create = CreateTableRequest::try_from(json!({
                "TableName": table.as_ref(),
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"}
                ],
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "BillingMode": "PAY_PER_REQUEST",
                "StreamSpecification": {
                    "StreamEnabled": true,
                    "StreamViewType": "NEW_AND_OLD_IMAGES"
                }
            }))
            .expect("valid stream-enabled table");
            store
                .operations
                .create_table(create)
                .await
                .expect("create table");
        }

        let retained = json!({"pk": {"S": "keep"}, "sk": {"S": "1"}, "data": {"S": "original"}});
        let doomed = json!({"pk": {"S": "delete"}, "sk": {"S": "1"}, "data": {"S": "old"}});
        for (table, item) in [(&table_a, &retained), (&table_b, &doomed)] {
            let put = PutItemRequest::try_from(json!({
                "TableName": table.as_ref(), "Item": item
            }))
            .expect("valid seed item");
            store.operations.put_item(put).await.expect("seed item");
        }
        store.wait_until_changes_are_readable().await;
        let before = super::cdc_stream_tests::system_records(&store, 10)
            .await
            .unwrap();
        assert_eq!(before.len(), 2);

        let added = json!({"pk": {"S": "add"}, "sk": {"S": "1"}, "data": {"S": "new"}});
        let mut request_items = Map::new();
        request_items.insert(
            table_a.to_string(),
            json!([{"PutRequest": {"Item": added}}]),
        );
        request_items.insert(
            table_b.to_string(),
            json!([{
                "DeleteRequest": {"Key": {"pk": {"S": "delete"}, "sk": {"S": "1"}}}
            }]),
        );
        let request = BatchWriteItemRequest::try_from(json!({"RequestItems": request_items}))
            .expect("valid mixed batch");
        let written = observe(store.operations.batch_write_item(request)).await;
        written.assert_no_warning_or_error();
        assert_eq!(
            serde_json::to_value(written.result.expect("commit mixed batch"))
                .expect("serialize response"),
            json!({"UnprocessedItems": {}})
        );

        for (table, key, expected) in [
            (&table_a, "keep", retained),
            (&table_a, "add", added),
            (&table_b, "delete", Value::Null),
        ] {
            let get = GetItemRequest::try_from(json!({
                "TableName": table.as_ref(),
                "Key": {"pk": {"S": key}, "sk": {"S": "1"}}
            }))
            .expect("valid readback key");
            let read = store
                .operations
                .get_item(get)
                .await
                .expect("read after batch");
            assert_eq!(
                serde_json::to_value(read).expect("serialize readback")["Item"],
                expected
            );
        }

        store.wait_until_changes_are_readable().await;
        let rows = super::cdc_stream_tests::system_records_with_count(&store, 1, 4)
            .await
            .unwrap();
        assert_eq!(rows.len(), 4, "two seed and two batch changes");
        assert_eq!(
            rows.iter()
                .map(|row| &row.sequence_number)
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            4
        );
        let new_rows = rows
            .iter()
            .filter(|row| {
                !before
                    .iter()
                    .any(|previous| previous.system_position == row.system_position)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            new_rows.len(),
            2,
            "exactly the two mixed-batch changes are new"
        );
        let tables = new_rows
            .into_iter()
            .map(|row| row.source_table_name.as_ref().unwrap())
            .collect::<Vec<_>>();
        assert!(tables.contains(&&table_a));
        assert!(tables.contains(&&table_b));
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn given_batch_writes_at_or_over_twenty_five_when_requested_then_only_the_accepted_items_exist()
 {
    let store = TestStore::new().await;
    let a = pk_table(&store).await;
    let b = pk_table(&store).await;
    let writes = |prefix: &str, count: usize| {
        (0..count).map(|i|json!({"PutRequest":{"Item":{"pk":{"S":format!("{prefix}{i}")},"data":{"S":"x"}}}})).collect::<Vec<_>>()
    };
    let batch = |request| call(&store, "BatchWriteItem", json!({"RequestItems":request}));
    let read = |table, key: &str| get(&store, table, json!({"pk":{"S":key}}));
    let ctrl = pk_table(&store).await;
    let keys: Vec<_> = (0..25).map(|i| format!("CTRL#{i:04}")).collect();
    let rows: Vec<_> = keys
        .iter()
        .map(|pk| json!({"PutRequest":{"Item":{"pk":{"S":pk},"payload":{"S":"x".repeat(900)}}}}))
        .collect();
    assert_eq!(
        assert_ok(batch(json!({&ctrl:rows})).await)["UnprocessedItems"],
        json!({})
    );
    let scan = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":ctrl,"ConsistentRead":true}),
        )
        .await,
    );
    let mut observed: Vec<_> = scan["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["pk"]["S"].as_str().unwrap())
        .collect();
    observed.sort_unstable();
    assert_eq!(observed, keys);
    assert_eq!(
        assert_ok(batch(json!({&a:writes("one-",25)})).await)["UnprocessedItems"],
        json!({})
    );
    assert_eq!(scan_count(&store, &a).await, 25);
    assert_eq!(read(&a, "one-0").await.unwrap()["data"], json!({"S":"x"}));
    let refused = batch(json!({&a:writes("refused-",26)})).await;
    let message = refused.1["message"].as_str().unwrap();
    assert!(message.starts_with("1 validation error detected: Value '"));
    assert!(message.contains("s=refused-25, n=null"));
    assert!(message.ends_with("Member must have length greater than or equal to 1]"));
    assert_eq!(read(&a, "refused-0").await, None);
    assert_eq!(
        assert_ok(batch(json!({&a:writes("ok-a-",12),&b:writes("ok-b-",13)})).await)
            ["UnprocessedItems"],
        json!({})
    );
    for (table, key) in [(&a, "ok-a-0"), (&b, "ok-b-0")] {
        assert_eq!(
            read(table, key).await,
            Some(json!({"pk":{"S":key},"data":{"S":"x"}}))
        );
    }
    assert_validation(
        &batch(json!({&a:writes("over-a-",13),&b:writes("over-b-",13)})).await,
        "Too many items requested for the BatchWriteItem call",
    );
    assert_eq!(read(&a, "over-a-0").await, None);
    assert_eq!(read(&b, "over-b-0").await, None);
    store.finish().await;
}

#[tokio::test]
async fn given_name_and_arn_groups_when_twenty_five_writes_succeed_then_every_item_is_preserved() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let description = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    let arn = description["Table"]["TableArn"].as_str().unwrap();
    let writes = |start: usize, end: usize| {
        (start..end).map(|i| json!({"PutRequest":{"Item":{"pk":{"S":format!("alias-{i}")},"payload":{"N":i.to_string()}}}})).collect::<Vec<_>>()
    };
    let response = assert_ok(
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{&table:writes(0,12),arn:writes(12,25)}}),
        )
        .await,
    );
    assert_eq!(response["UnprocessedItems"], json!({}));
    assert_eq!(scan_count(&store, &table).await, 25);
    for i in 0..25 {
        let key = format!("alias-{i}");
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":key}})).await,
            Some(json!({"pk":{"S":key},"payload":{"N":i.to_string()}}))
        );
    }
    store.finish().await;
}

#[tokio::test]
async fn given_duplicate_or_missing_batch_targets_when_submitted_then_every_refused_member_leaves_the_original_items_intact()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let other = pk_table(&store).await;
    let key = |s: &str| json!({"pk":{"S":s}});
    let put_row = |item: &Value| json!({"PutRequest":{"Item":item}});
    let delete = |s: &str| json!({"DeleteRequest":{"Key":key(s)}});
    let batch = |maps| call(&store, "BatchWriteItem", json!({"RequestItems":maps}));
    let control = json!({"pk":{"S":"control"},"v":{"N":"0"}});
    let shared = json!({"pk":{"S":"shared"},"v":{"N":"1"}});
    assert_eq!(
        assert_ok(batch(json!({&table:[put_row(&control),put_row(&shared)]})).await)
            ["UnprocessedItems"],
        json!({})
    );
    assert_eq!(
        get(&store, &table, key("control")).await,
        Some(control.clone())
    );
    for (same, first, second) in [
        ("dup", put_row(&key("dup")), put_row(&key("dup"))),
        ("shared", put_row(&key("shared")), delete("shared")),
    ] {
        assert_validation(
            &batch(json!({&table:[first,second,put_row(&key("unrelated"))]})).await,
            "Provided list of item keys contains duplicates",
        );
        assert_eq!(
            get(&store, &table, key(same)).await,
            if same == "shared" {
                Some(shared.clone())
            } else {
                None
            }
        );
        assert_eq!(get(&store, &table, key("unrelated")).await, None);
    }
    assert_error(
        &batch(
            json!({&table:[put_row(&key("refused"))],"GhostBatchTable":[put_row(&key("absent"))]}),
        )
        .await,
        "ResourceNotFoundException",
        "Requested resource not found",
    );
    assert_eq!(get(&store, &table, key("refused")).await, None);
    assert_eq!(get(&store, &table, key("control")).await, Some(control));
    let new = json!({"pk":{"S":"new"},"from":{"S":"a"}});
    assert_ok(put(&store, &other, key("drop")).await);
    assert_ok(put(&store, &other, key("keep")).await);
    assert_eq!(
        assert_ok(batch(json!({&table:[put_row(&new)],&other:[delete("drop")]})).await)
            ["UnprocessedItems"],
        json!({})
    );
    assert_eq!(get(&store, &table, key("new")).await, Some(new));
    assert_eq!(get(&store, &other, key("drop")).await, None);
    assert_eq!(get(&store, &other, key("keep")).await, Some(key("keep")));
    let keep = json!({"pk":{"S":"keep"},"v":{"S":"new"}});
    assert_ok(put(&store, &other, key("drop")).await);
    assert_eq!(
        assert_ok(batch(json!({&other:[put_row(&keep),delete("drop")]})).await)["UnprocessedItems"],
        json!({})
    );
    assert_eq!(get(&store, &other, key("keep")).await, Some(keep));
    assert_eq!(get(&store, &other, key("drop")).await, None);
    store.finish().await;
}

#[tokio::test]
async fn given_invalid_batch_return_options_when_submitted_then_no_target_is_written() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let control = json!({"pk":{"S":"control"}});
    assert_ok(
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{&table:[{"PutRequest":{"Item":control}}]}}),
        )
        .await,
    );
    let read = assert_ok(
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":[control],"ConsistentRead":true}}}),
        )
        .await,
    );
    assert_eq!(read["Responses"][&table], json!([control]));
    for (op, field, value, pk, message) in [
        (
            "BatchGetItem",
            "ReturnConsumedCapacity",
            "BOGUS",
            "rcc-get",
            "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to \
             satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        ),
        (
            "BatchWriteItem",
            "ReturnConsumedCapacity",
            "BOGUS",
            "rcc-write",
            "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity' failed to \
             satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        ),
        (
            "BatchWriteItem",
            "ReturnItemCollectionMetrics",
            "BOGUS",
            "metrics",
            "1 validation error detected: Value 'BOGUS' at 'returnItemCollectionMetrics' failed \
             to satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]",
        ),
    ] {
        let item = json!({"pk":{"S":pk}});
        let request = if op == "BatchGetItem" {
            json!({"Keys":[item]})
        } else {
            json!([{"PutRequest":{"Item":item}}])
        };
        assert_validation(
            &call(
                &store,
                op,
                json!({"RequestItems":{&table:request},field:value}),
            )
            .await,
            message,
        );
        assert_eq!(get(&store, &table, item).await, None);
    }
    store.finish().await;
}

#[tokio::test]
async fn given_batch_read_or_delete_with_a_malformed_composite_key_when_refused_then_the_seed_is_unchanged()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}]})).await);
    let key = json!({"pk":{"S":"seed"},"sk":{"N":"1"}});
    let seed = json!({"pk":{"S":"seed"},"sk":{"N":"1"},"v":{"S":"kept"}});
    let other = json!({"pk":{"S":"other"},"sk":{"N":"2"}});
    assert_ok(put(&store, &table, seed.clone()).await);
    let batch_get = |request| call(&store, "BatchGetItem", json!({"RequestItems":request}));
    assert_validation(
        &batch_get(json!({})).await,
        "The requestItems parameter is required for BatchGetItem",
    );
    assert_validation(
        &call(&store, "BatchWriteItem", json!({"RequestItems":{}})).await,
        "The requestItems parameter is required for BatchWriteItem",
    );
    for bad in [
        json!({"pk":{"N":"1"},"sk":{"N":"1"}}),
        json!({"pk":{"S":"seed"}}),
        seed.clone(),
    ] {
        assert_validation(
            &batch_get(json!({&table:{"Keys":[key,bad]}})).await,
            "The provided key element does not match the schema",
        );
    }
    assert_validation(&call(&store,"BatchWriteItem",json!({"RequestItems":{&table:[{"DeleteRequest":{"Key":other}},{"DeleteRequest":{"Key":seed}}]}})).await,
        "The provided key element does not match the schema");
    assert_eq!(get(&store, &table, key.clone()).await, Some(seed.clone()));
    assert_eq!(
        assert_ok(batch_get(json!({&table:{"Keys":[key,other]}})).await)["Responses"],
        json!({&table:[seed]})
    );
    assert_eq!(get(&store, &table, other).await, None);
    store.finish().await;
}

#[tokio::test]
async fn given_duplicate_batch_get_keys_when_rejected_then_a_single_key_returns_the_stored_item() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"dup-1"}});
    let item = json!({"pk":{"S":"dup-1"},"val":{"S":"v1"}});
    assert_ok(put(&store, &table, item.clone()).await);
    let batch = |keys: Vec<Value>| {
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":keys}}}),
        )
    };
    assert_validation(
        &batch(vec![key.clone(), key.clone()]).await,
        "Provided list of item keys contains duplicates",
    );
    assert_eq!(
        assert_ok(batch(vec![key]).await)["Responses"][&table],
        json!([item])
    );
    store.finish().await;
}

#[tokio::test]
async fn given_declared_local_index_when_batch_write_validates_collection_metrics_then_only_uppercase_size_writes_the_rows()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"account","KeyType":"HASH"},{"AttributeName":"txn","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"account","AttributeType":"S"},{"AttributeName":"txn","AttributeType":"S"},{"AttributeName":"amount","AttributeType":"N"}],
        "LocalSecondaryIndexes":[{"IndexName":"account-by-amount","KeySchema":[{"AttributeName":"account","KeyType":"HASH"},{"AttributeName":"amount","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}]})).await);
    let write = |account: &str, metrics: &str| {
        let entries:Vec<_>=[("t-1","5"),("t-2","9")].iter().map(|(t,n)|json!({"PutRequest":{"Item":{"account":{"S":account},"txn":{"S":t},"amount":{"N":n}}}})).collect();
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{&table:entries},"ReturnItemCollectionMetrics":metrics}),
        )
    };
    let query = |account: &str| {
        call(
            &store,
            "Query",
            json!({"TableName":table,"ConsistentRead":true,"KeyConditionExpression":"account = :a","ExpressionAttributeValues":{":a":{"S":account}}}),
        )
    };
    assert_validation(
        &write("acct-refused", "size").await,
        "1 validation error detected: Value 'size' at 'returnItemCollectionMetrics' failed to \
         satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]",
    );
    assert_eq!(assert_ok(query("acct-refused").await)["Items"], json!([]));
    assert_eq!(
        assert_ok(write("acct-kept", "SIZE").await)["UnprocessedItems"],
        json!({})
    );
    let rows = assert_ok(query("acct-kept").await);
    let txns: Vec<_> = rows["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["txn"]["S"].as_str().unwrap())
        .collect();
    assert_eq!(txns, ["t-1", "t-2"]);
    store.finish().await;
}

// check_batch_request_items_key_not_a_table_name_rejected.py: all assertions,
// including exact diagnostics.
#[tokio::test]
async fn given_invalid_table_map_key_when_batch_reads_or_writes_then_name_validation_precedes_row_validation_and_lookup()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let item = json!({"pk":{"S":"control"}});
    let read = |name: &str| {
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{name:{"Keys":[{"pk":{"S":"a"}}]}}}),
        )
    };
    assert_ok(
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{&table:[{"PutRequest":{"Item":item}}]}}),
        )
        .await,
    );
    let scan = || {
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
    };
    assert_eq!(assert_ok(scan().await)["Items"], json!([item]));
    for name in ["ab", "bad!"] {
        let write = call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{name:[{"PutRequest":{"Item":{}}}]}}),
        )
        .await;
        let get_value = serde_json::to_string(&json!({name:{"Keys":[{"pk":{"S":"a"}}]}})).unwrap();
        let write_value = format!(
            "{{{name}=[WriteRequest(putRequest=PutRequest(item={{}}, workloadProfileName=null), \
             deleteRequest=null)]}}"
        );
        for (error, value) in [(read(name).await, get_value), (write, write_value)] {
            assert_validation(
                &error,
                &format!(
                    "1 validation error detected: Value '{value}' at 'requestItems' failed to \
                     satisfy constraint: Map keys must satisfy constraint: [Member must have \
                     length less than or equal to 255, Member must have length greater than or \
                     equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
                ),
            );
        }
    }
    let multiple = call(
        &store,
        "BatchWriteItem",
        json!({"RequestItems": {
            "xy": [{"DeleteRequest": {"Key": {}}}, {"PutRequest": {"Item": {}}}],
            "zz": [{"PutRequest": {"Item": {}}}]
        }}),
    )
    .await;
    assert_validation(
        &multiple,
        "1 validation error detected: Value '{xy=[WriteRequest(putRequest=null, \
         deleteRequest=DeleteRequest(key={})), WriteRequest(putRequest=PutRequest(item={}, \
         workloadProfileName=null), deleteRequest=null)], \
         zz=[WriteRequest(putRequest=PutRequest(item={}, workloadProfileName=null), \
         deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must \
         satisfy constraint: [Member must have length less than or equal to 255, Member must have \
         length greater than or equal to 3, Member must satisfy regular expression pattern: \
         [a-zA-Z0-9_.-]+]",
    );
    assert_eq!(assert_ok(scan().await)["Items"], json!([item]));
    store.finish().await;
}
