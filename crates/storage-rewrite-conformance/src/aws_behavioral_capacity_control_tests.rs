//! Data returned or preserved by requests that also ask for capacity metadata.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::json;

use super::{
    aws_behavioral_item_a_tests::{
        assert_condition_failed, assert_ok, assert_validation, call, get, pk_sk_table, pk_table,
        put, scan_count,
    },
    test_support::{TestStore, unique_table_name},
};

async fn indexed_table(store: &TestStore, keys: &[&str]) -> String {
    let name = unique_table_name().as_ref().to_owned();
    let definitions: Vec<_> = std::iter::once(&"pk")
        .chain(keys)
        .map(|key| json!({"AttributeName":key,"AttributeType":"S"}))
        .collect();
    let indexes: Vec<_> = keys.iter().map(|key| json!({
        "IndexName":format!("by_{key}"), "KeySchema":[{"AttributeName":key,"KeyType":"HASH"}],
        "Projection":{"ProjectionType":"ALL"}
    })).collect();
    assert_ok(call(store,"CreateTable",json!({
        "TableName":name,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":definitions,
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"GlobalSecondaryIndexes":indexes
    })).await);
    name
}

#[tokio::test]
async fn given_batch_reads_and_writes_with_capacity_when_items_are_present_or_missing_then_table_results_are_independent()
 {
    let store = TestStore::new().await;
    let indexed = indexed_table(&store, &["g"]).await;
    let plain = pk_table(&store).await;
    for table in [&indexed, &plain] {
        assert_ok(
            put(
                &store,
                table,
                json!({"pk":{"S":"remove"},"g":{"S":"group"}}),
            )
            .await,
        );
    }
    let small = json!({"pk":{"S":"small"},"g":{"S":"group"},"f":{"S":"a".repeat(995)}});
    let large = json!({"pk":{"S":"large"},"f":{"S":"b".repeat(4080)}});
    let sparse = json!({"pk":{"S":"sparse"},"f":{"S":"value"}});
    let mut requests = json!({});
    for (table, item) in [(&indexed, &small), (&plain, &large)] {
        requests[table] = json!([
            {"PutRequest":{"Item":item}},{"PutRequest":{"Item":sparse}},
            {"DeleteRequest":{"Key":{"pk":{"S":"remove"}}}},{"DeleteRequest":{"Key":{"pk":{"S":"absent"}}}}
        ]);
    }
    let write = assert_ok(
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":requests,"ReturnConsumedCapacity":"INDEXES"}),
        )
        .await,
    );
    assert!(
        write["UnprocessedItems"]
            .as_object()
            .is_none_or(serde_json::Map::is_empty)
    );
    let write_entries = write["ConsumedCapacity"].as_array().unwrap();
    assert_eq!(write_entries.len(), 2);
    for (table, item) in [(&indexed, &small), (&plain, &large)] {
        let entry = write_entries
            .iter()
            .find(|e| e["TableName"] == table.as_str())
            .unwrap();
        assert!(entry.get("LocalSecondaryIndexes").is_none());
        if table == &plain {
            assert!(entry.get("GlobalSecondaryIndexes").is_none());
        }
        assert_eq!(get(&store, table, json!({"pk":{"S":"remove"}})).await, None);
        assert_eq!(
            get(&store, table, json!({"pk":item["pk"]})).await.as_ref(),
            Some(item)
        );
        let unchanged = assert_ok(
            call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":sparse,"ReturnConsumedCapacity":"INDEXES"}),
            )
            .await,
        );
        assert!(
            unchanged["ConsumedCapacity"]
                .get("GlobalSecondaryIndexes")
                .is_none()
        );
        assert!(
            unchanged["ConsumedCapacity"]
                .get("LocalSecondaryIndexes")
                .is_none()
        );
        assert_eq!(
            get(&store, table, json!({"pk":{"S":"sparse"}})).await,
            Some(sparse.clone())
        );
    }
    for consistent in [false, true] {
        let mut keys = json!({});
        for (table, item) in [(&indexed, &small), (&plain, &large)] {
            keys[table] = json!({"Keys":[{"pk":item["pk"]},{"pk":{"S":"absent"}}],"ConsistentRead":consistent});
        }
        let batch = assert_ok(
            call(
                &store,
                "BatchGetItem",
                json!({"RequestItems":keys,"ReturnConsumedCapacity":"INDEXES"}),
            )
            .await,
        );
        assert!(
            batch["UnprocessedKeys"]
                .as_object()
                .is_none_or(serde_json::Map::is_empty)
        );
        assert_eq!(batch["Responses"][&indexed], json!([small]));
        assert_eq!(batch["Responses"][&plain], json!([large]));
        let mut names: Vec<_> = batch["ConsumedCapacity"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["TableName"].as_str().unwrap())
            .collect();
        for entry in batch["ConsumedCapacity"].as_array().unwrap() {
            assert_eq!(entry["Table"]["CapacityUnits"], entry["CapacityUnits"]);
        }
        names.sort_unstable();
        let mut expected = [indexed.as_str(), plain.as_str()];
        expected.sort_unstable();
        assert_eq!(names, expected);
    }
    let response=assert_ok(call(&store,"BatchWriteItem",json!({"RequestItems":{(&plain):[
        {"DeleteRequest":{"Key":{"pk":{"S":"absent"}}}},{"PutRequest":{"Item":small}},{"PutRequest":{"Item":large}}
    ]},"ReturnConsumedCapacity":"INDEXES"})).await);
    let entries = response["ConsumedCapacity"].as_array().unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["TableName"], plain);
    assert!(
        response["UnprocessedItems"]
            .as_object()
            .is_none_or(serde_json::Map::is_empty)
    );
    for item in [&small, &large] {
        assert_eq!(
            get(&store, &plain, json!({"pk":item["pk"]})).await.as_ref(),
            Some(item)
        );
    }
    for (key, bytes) in [("small", 1024), ("large", 5120)] {
        assert_ok(
            put(
                &store,
                &plain,
                json!({"pk":{"S":key},"pad":{"S":"x".repeat(bytes-5-key.len())}}),
            )
            .await,
        );
    }
    for mode in ["TOTAL", "INDEXES"] {
        for strong in [false, true] {
            let batch=assert_ok(call(&store,"BatchGetItem",json!({"RequestItems":{(&plain):{"Keys":[{"pk":{"S":"small"}},{"pk":{"S":"large"}}],"ConsistentRead":strong}},"ReturnConsumedCapacity":mode})).await);
            assert!(
                batch["UnprocessedKeys"]
                    .as_object()
                    .is_none_or(serde_json::Map::is_empty)
            );
            let mut returned: Vec<_> = batch["Responses"][&plain]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item["pk"]["S"].as_str().unwrap())
                .collect();
            if mode == "INDEXES" {
                let entry = &batch["ConsumedCapacity"][0];
                assert_eq!(entry["Table"]["CapacityUnits"], entry["CapacityUnits"]);
            }
            returned.sort_unstable();
            assert_eq!(returned, ["large", "small"]);
        }
    }
    assert_eq!(
        get(&store, &plain, json!({"pk":{"S":"absent"}})).await,
        None
    );
    store.finish().await;
}

#[tokio::test]
async fn given_different_item_sizes_when_replaced_read_and_deleted_then_exact_documents_are_preserved()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"k01"}});
    for fill in [
        ("x", 1020),
        ("y", 1021),
        ("x", 1020),
        ("x", 5600),
        ("y", 900),
        ("z", 900),
    ] {
        let exact = json!({"pk":{"S":"k"},"v":{"S":fill.0.repeat(fill.1)}});
        assert_ok(put(&store, &table, exact.clone()).await);
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":"k"}})).await,
            Some(exact)
        );
    }
    assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":{"pk":{"S":"k"}}}),
        )
        .await,
    );
    let mut item = json!({"pk":key["pk"],"n":{"N":"42"},"b":{"B":"AQIDBA=="},"bo":{"BOOL":true},
            "nu":{"NULL":true},"l":{"L":[{"S":"ab"},{"B":"BQY="},{"BOOL":false}]},
            "m":{"M":{"x":{"S":"y"},"z":{"NULL":true}}},"f":{"S":""}});
    assert_ok(put(&store, &table, item.clone()).await);
    item["f"] = json!({"S":"x".repeat(409_600)});
    assert_validation(
        &put(&store, &table, item.clone()).await,
        "Item size has exceeded the maximum allowed size",
    );
    // pk=5, n=3, b=5, bo=3, nu=3, l=12, m=10 and f=1.
    for size in [409_600, 1024, 3072, 4096, 4097, 5120] {
        item["f"] = json!({"S":"x".repeat(size-42)});
        let response = assert_ok(
            call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":item,"ReturnConsumedCapacity":"INDEXES"}),
            )
            .await,
        );
        assert!(
            response["ConsumedCapacity"]
                .get("GlobalSecondaryIndexes")
                .is_none()
        );
        assert!(
            response["ConsumedCapacity"]
                .get("LocalSecondaryIndexes")
                .is_none()
        );
        for strong in [false, true] {
            let read=assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":strong,"ReturnConsumedCapacity":"TOTAL"})).await);
            assert_eq!(read["Item"], item);
        }
    }
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    for item in [
        json!({"pk":key["pk"],"l":{"L":vec![json!({"S":"a"});1500]}}),
        json!({"pk":key["pk"],"m":{"M":(0..800).map(|i|(format!("a{i}"),json!({"N":"1"}))).collect::<serde_json::Map<_,_>>()}}),
        json!({"pk":key["pk"],"n":{"N":"1234567890123456789012345678901234567"},"b":{"B":STANDARD.encode(vec![b'x';994])},"bs":{"BS":["eQ=="]}}),
        json!({"pk":key["pk"],"n":{"N":"1234567890123456789012345678901234567"},"b":{"B":STANDARD.encode(vec![b'x';995])},"bs":{"BS":["eQ=="]}}),
        json!({"pk":key["pk"],"attr1":{"S":"one"},"f":{"S":"x".repeat(380_000)}}),
    ] {
        if let Some(list) = item.get("l") {
            assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET l = :l","ExpressionAttributeValues":{":l":list},"ReturnConsumedCapacity":"TOTAL"})).await);
        } else {
            assert_ok(put(&store, &table, item.clone()).await);
        }
        let read = get(&store, &table, key.clone()).await.unwrap();
        assert_eq!(read, item);
        assert_ok(
            call(
                &store,
                "DeleteItem",
                json!({"TableName":table,"Key":key,"ReturnConsumedCapacity":"TOTAL"}),
            )
            .await,
        );
        assert_eq!(get(&store, &table, key.clone()).await, None);
    }
    assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ReturnConsumedCapacity":"TOTAL"}),
        )
        .await,
    );
    assert_eq!(scan_count(&store, &table).await, 0);
    store.finish().await;
}

#[tokio::test]
async fn given_write_capacity_options_when_refused_then_only_successful_writes_change_the_item() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"a"}});
    let one = json!({"pk":key["pk"],"v":{"S":"1"}});
    let two = json!({"pk":key["pk"],"v":{"S":"2"}});
    let bare = "Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy constraint: Member \
                must satisfy enum value set: [INDEXES, TOTAL, NONE]";
    for (op, request, before, after) in [
        (
            "PutItem",
            json!({"TableName":table,"Item":one}),
            None,
            Some(&one),
        ),
        (
            "UpdateItem",
            json!({"TableName":table,"Key":key,"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"S":"2"}}}),
            Some(&one),
            Some(&two),
        ),
        (
            "DeleteItem",
            json!({"TableName":table,"Key":key}),
            Some(&two),
            None,
        ),
    ] {
        let mut invalid = request.clone();
        invalid["ReturnConsumedCapacity"] = json!("BOGUS");
        let rejected = call(&store, op, invalid).await;
        let prefixed = format!("1 validation error detected: {bare}");
        assert_validation(&rejected, if op == "UpdateItem" { bare } else { &prefixed });
        assert_eq!(get(&store, &table, key.clone()).await.as_ref(), before);
        assert_ok(call(&store, op, request).await);
        assert_eq!(get(&store, &table, key.clone()).await.as_ref(), after);
    }
    assert_ok(put(&store, &table, one.clone()).await);
    let conditional=call(&store,"DeleteItem",json!({"TableName":table,"Key":key,"ConditionExpression":"attribute_not_exists(pk)","ReturnConsumedCapacity":"INDEXES"})).await;
    assert_condition_failed(&conditional);
    assert!(conditional.1.get("ConsumedCapacity").is_none());
    assert_eq!(get(&store, &table, key.clone()).await, Some(one.clone()));
    let mut transaction = json!({"TransactItems":[{"Put":{"TableName":table,"Item":two,"ConditionExpression":"attribute_not_exists(pk)"}}],"ReturnConsumedCapacity":"TOTAL"});
    let canceled = call(&store, "TransactWriteItems", transaction.clone()).await;
    assert_eq!(canceled.0, 400);
    assert!(
        canceled.1["__type"]
            .as_str()
            .unwrap()
            .ends_with("#TransactionCanceledException")
    );
    assert_eq!(
        canceled
            .1
            .get("Message")
            .or_else(|| canceled.1.get("message"))
            .unwrap(),
        "Transaction cancelled, please refer cancellation reasons for specific reasons \
         [ConditionalCheckFailed]"
    );
    assert!(canceled.1.get("ConsumedCapacity").is_none());
    assert_eq!(get(&store, &table, key).await, Some(one));
    transaction["TransactItems"][0]["Put"]["Item"]["pk"] = json!({"S":"free"});
    transaction["ClientRequestToken"] = json!("replay-sized");
    transaction["TransactItems"][0]["Put"]["Item"]["pad"] = json!({"S":"x".repeat(1900)});
    for key in ["free", "free", "fresh"] {
        if key == "fresh" {
            transaction["ClientRequestToken"] = json!("fresh-sized");
            transaction["TransactItems"][0]["Put"]["Item"]["pk"] = json!({"S":key});
        }
        assert_ok(call(&store, "TransactWriteItems", transaction.clone()).await);
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":key}})).await.as_ref(),
            Some(&transaction["TransactItems"][0]["Put"]["Item"])
        );
    }
    store.finish().await;
}

#[tokio::test]
async fn given_a_mixed_size_partition_when_counting_across_one_mib_pages_then_every_resume_key_matches_a_full_read()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let sizes = [
        100_000, 200_000, 300_000, 390_000, 390_000, 390_000, 390_000, 390_000, 0,
    ];
    for (index, size) in sizes.into_iter().enumerate() {
        assert_ok(put(&store,&table,json!({"pk":{"S":"big"},"sk":{"S":format!("{index:03}")},"v":{"S":"x".repeat(size)}})).await);
    }
    let mut query = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"big"}},"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"});
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages <= sizes.len());
        let full = assert_ok(call(&store, "Query", query.clone()).await);
        let mut count_query = query.clone();
        count_query["Select"] = json!("COUNT");
        let count = assert_ok(call(&store, "Query", count_query).await);
        assert!(
            count
                .get("Items")
                .is_none_or(|items| items.as_array().unwrap().is_empty())
        );
        for field in [
            "Count",
            "ScannedCount",
            "LastEvaluatedKey",
            "ConsumedCapacity",
        ] {
            assert_eq!(count.get(field), full.get(field), "page {pages} {field}");
        }
        let items = full["Items"].as_array().unwrap();
        assert_eq!(full["Count"], items.len());
        assert_eq!(full["ScannedCount"], items.len());
        seen.extend(
            items
                .iter()
                .map(|item| item["sk"]["S"].as_str().unwrap().to_owned()),
        );
        let Some(key) = full.get("LastEvaluatedKey") else {
            break;
        };
        query["ExclusiveStartKey"] = key.clone();
    }
    assert!(sizes.iter().sum::<usize>() > 2 * 1024 * 1024);
    assert!(pages >= 3);
    assert_eq!(
        seen,
        (0..sizes.len())
            .map(|i| format!("{i:03}"))
            .collect::<Vec<_>>()
    );
    store.finish().await;
}

#[tokio::test]
async fn given_indexed_documents_when_selecting_count_filtering_or_projecting_then_only_requested_data_is_returned()
 {
    let store = TestStore::new().await;
    let table = indexed_table(&store, &["g"]).await;
    for i in 0..4 {
        assert_ok(put(&store,&table,json!({"pk":{"S":format!("key{i}")},"g":{"S":"group"},"tag":{"S":if i%2==0 {"keep"} else {"skip"}},"blob":{"S":"x".repeat(100_000)}})).await);
    }
    let query = json!({"TableName":table,"IndexName":"by_g","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"S":"group"}},"ReturnConsumedCapacity":"INDEXES"});
    for count in [false, true] {
        let mut request = query.clone();
        if count {
            request["Select"] = json!("COUNT");
        }
        let result = assert_ok(call(&store, "Query", request).await);
        assert_eq!(result["Count"], 4);
        assert_eq!(result["ScannedCount"], 4);
        assert!(result.get("LastEvaluatedKey").is_none());
        if count {
            assert!(
                result
                    .get("Items")
                    .is_none_or(|items| items.as_array().unwrap().is_empty())
            );
        } else {
            assert_eq!(result["Items"].as_array().unwrap().len(), 4);
        }
        assert_eq!(
            result["ConsumedCapacity"]["GlobalSecondaryIndexes"]["by_g"]["CapacityUnits"],
            0.0
        );
        assert_eq!(result["ConsumedCapacity"]["Table"]["CapacityUnits"], 0.0);
    }
    let mut strong = query;
    strong["ConsistentRead"] = json!(true);
    assert_validation(
        &call(&store, "Query", strong).await,
        "Consistent reads are not supported on global secondary indexes",
    );
    let mut query = json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"key0"}},"ReturnConsumedCapacity":"TOTAL","ConsistentRead":true});
    let key = json!({"TableName":table,"Key":{"pk":{"S":"key0"}},"ReturnConsumedCapacity":"TOTAL","ConsistentRead":true});
    let whole = get(&store, &table, key["Key"].clone()).await.unwrap();
    assert_eq!(whole["g"], json!({"S":"group"}));
    for (op, mut req) in [("GetItem", key), ("Query", query.clone())] {
        let full = assert_ok(call(&store, op, req.clone()).await);
        if op == "Query" {
            assert_eq!(full["Count"], 1);
            assert!(full.get("LastEvaluatedKey").is_none());
            assert!(
                full["ConsumedCapacity"]
                    .get("GlobalSecondaryIndexes")
                    .is_none()
            );
            assert!(
                full["ConsumedCapacity"]
                    .get("LocalSecondaryIndexes")
                    .is_none()
            );
        }
        let field = if op == "GetItem" {
            &full["Item"]
        } else {
            &full["Items"][0]
        };
        assert_eq!(field, &whole);
        req["ProjectionExpression"] = json!("tag");
        let projected = assert_ok(call(&store, op, req).await);
        let field = if op == "GetItem" {
            &projected["Item"]
        } else {
            &projected["Items"][0]
        };
        assert_eq!(field, &json!({"tag":{"S":"keep"}}));
    }
    query["ExpressionAttributeValues"][":p"] = json!({"S":"absent"});
    assert_eq!(assert_ok(call(&store, "Query", query).await)["Count"], 0);
    let unfiltered = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"}),
        )
        .await,
    );
    assert_eq!(unfiltered["ScannedCount"], 4);
    assert_eq!(unfiltered["Count"], 4);
    let filtered=assert_ok(call(&store,"Scan",json!({"TableName":table,"FilterExpression":"tag = :v","ExpressionAttributeValues":{":v":{"S":"keep"}},"ProjectionExpression":"pk","ConsistentRead":true,"ReturnConsumedCapacity":"TOTAL"})).await);
    assert_eq!(filtered["ConsumedCapacity"], unfiltered["ConsumedCapacity"]);
    assert_eq!(filtered["ScannedCount"], 4);
    assert_eq!(filtered["Count"], 2);
    let mut keys: Vec<_> = filtered["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            assert_eq!(item.as_object().unwrap().len(), 1);
            item["pk"]["S"].as_str().unwrap()
        })
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["key0", "key2"]);
    store.finish().await;
}

#[tokio::test]
async fn given_two_sparse_indexes_when_key_attributes_are_added_replaced_or_removed_then_scan_membership_follows_the_base_item()
 {
    let store = TestStore::new().await;
    let table = indexed_table(&store, &["g1", "g2"]).await;
    for key in ["c", "ow", "rm"] {
        assert_ok(
            put(
                &store,
                &table,
                json!({"pk":{"S":key},"g1":{"S":"x"},"g2":{"S":"y"}}),
            )
            .await,
        );
    }
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":{"pk":{"S":"e"}},"UpdateExpression":"SET g1 = :x, g2 = :y","ExpressionAttributeValues":{":x":{"S":"x"},":y":{"S":"y"}},"ReturnConsumedCapacity":"INDEXES"})).await);
    assert_ok(put(&store, &table, json!({"pk":{"S":"ow"},"g1":{"S":"x"}})).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":{"pk":{"S":"rm"}},"UpdateExpression":"REMOVE g2","ReturnConsumedCapacity":"INDEXES"})).await);
    let result = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":"by_g2"}),
        )
        .await,
    );
    let mut keys: Vec<_> = result["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["pk"]["S"].as_str().unwrap())
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["c", "e"]);
    store.finish().await;
}

/// The positive controls in the AWS provisioned-throughput rejection cases.
#[tokio::test]
async fn given_an_on_demand_table_when_large_batches_and_a_transaction_commit_then_every_requested_item_is_readable()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    for names in [&["tiny"][..], &["alpha", "bravo", "charlie"][..]] {
        let size = if names.len() == 1 { 1 } else { 350_000 };
        let mut items = Vec::new();
        let mut keys = Vec::new();
        for name in names {
            let key = json!({"pk":{"S":name}});
            items.push(
                json!({"PutRequest":{"Item":{"pk":key["pk"],"body":{"S":"x".repeat(size)}}}}),
            );
            keys.push(key);
        }
        let write = assert_ok(
            call(
                &store,
                "BatchWriteItem",
                json!({"RequestItems":{(&table):items}}),
            )
            .await,
        );
        assert_eq!(write["UnprocessedItems"], json!({}));
        let body = assert_ok(
            call(
                &store,
                "BatchGetItem",
                json!({"RequestItems":{(&table):{"Keys":keys,"ConsistentRead":true}}}),
            )
            .await,
        );
        assert!(
            body["UnprocessedKeys"]
                .as_object()
                .is_none_or(serde_json::Map::is_empty)
        );
        let mut present: Vec<_> = body["Responses"][&table]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["pk"]["S"].as_str().unwrap())
            .collect();
        present.sort_unstable();
        assert_eq!(present, names);
    }
    let big = json!({"pk":{"S":"large"},"body":{"S":"r".repeat(380*1024)}});
    assert_ok(put(&store, &table, big.clone()).await);
    for _ in 0..2 {
        assert_eq!(
            get(&store, &table, json!({"pk":big["pk"]})).await.as_ref(),
            Some(&big)
        );
    }
    let small = json!({"pk":{"S":"control"},"n":{"N":"1"}});
    assert_ok(put(&store, &table, small.clone()).await);
    let key = json!({"pk":small["pk"]});
    let delete = assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ReturnValues":"ALL_OLD"}),
        )
        .await,
    );
    assert_eq!(delete["Attributes"], small);
    assert_eq!(get(&store, &table, key).await, None);
    let order = json!({"pk":{"S":"order#early"},"kind":{"S":"order"}});
    let line = json!({"pk":{"S":"line#early"},"qty":{"N":"3"}});
    assert_ok(call(&store,"TransactWriteItems",json!({"TransactItems":[{"Put":{"TableName":table,"Item":order}},{"Put":{"TableName":table,"Item":line}}]})).await);
    for item in [&order, &line] {
        assert_eq!(
            get(&store, &table, json!({"pk":item["pk"]})).await.as_ref(),
            Some(item)
        );
    }
    store.finish().await;
}

/// check_consumed_capacity_halves_for_eventually_consistent_read.py
/// check_consumed_capacity_indexes_breakdown_sums_base_plus_lsi_writes.py
/// check_provisioned_throughput_exceeded_enforced_across_reads.py
/// check_item_collection_metrics_reported_only_for_lsi_tables.py
/// Capacity billing, AWS throughput enforcement and actual LSIs are excluded;
/// returned documents, table identity and omitted optional metadata remain
/// supported.
#[tokio::test]
async fn given_small_document_when_consistency_and_capacity_options_change_then_data_and_optional_metadata_follow_request()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let item = json!({"pk":{"S":"k"},"a":{"S":"small"}});
    let key = json!({"pk":{"S":"k"}});
    let written=assert_ok(call(&store,"PutItem",json!({"TableName":table,"Item":item,"ReturnConsumedCapacity":"INDEXES","ReturnItemCollectionMetrics":"SIZE"})).await);
    assert_eq!(written["ConsumedCapacity"]["TableName"], table);
    assert!(
        written["ConsumedCapacity"]
            .get("LocalSecondaryIndexes")
            .is_none_or(|value| value.as_object().unwrap().is_empty())
    );
    assert!(written.get("ItemCollectionMetrics").is_none());
    for strong in [true, false] {
        let read=assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":strong,"ReturnConsumedCapacity":"TOTAL"})).await);
        assert_eq!(read["Item"], item);
        assert_eq!(read["ConsumedCapacity"]["TableName"], table);
        assert_eq!(read["ConsumedCapacity"]["CapacityUnits"], 0.0);
    }
    let silent = assert_ok(
        call(
            &store,
            "GetItem",
            json!({"TableName":table,"Key":key,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(silent["Item"], item);
    assert!(silent.get("ConsumedCapacity").is_none());
    let unrequested = assert_ok(put(&store, &table, item).await);
    assert!(unrequested.get("ItemCollectionMetrics").is_none());
    store.finish().await;
}

/// check_hot_partition_key_throttled_while_distributed_keys_at_same_rate_rejected.py
/// The excluded AWS load and throttle comparisons become bounded ordinary
/// writes. Accepted batch/probe counts must still equal the complete stored
/// partition counts.
#[tokio::test]
async fn given_writes_to_hot_and_distributed_partitions_when_batches_and_individual_puts_are_accepted_then_counts_match_every_stored_write()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    for (label, partition_count) in [("hot", 1), ("distributed", 50), ("four", 4)] {
        let mut writes = Vec::new();
        for partition in 0..partition_count {
            for index in 0..3 {
                writes.push(json!({"pk":{"S":format!("{label}-{partition}")},"sk":{"S":format!("batch-{index}")},"b":{"S":"payload"}}));
            }
        }
        for batch in writes.chunks(25) {
            let requests: Vec<_> = batch
                .iter()
                .map(|item| json!({"PutRequest":{"Item":item}}))
                .collect();
            assert_eq!(
                assert_ok(
                    call(
                        &store,
                        "BatchWriteItem",
                        json!({"RequestItems":{&table:requests}})
                    )
                    .await
                )["UnprocessedItems"],
                json!({})
            );
        }
        let mut stored = 0;
        for partition in 0..partition_count {
            let pk = format!("{label}-{partition}");
            let probe = json!({"pk":{"S":pk},"sk":{"S":"probe"},"b":{"S":"payload"}});
            assert_ok(put(&store, &table, probe.clone()).await);
            assert_eq!(
                get(&store, &table, json!({"pk":probe["pk"],"sk":probe["sk"]})).await,
                Some(probe)
            );
            let page=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":pk}},"Select":"COUNT","ConsistentRead":true})).await);
            assert_eq!(page["Count"], 4);
            stored += page["Count"].as_u64().unwrap();
        }
        assert_eq!(stored, partition_count as u64 * 4);
    }
    assert_eq!(scan_count(&store, &table).await, 220);
    store.finish().await;
}

#[tokio::test]
async fn given_sized_items_when_batch_get_reaches_its_response_limit_then_only_unreturned_keys_need_retry()
 {
    let store = TestStore::new().await;
    for (count, band) in [(100, 15 * 4096), (44, 95 * 4096)] {
        let table = pk_table(&store).await;
        let keys: Vec<_> = (0..count).map(|i| format!("k{i:03}")).collect();
        let pad = "x".repeat(band - 5 - keys[0].len());
        for key in &keys {
            assert_ok(put(&store, &table, json!({"pk":{"S":key},"pad":{"S":pad}})).await);
        }
        for &strong in if count == 100 {
            &[true, false][..]
        } else {
            &[true][..]
        } {
            let mut request = json!({&table:{"Keys":keys.iter().map(|k|json!({"pk":{"S":k}})).collect::<Vec<_>>(),"ConsistentRead":strong}});
            let mut seen = Vec::with_capacity(count);
            for round in 1..=10 {
                let mut page = assert_ok(
                    call(
                        &store,
                        "BatchGetItem",
                        json!({"RequestItems":request,"ReturnConsumedCapacity":"TOTAL"}),
                    )
                    .await,
                );
                let items = page["Responses"][&table].as_array().unwrap();
                if round == 1 {
                    if count == 100 {
                        assert_eq!(items.len(), 100);
                        assert_eq!(page["UnprocessedKeys"], json!({}));
                    } else {
                        assert!(items.len() < count);
                    }
                }
                for item in items {
                    assert_eq!(item["pad"]["S"].as_str().unwrap(), pad);
                    seen.push(item["pk"]["S"].as_str().unwrap().to_owned());
                }
                request = page["UnprocessedKeys"].take();
                if request == json!({}) {
                    break;
                }
            }
            seen.sort();
            assert_eq!(seen, keys);
        }
    }
    store.finish().await;
}

#[tokio::test]
async fn given_accepted_capacity_settings_when_a_table_is_updated_then_ordinary_writes_and_strong_reads_work()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let describe = || call(&store, "DescribeTable", json!({"TableName":table}));
    assert_eq!(
        assert_ok(describe().await)["Table"]["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    assert_ok(
        call(
            &store,
            "UpdateTable",
            json!({"TableName":table,"BillingMode":"PROVISIONED",
        "ProvisionedThroughput":{"ReadCapacityUnits":3,"WriteCapacityUnits":4}}),
        )
        .await,
    );
    assert!(
        assert_ok(describe().await)["Table"]
            .get("BillingModeSummary")
            .is_some()
    );
    let item = json!({"pk":{"S":"k1"},"v":{"S":"post-update"}});
    assert_ok(put(&store, &table, item.clone()).await);
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"k1"}})).await,
        Some(item)
    );
    assert_ok(
        call(
            &store,
            "UpdateTable",
            json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST"}),
        )
        .await,
    );
    assert_eq!(
        assert_ok(describe().await)["Table"]["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );

    let provisioned = unique_table_name().as_ref().to_owned();
    let create = |wcu| {
        json!({"TableName":provisioned,
        "BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":wcu},
        "KeySchema":[{"AttributeName":"acct","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"acct","AttributeType":"S"}]})
    };
    assert_validation(
        &call(&store, "CreateTable", create(0)).await,
        "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' \
         failed to satisfy constraint: Member must have value greater than or equal to 1",
    );
    let (status, missing) = call(&store, "DescribeTable", json!({"TableName":provisioned})).await;
    assert_eq!(status, 400);
    assert_eq!(
        missing["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        missing["message"],
        format!("Requested resource not found: Table: {provisioned} not found")
    );
    assert_ok(call(&store, "CreateTable", create(1)).await);
    let update_units = |read| {
        call(
            &store,
            "UpdateTable",
            json!({"TableName":provisioned,"ProvisionedThroughput":{"ReadCapacityUnits":read,"WriteCapacityUnits":1}}),
        )
    };
    assert_ok(call(&store,"UpdateTable",json!({"TableName":provisioned,"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}})).await);
    assert_ok(update_units(1).await);
    assert_eq!(
        assert_ok(call(&store, "DescribeTable", json!({"TableName":provisioned})).await)["Table"]
            ["TableStatus"],
        "ACTIVE"
    );
    assert_validation(
        &update_units(0).await,
        "1 validation error detected: Value '0' at 'provisionedThroughput.readCapacityUnits' \
         failed to satisfy constraint: Member must have value greater than or equal to 1",
    );
    assert_ok(update_units(2).await);
    assert_ok(
        call(
            &store,
            "UpdateTable",
            json!({"TableName":provisioned,"BillingMode":"PAY_PER_REQUEST"}),
        )
        .await,
    );
    assert_eq!(
        assert_ok(call(&store, "DescribeTable", json!({"TableName":provisioned})).await)["Table"]
            ["BillingModeSummary"]["BillingMode"],
        "PAY_PER_REQUEST"
    );
    let account = json!({"acct":{"S":"a-1"},"note":{"S":"one write unit"}});
    assert_ok(put(&store, &provisioned, account.clone()).await);
    assert_eq!(
        get(&store, &provisioned, json!({"acct":{"S":"a-1"}})).await,
        Some(account)
    );
    store.finish().await;
}

/// check_gsi_read_capacity_is_sized_by_the_projection_not_the_base_item.py
/// Capacity charges are excluded; the complete forty-row projection controls
/// remain supported.
#[tokio::test]
async fn given_forty_same_partition_items_when_keys_only_and_all_indexes_are_queried_then_complete_projection_sets_and_zero_table_capacity_match()
 {
    crate::aws_behavioral_table_tests::with_store(|store| Box::pin(async move {
        let table = unique_table_name().to_string();
        let indexes: Vec<_> = [("idx-keys-only","KEYS_ONLY"),("idx-all","ALL")].iter()
            .map(|(name,projection)|json!({"IndexName":name,"KeySchema":[{"AttributeName":"gsi1pk","KeyType":"HASH"}],"Projection":{"ProjectionType":projection}})).collect();
        assert_ok(call(store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
            "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"gsi1pk","AttributeType":"S"}],
            "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"GlobalSecondaryIndexes":indexes})).await);
        let expected: Vec<_> = (0..40).map(|i|format!("ITEM#{i:03}")).collect();
        let payload = "q".repeat(3800);
        for chunk in expected.chunks(25) {
            let writes: Vec<_> = chunk.iter().map(|pk|json!({"PutRequest":{"Item":{
                "pk":{"S":pk},"gsi1pk":{"S":"BUCKET#1"},"payload":{"S":payload}}}})).collect();
            assert_eq!(assert_ok(call(store,"BatchWriteItem",json!({"RequestItems":{&table:writes}})).await)["UnprocessedItems"],json!({}));
        }
        for (index, members) in [("idx-keys-only",vec!["gsi1pk","pk"]),("idx-all",vec!["gsi1pk","payload","pk"])] {
            let response = assert_ok(call(store,"Query",json!({"TableName":table,"IndexName":index,
                "KeyConditionExpression":"gsi1pk = :g","ExpressionAttributeValues":{":g":{"S":"BUCKET#1"}},
                "ReturnConsumedCapacity":"INDEXES"})).await);
            assert!(response.get("LastEvaluatedKey").is_none());
            assert_eq!(response["Count"],40);
            let items = response["Items"].as_array().unwrap();
            let mut pks: Vec<_> = items.iter().map(|item|item["pk"]["S"].as_str().unwrap().to_owned()).collect();
            pks.sort(); assert_eq!(pks,expected);
            for item in items {
                let mut names: Vec<_> = item.as_object().unwrap().keys().map(String::as_str).collect();
                names.sort(); assert_eq!(names,members);
                if index == "idx-all" { assert_eq!(item["payload"],json!({"S":payload})); }
            }
            assert_eq!(response["ConsumedCapacity"]["Table"]["CapacityUnits"].as_f64(),Some(0.0));
        }
    })).await;
}
