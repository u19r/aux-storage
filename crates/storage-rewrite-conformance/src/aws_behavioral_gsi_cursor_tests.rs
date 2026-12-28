//! Native public-operation ports of the AWS GSI cursor checks.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_index_estate_tests::{create_estate, index_page},
    aws_behavioral_item_a_tests::{assert_ok, assert_validation, call, get},
    test_support::TestStore,
};

fn order_estate(count: usize) -> Value {
    let items: Vec<Value> = (0..count).map(|i| json!({
        "CustomerId":{"S":format!("cust-{:02}",i%3+1)},"OrderId":{"S":format!("order-{i:03}")},
        "Status":{"S":"PLACED"},"OrderSeq":{"N":i.to_string()}
    })).collect();
    json!({"create":{
        "KeySchema":[{"AttributeName":"CustomerId","KeyType":"HASH"},{"AttributeName":"OrderId","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"CustomerId","AttributeType":"S"},{"AttributeName":"OrderId","AttributeType":"S"},{"AttributeName":"Status","AttributeType":"S"},{"AttributeName":"OrderSeq","AttributeType":"N"}],
        "GlobalSecondaryIndexes":[{"IndexName":"StatusIndex","KeySchema":[{"AttributeName":"Status","KeyType":"HASH"},{"AttributeName":"OrderSeq","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],
        "BillingMode":"PAY_PER_REQUEST"
    },"items":items})
}

fn order_query(table: &str) -> Value {
    json!({"TableName":table,"IndexName":"StatusIndex","KeyConditionExpression":"#s = :s","ExpressionAttributeNames":{"#s":"Status"},"ExpressionAttributeValues":{":s":{"S":"PLACED"}}})
}

fn compound_estate(count: usize) -> Value {
    let items: Vec<Value> = (0..count).map(|i| json!({"pk":{"S":format!("item-{i:03}")},"tenant":{"S":"acme"},"region":{"S":"eu"},"ts":{"S":format!("{i:03}")}})).collect();
    json!({"create":{
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"tenant","AttributeType":"S"},{"AttributeName":"region","AttributeType":"S"},{"AttributeName":"ts","AttributeType":"S"}],
        "GlobalSecondaryIndexes":[{"IndexName":"by-tenant-region","KeySchema":[{"AttributeName":"tenant","KeyType":"HASH"},{"AttributeName":"region","KeyType":"HASH"},{"AttributeName":"ts","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],
        "BillingMode":"PAY_PER_REQUEST"
    },"items":items})
}

fn compound_query(table: &str) -> Value {
    json!({"TableName":table,"IndexName":"by-tenant-region","KeyConditionExpression":"tenant = :t AND #r = :r","ExpressionAttributeNames":{"#r":"region"},"ExpressionAttributeValues":{":t":{"S":"acme"},":r":{"S":"eu"}}})
}

async fn assert_page_walk(store: &TestStore, request: Value, expected: &[Value], limit: usize) {
    let full = index_page(store, "Query", request.clone(), expected.len()).await;
    assert_eq!(full["Items"], json!(expected));
    let mut next = request.clone();
    next["Limit"] = json!(limit);
    let mut collected = Vec::new();
    let mut first_key = None;
    let mut pages = 0;
    loop {
        let page = assert_ok(call(store, "Query", next.clone()).await);
        let items = page["Items"].as_array().unwrap();
        assert!(items.len() <= limit);
        assert_eq!(page["Count"], items.len());
        collected.extend(items.iter().cloned());
        pages += 1;
        assert!(pages <= 20);
        let Some(key) = page.get("LastEvaluatedKey") else {
            break;
        };
        // These estates consist of exactly the table and index keys.
        assert_eq!(key, items.last().unwrap());
        if first_key.is_none() {
            first_key = Some(key.clone());
        }
        next["ExclusiveStartKey"] = key.clone();
    }
    assert_eq!(pages, expected.len().div_ceil(limit));
    assert_eq!(collected, expected);
    let mut resume = request;
    resume["ExclusiveStartKey"] = first_key.unwrap();
    let rest = assert_ok(call(store, "Query", resume).await);
    assert_eq!(rest["Items"], json!(&expected[limit..]));
    assert!(rest.get("LastEvaluatedKey").is_none());
}

/// check_gsi_query_last_evaluated_key_carries_every_table_and_index_key_attribute.py.
#[tokio::test]
async fn given_four_key_attributes_when_paging_then_exact_cursors_resume_the_remaining_orders() {
    let store = TestStore::new().await;
    let estate = order_estate(24);
    let table = create_estate(&store, &estate).await;
    let items = estate["items"].as_array().unwrap();
    assert_page_walk(&store, order_query(&table), items, 5).await;
    for item in [items.first().unwrap(), items.last().unwrap()] {
        assert_eq!(
            get(
                &store,
                &table,
                json!({"CustomerId":item["CustomerId"],"OrderId":item["OrderId"]})
            )
            .await,
            Some(item.clone())
        );
    }
    store.finish().await;
}

/// check_query_gsi_two_hash_one_range_key_limit_pages_last_evaluated_key.py.
#[tokio::test]
async fn given_two_index_hash_keys_when_paging_then_exact_cursors_exclude_other_partitions_and_sparse_rows()
 {
    let store = TestStore::new().await;
    let mut estate = compound_estate(13);
    let expected = estate["items"].as_array().unwrap().clone();
    let sparse = json!({"pk":{"S":"sparse"},"tenant":{"S":"acme"},"region":{"S":"eu"}});
    estate["items"].as_array_mut().unwrap().extend([
        json!({"pk":{"S":"item-other"},"tenant":{"S":"acme"},"region":{"S":"us"},"ts":{"S":"000"}}),
        sparse.clone(),
    ]);
    let table = create_estate(&store, &estate).await;
    assert_page_walk(&store, compound_query(&table), &expected, 5).await;
    for item in [expected.first().unwrap(), expected.last().unwrap(), &sparse] {
        assert_eq!(
            get(&store, &table, json!({"pk":item["pk"]})).await,
            Some(item.clone())
        );
    }
    store.finish().await;
}

async fn assert_invalid_cursors(
    store: &TestStore,
    table: &str,
    request: Value,
    expected: &[Value],
    extra: Option<Value>,
) {
    index_page(store, "Query", request.clone(), expected.len()).await;
    let before = assert_ok(
        call(
            store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    let mut first = request.clone();
    first["Limit"] = json!(1);
    let page = assert_ok(call(store, "Query", first).await);
    assert_eq!(page["Items"], json!([expected[0]]));
    assert_eq!(page["LastEvaluatedKey"], expected[0]);
    let key = page["LastEvaluatedKey"].clone();
    let mut resume = request.clone();
    resume["ExclusiveStartKey"] = key.clone();
    let continuation = assert_ok(call(store, "Query", resume.clone()).await);
    assert_eq!(continuation["Items"], json!(&expected[1..]));
    let mut invalid = Vec::new();
    for name in key.as_object().unwrap().keys() {
        let mut missing = key.clone();
        missing.as_object_mut().unwrap().remove(name);
        invalid.push(missing);
    }
    if let Some(value) = extra {
        let mut key = key;
        key["ExtraField"] = value;
        invalid.push(key);
    }
    for key in invalid {
        let mut rejected = request.clone();
        rejected["ExclusiveStartKey"] = key;
        let reply = call(store, "Query", rejected).await;
        assert_validation(&reply, "The provided starting key is invalid");
        assert!(reply.1.get("Items").is_none());
        assert!(reply.1.get("Count").is_none());
    }
    assert_eq!(
        assert_ok(
            call(
                store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true})
            )
            .await
        )["Items"],
        before["Items"]
    );
    assert_eq!(
        assert_ok(call(store, "Query", resume).await)["Items"],
        continuation["Items"]
    );
}

/// check_gsi_query_exclusive_start_key_missing_an_index_key_attribute_rejected.
/// py.
#[tokio::test]
async fn given_four_field_cursor_when_any_field_is_missing_then_rejection_preserves_rows_and_continuation()
 {
    let store = TestStore::new().await;
    let mut estate = order_estate(5);
    for item in estate["items"].as_array_mut().unwrap() {
        item["CustomerId"] = json!({"S":"cust-01"});
    }
    let table = create_estate(&store, &estate).await;
    assert_invalid_cursors(
        &store,
        &table,
        order_query(&table),
        estate["items"].as_array().unwrap(),
        None,
    )
    .await;
    store.finish().await;
}

/// check_gsi_query_select_all_attributes_exclusive_start_key_missing_or_extra_attribute_rejected.py.
#[tokio::test]
async fn given_all_attributes_when_cursor_has_missing_or_extra_fields_then_rejection_preserves_rows()
 {
    let store = TestStore::new().await;
    let mut estate = order_estate(5);
    for item in estate["items"].as_array_mut().unwrap() {
        item["CustomerId"] = json!({"S":"cust-01"});
    }
    let table = create_estate(&store, &estate).await;
    let mut request = order_query(&table);
    request["Select"] = json!("ALL_ATTRIBUTES");
    assert_invalid_cursors(
        &store,
        &table,
        request,
        estate["items"].as_array().unwrap(),
        Some(json!({"S":"unexpected"})),
    )
    .await;
    store.finish().await;
}

/// check_query_gsi_two_hash_one_range_key_exclusive_start_key_missing_an_attribute_rejected.py.
#[tokio::test]
async fn given_compound_index_cursor_when_any_field_is_missing_then_rejection_preserves_rows_and_continuation()
 {
    let store = TestStore::new().await;
    let estate = compound_estate(5);
    let table = create_estate(&store, &estate).await;
    assert_invalid_cursors(
        &store,
        &table,
        compound_query(&table),
        estate["items"].as_array().unwrap(),
        None,
    )
    .await;
    store.finish().await;
}

/// check_gsi_query_paginates_with_last_evaluated_key.py.
#[tokio::test]
async fn given_interleaved_owners_when_paging_both_directions_then_rank_order_payloads_and_cursors_match()
 {
    let store = TestStore::new().await;
    let items: Vec<Value> = (0..25).map(|i| json!({"id":{"S":format!("item-{i:02}")},"owner":{"S":if i%2==0 {"alice"} else {"bob"}},"rank":{"N":((i*11)%97).to_string()},"payload":{"S":format!("payload-{i}")}})).collect();
    let estate = json!({"create":{
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"owner","AttributeType":"S"},{"AttributeName":"rank","AttributeType":"N"}],
        "GlobalSecondaryIndexes":[{"IndexName":"by-owner","KeySchema":[{"AttributeName":"owner","KeyType":"HASH"},{"AttributeName":"rank","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],"BillingMode":"PAY_PER_REQUEST"
    },"items":items});
    let table = create_estate(&store, &estate).await;
    for owner in ["alice", "bob"] {
        let mut expected: Vec<Value> = items
            .iter()
            .filter(|i| i["owner"]["S"] == owner)
            .cloned()
            .collect();
        expected.sort_by_key(|i| i["rank"]["N"].as_str().unwrap().parse::<u32>().unwrap());
        let request = json!({"TableName":table,"IndexName":"by-owner","KeyConditionExpression":"#o = :o","ExpressionAttributeNames":{"#o":"owner"},"ExpressionAttributeValues":{":o":{"S":owner}}});
        index_page(&store, "Query", request.clone(), expected.len()).await;
        for forward in [true, false] {
            let mut next = request.clone();
            next["Limit"] = json!(7);
            next["ScanIndexForward"] = json!(forward);
            let mut collected = Vec::new();
            let mut pages = 0;
            loop {
                let page = assert_ok(call(&store, "Query", next.clone()).await);
                let rows = page["Items"].as_array().unwrap();
                assert!(rows.len() <= 7);
                assert_eq!(page["Count"], rows.len());
                collected.extend(rows.iter().cloned());
                pages += 1;
                assert!(pages <= 20);
                let Some(key) = page.get("LastEvaluatedKey") else {
                    break;
                };
                let last = rows.last().unwrap();
                assert_eq!(
                    key,
                    &json!({"id":last["id"],"owner":last["owner"],"rank":last["rank"]})
                );
                next["ExclusiveStartKey"] = key.clone();
            }
            let mut want = expected.clone();
            if !forward {
                want.reverse();
            }
            assert_eq!(collected, want);
        }
    }
    assert_ok(call(&store, "DeleteTable", json!({"TableName":table})).await);
    let reply = call(&store, "DescribeTable", json!({"TableName":table})).await;
    assert!((400..500).contains(&reply.0));
    assert!(
        reply.1["__type"]
            .as_str()
            .unwrap()
            .ends_with("ResourceNotFoundException")
    );
    assert_eq!(
        reply.1["message"],
        format!("Requested resource not found: Table: {table} not found")
    );
    store.finish().await;
}
