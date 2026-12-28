//! Independent table metadata, inventory and lifecycle source controls.

use serde_json::{Value, json};

use super::{
    aws_behavioral_item_a_tests::{assert_ok, call},
    aws_behavioral_table_tests::with_store,
    test_support::{TestStore, assert_conformance_body, unique_table_name},
};

fn request(name: &str, key: &str, mode: &str) -> Value {
    let mut request = json!({"TableName":name,"BillingMode":mode,
        "AttributeDefinitions":[{"AttributeName":key,"AttributeType":"S"}],
        "KeySchema":[{"AttributeName":key,"KeyType":"HASH"}]});
    if mode == "PROVISIONED" {
        request["ProvisionedThroughput"] = json!({"ReadCapacityUnits":5,"WriteCapacityUnits":5});
    }
    request
}

async fn create(store: &TestStore, name: &str) {
    assert_ok(call(store, "CreateTable", request(name, "id", "PAY_PER_REQUEST")).await);
}

async fn describe(store: &TestStore, name: &str) -> Value {
    assert_ok(call(store, "DescribeTable", json!({"TableName":name})).await)["Table"].clone()
}

async fn names(store: &TestStore, request: Value) -> Vec<String> {
    assert_ok(call(store, "ListTables", request).await)["TableNames"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| name.as_str().unwrap().to_owned())
        .collect()
}

fn missing(reply: (u16, Value), message: &str) {
    assert_eq!(
        reply,
        (
            400,
            json!({"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","message":message})
        )
    );
}

/// check_create_table_rejects_malformed_requests.py: missing required member
/// arm.
#[tokio::test]
async fn given_missing_table_name_when_create_is_refused_then_required_member_error_leaves_inventory_empty()
 {
    with_store(|store| Box::pin(async move {
        let mut request = request("unused-native-name","pk","PAY_PER_REQUEST");
        request.as_object_mut().unwrap().remove("TableName");
        assert_eq!(call(store,"CreateTable",request).await,(400,json!({
            "__type":"com.amazon.coral.validate#ValidationException",
            "message":"The parameter 'TableName' is required but was not present in the request"
        })));
        assert!(names(store,json!({})).await.is_empty());
    })).await;
}

async fn walk(store: &TestStore, start: &str, limit: usize) -> Vec<String> {
    let mut start = start.to_owned();
    let mut collected = Vec::new();
    for _ in 0..50 {
        let response = assert_ok(
            call(
                store,
                "ListTables",
                json!({"ExclusiveStartTableName":start,"Limit":limit}),
            )
            .await,
        );
        let page: Vec<_> = response["TableNames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect();
        assert!(page.len() <= limit);
        assert!(page.windows(2).all(|pair| pair[0] <= pair[1]));
        collected.extend(page);
        let Some(cursor) = response.get("LastEvaluatedTableName") else {
            return collected;
        };
        start = cursor.as_str().unwrap().to_owned();
    }
    panic!("table inventory did not end in fifty pages")
}

/// check_ddb_ltr_provisioned_table_omits_billing_summary_and_round_trips_capacity.py
/// check_ddb_ltr_describe_by_arn_resolves_the_same_table_as_by_name.py
/// check_ddb_ltr_on_demand_table_reports_zero_capacity_and_on_demand_warm_throughput.py
/// check_update_table_billing_mode_pay_per_request_no_op_accepted.py
/// Throughput accounting/echo is excluded; ordinary metadata and data remain
/// supported.
#[tokio::test]
async fn given_table_modes_when_described_by_name_and_arn_then_ordinary_metadata_and_noop_data_controls_match()
 {
    with_store(|store| {
        Box::pin(async move {
            for (mode, key) in [
                ("PROVISIONED", "id"),
                ("PAY_PER_REQUEST", "id"),
                ("PAY_PER_REQUEST", "pk"),
            ] {
                let table = unique_table_name().to_string();
                let request = request(&table, key, mode);
                assert_ok(call(store, "CreateTable", request.clone()).await);
                let before = describe(store, &table).await;
                assert_eq!(before["TableName"], table);
                assert_eq!(before["TableStatus"], "ACTIVE");
                assert_eq!(before["KeySchema"], request["KeySchema"]);
                assert_eq!(
                    before["AttributeDefinitions"],
                    request["AttributeDefinitions"]
                );
                assert_eq!(before["DeletionProtectionEnabled"], false);
                assert_eq!(
                    (
                        before["ItemCount"].as_u64(),
                        before["TableSizeBytes"].as_u64()
                    ),
                    (Some(0), Some(0))
                );
                assert_eq!(
                    before["BillingModeSummary"]["BillingMode"],
                    "PAY_PER_REQUEST"
                );
                for field in [
                    "StreamSpecification",
                    "GlobalSecondaryIndexes",
                    "LocalSecondaryIndexes",
                    "SSEDescription",
                    "Replicas",
                    "OnDemandThroughput",
                ] {
                    assert!(before.get(field).is_none(), "unexpected {field}");
                }
                let mut duplicate_request = request.clone();
                duplicate_request["BillingMode"] = json!("PAY_PER_REQUEST");
                duplicate_request
                    .as_object_mut()
                    .unwrap()
                    .remove("ProvisionedThroughput");
                let duplicate = call(store, "CreateTable", duplicate_request).await;
                assert_eq!(
                    duplicate,
                    (
                        400,
                        json!({"__type":"com.amazonaws.dynamodb.v20120810#ResourceInUseException",
            "message":format!("Table already exists: {table}")})
                    )
                );
                assert_eq!(describe(store, &table).await["TableId"], before["TableId"]);
                let arn = before["TableArn"].as_str().unwrap();
                assert_eq!(arn.split(':').nth(3), Some("us-east-1"));
                assert!(arn.ends_with(&format!(":table/{table}")));
                assert_ok(
                    call(
                        store,
                        "UpdateTable",
                        json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST"}),
                    )
                    .await,
                );
                let after = describe(store, &table).await;
                assert_eq!(
                    after["BillingModeSummary"]["BillingMode"],
                    "PAY_PER_REQUEST"
                );
                assert_eq!(describe(store, arn).await, after);
                let item = json!({key:{"S":"k1"},"v":{"S":"post-noop"}});
                assert_ok(call(store, "PutItem", json!({"TableName":table,"Item":item})).await);
                assert_eq!(
                    assert_ok(
                        call(
                            store,
                            "GetItem",
                            json!({"TableName":table,"Key":{key:{"S":"k1"}},"ConsistentRead":true})
                        )
                        .await
                    )["Item"],
                    item
                );
            }
        })
    })
    .await;
}

/// check_ddb_ltr_exclusive_start_at_an_absent_name_resumes_after_it.py
/// check_ddb_ltr_list_tables_cursor_lists_a_table_created_ahead_of_it_mid_walk.
/// py
#[tokio::test]
async fn given_absent_and_existing_name_cursors_when_new_tables_are_created_then_inventory_uses_live_name_order()
 {
    with_store(|store| {
        Box::pin(async move {
            let prefix = unique_table_name().to_string();
            let a = format!("{prefix}-a");
            let b = format!("{prefix}-b");
            create(store, &a).await;
            create(store, &b).await;
            for cursor in [format!("{prefix}-a0"), a.clone()] {
                assert_eq!(
                    names(store, json!({"ExclusiveStartTableName":cursor})).await,
                    std::slice::from_ref(&b)
                );
            }
            assert_eq!(
                names(store, json!({"ExclusiveStartTableName":prefix})).await,
                [a.clone(), b.clone()]
            );
            for name in [&a, &b] {
                assert_ok(call(store, "DeleteTable", json!({"TableName":name})).await);
            }
            let behind = format!("{prefix}-a");
            let cursor = format!("{prefix}-b");
            let ahead = format!("{prefix}-c");
            let last = format!("{prefix}-d");
            create(store, &cursor).await;
            create(store, &last).await;
            let page = assert_ok(
                call(
                    store,
                    "ListTables",
                    json!({"Limit":1,"ExclusiveStartTableName":prefix}),
                )
                .await,
            );
            assert_eq!(page["TableNames"], json!([cursor]));
            assert_eq!(page["LastEvaluatedTableName"], cursor);
            create(store, &behind).await;
            create(store, &ahead).await;
            assert_eq!(
                names(store, json!({"ExclusiveStartTableName":prefix})).await,
                [behind, cursor.clone(), ahead.clone(), last.clone()]
            );
            assert_eq!(walk(store, &cursor, 1).await, [ahead, last]);
        })
    })
    .await;
}

/// check_list_tables_pages_names_in_byte_order_across_punctuation.py
/// check_ddb_ltr_list_tables_limit_over_100_rejected.py
#[tokio::test]
async fn given_punctuation_names_when_listed_at_page_limits_then_order_cursors_and_limit_errors_match()
 {
    with_store(|store| Box::pin(async move {
    let prefix = unique_table_name().to_string();
    let expected: Vec<_> = ["-a-z","-a.z","-aZ","-a_z","-ab"].iter().map(|suffix| format!("{prefix}{suffix}")).collect();
    for name in expected.iter().rev() { create(store,name).await; }
    for limit in [1,100] { assert_eq!(walk(store,&prefix,limit).await,expected); }
    let rejected = call(store,"ListTables",json!({"Limit":101})).await;
    assert_eq!(rejected,(400,json!({"__type":"com.amazon.coral.validate#ValidationException",
        "message":"1 validation error detected: Value '101' at 'limit' failed to satisfy constraint: Member must have value less than or equal to 100"})));
    let page = names(store,json!({"Limit":100,"ExclusiveStartTableName":expected[0].strip_suffix('z').unwrap()})).await;
    assert!(page.len() <= 100); assert!(page.contains(&expected[0]));
    })).await;
}

/// check_ddb_ltr_deleted_table_reports_deleting_then_leaves_the_inventory.py
#[tokio::test]
async fn given_two_tables_when_one_is_deleted_then_response_is_deleting_and_only_active_sibling_remains()
 {
    with_store(|store| {
        Box::pin(async move {
            let doomed = unique_table_name().to_string();
            let keep = unique_table_name().to_string();
            create(store, &doomed).await;
            create(store, &keep).await;
            let deleted = assert_ok(call(store, "DeleteTable", json!({"TableName":doomed})).await);
            assert_eq!(deleted["TableDescription"]["TableName"], doomed);
            assert_eq!(deleted["TableDescription"]["TableStatus"], "DELETING");
            missing(
                call(store, "DescribeTable", json!({"TableName":doomed})).await,
                &format!("Requested resource not found: Table: {doomed} not found"),
            );
            assert_eq!(names(store, json!({})).await, std::slice::from_ref(&keep));
            assert_eq!(describe(store, &keep).await["TableStatus"], "ACTIVE");
        })
    })
    .await;
}

/// check_create_describe_delete.py
#[tokio::test]
async fn given_typed_item_when_table_is_created_updated_and_deleted_then_full_values_and_missing_errors_match()
 {
    with_store(|store| Box::pin(async move { let table = unique_table_name().to_string();
    let created = assert_ok(call(store,"CreateTable",request(&table,"id","PAY_PER_REQUEST")).await);
    assert_eq!(created["TableDescription"]["TableName"],table);
    let desc = describe(store,&table).await;
    assert_eq!(desc["KeySchema"],json!([{"AttributeName":"id","KeyType":"HASH"}]));
    assert_eq!(desc["TableStatus"],"ACTIVE"); assert_eq!(desc["BillingModeSummary"]["BillingMode"],"PAY_PER_REQUEST");
    let key = json!({"id":{"S":"nonce-native"}});
    let item = json!({"id":{"S":"nonce-native"},"s":{"S":"first"},"n":{"N":"15"},"f":{"N":"1.5"},
        "b":{"B":"AP8QgA=="},"flag":{"BOOL":true},"nul":{"NULL":true},"l":{"L":[{"S":"a"},{"N":"2"}]},
        "m":{"M":{"k":{"S":"v"},"neg":{"N":"-3"}}},"ss":{"SS":["x","y","z"]}});
    assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":item})).await);
    let read = assert_ok(call(store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":true})).await);
    assert_conformance_body(&read["Item"],&item,"typed lifecycle initial read");
    let updated = assert_ok(call(store,"UpdateItem",json!({"TableName":table,"Key":key,
        "UpdateExpression":"SET #s = :s ADD #n :inc REMOVE #flag","ExpressionAttributeNames":{"#s":"s","#n":"n","#flag":"flag"},
        "ExpressionAttributeValues":{":s":{"S":"second"},":inc":{"N":"5"}},"ReturnValues":"ALL_NEW"})).await);
    let mut expected = item; expected.as_object_mut().unwrap().remove("flag"); expected["s"] = json!({"S":"second"}); expected["n"] = json!({"N":"20"});
    assert_conformance_body(&updated["Attributes"],&expected,"typed lifecycle ALL_NEW");
    let read = assert_ok(call(store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":true})).await);
    assert_conformance_body(&read["Item"],&expected,"typed lifecycle changed read");
    assert!(names(store,json!({})).await.contains(&table));
    assert_ok(call(store,"DeleteTable",json!({"TableName":table})).await);
    missing(call(store,"DescribeTable",json!({"TableName":table})).await,&format!("Requested resource not found: Table: {table} not found"));
    assert!(!names(store,json!({})).await.contains(&table));
    missing(call(store,"PutItem",json!({"TableName":table,"Item":{"id":{"S":"after-delete"}}})).await,"Requested resource not found");
    missing(call(store,"DeleteTable",json!({"TableName":table})).await,&format!("Requested resource not found: Table: {table} not found"));
    })).await;
}

/// check_binary_range_key_item_set_and_nested_path_updates_then_table_refuses_reads.py
/// Provisioned unit echo is excluded; all typed mutations and absence controls
/// remain supported.
#[tokio::test]
async fn given_numeric_hash_binary_sort_item_when_sets_and_nested_values_change_then_returns_and_deleted_table_errors_match()
 {
    with_store(|store| Box::pin(async move { let table = unique_table_name().to_string();
    assert_ok(call(store,"CreateTable",json!({"TableName":table,"BillingMode":"PROVISIONED",
        "ProvisionedThroughput":{"ReadCapacityUnits":2,"WriteCapacityUnits":3},
        "AttributeDefinitions":[{"AttributeName":"tenant","AttributeType":"N"},{"AttributeName":"blob","AttributeType":"B"}],
        "KeySchema":[{"AttributeName":"tenant","KeyType":"HASH"},{"AttributeName":"blob","KeyType":"RANGE"}]})).await);
    let desc = describe(store,&table).await; assert_eq!(desc["TableStatus"],"ACTIVE");
    assert_eq!(desc["KeySchema"],json!([{"AttributeName":"tenant","KeyType":"HASH"},{"AttributeName":"blob","KeyType":"RANGE"}]));
    let mut definitions: Vec<_> = desc["AttributeDefinitions"].as_array().unwrap().iter()
        .map(|definition| (definition["AttributeName"].as_str().unwrap(),definition["AttributeType"].as_str().unwrap())).collect();
    definitions.sort(); assert_eq!(definitions,[("blob","B"),("tenant","N")]);
    let key = json!({"tenant":{"N":"42"},"blob":{"B":"AAH+ay1uYXRpdmU="}});
    let mut item = key.clone(); item.as_object_mut().unwrap().extend(json!({"s":{"S":""},"small":{"N":"-0.000123"},
        "ns":{"NS":["1","2.5","-3"]},"bs":{"BS":["YQ==","/wA="]},"ss":{"SS":["é","z"]},"el":{"L":[]},"em":{"M":{}},
        "deep":{"M":{"tags":{"L":[{"S":"t0"},{"S":"t1"}]},"n":{"N":"1"}}},"flag":{"BOOL":false}}).as_object().unwrap().clone());
    assert_ok(call(store,"PutItem",json!({"TableName":table,"Item":item})).await);
    let read = assert_ok(call(store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":true})).await);
    assert_conformance_body(&read["Item"],&item,"binary lifecycle initial read");
    let updated = assert_ok(call(store,"UpdateItem",json!({"TableName":table,"Key":key,
        "UpdateExpression":"SET deep.n = deep.n + :two, el = list_append(el, :more), s = :s REMOVE deep.tags[0] ADD ns :ns2, ss :ss2 DELETE bs :bs1",
        "ExpressionAttributeValues":{":two":{"N":"2"},":more":{"L":[{"N":"7"},{"NULL":true}]},":s":{"S":"filled"},
            ":ns2":{"NS":["2.5","10"]},":ss2":{"SS":["a"]},":bs1":{"BS":["YQ=="]}},"ReturnValues":"UPDATED_NEW"})).await);
    let changed = json!({"deep":{"M":{"n":{"N":"3"},"tags":{"L":[{"S":"t1"}]}}},"el":{"L":[{"N":"7"},{"NULL":true}]},
        "s":{"S":"filled"},"ns":{"NS":["1","2.5","-3","10"]},"ss":{"SS":["é","z","a"]},"bs":{"BS":["/wA="]}});
    assert_conformance_body(&updated["Attributes"],&changed,"binary lifecycle UPDATED_NEW");
    let old = assert_ok(call(store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE flag, ss","ReturnValues":"UPDATED_OLD"})).await);
    assert_conformance_body(&old["Attributes"],&json!({"flag":{"BOOL":false},"ss":{"SS":["é","z","a"]}}),"binary lifecycle UPDATED_OLD");
    let mut expected = item; expected.as_object_mut().unwrap().extend(changed.as_object().unwrap().clone());
    for name in ["flag","ss"] { expected.as_object_mut().unwrap().remove(name); }
    let read = assert_ok(call(store,"GetItem",json!({"TableName":table,"Key":key,"ConsistentRead":true})).await);
    assert_conformance_body(&read["Item"],&expected,"binary lifecycle final read");
    assert_ok(call(store,"DeleteTable",json!({"TableName":table})).await);
    missing(call(store,"DescribeTable",json!({"TableName":table})).await,&format!("Requested resource not found: Table: {table} not found"));
    assert!(!names(store,json!({})).await.contains(&table));
    missing(call(store,"GetItem",json!({"TableName":table,"Key":key})).await,"Requested resource not found");
    missing(call(store,"Query",json!({"TableName":table,"KeyConditionExpression":"tenant = :t","ExpressionAttributeValues":{":t":{"N":"42"}}})).await,"Requested resource not found");
    missing(call(store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET s = :s","ExpressionAttributeValues":{":s":{"S":"after-delete"}}})).await,"Requested resource not found");
    })).await;
}

/// check_list_tables_exclusive_start_name_length_bounds_rejected.py
/// check_list_tables_exclusive_start_name_outside_pattern_rejected.py
#[tokio::test]
async fn given_inventory_cursors_at_length_and_pattern_boundaries_when_listed_then_exact_errors_and_live_membership_match()
 {
    with_store(|store| Box::pin(async move {
        let table = unique_table_name().to_string();
        create(store,&table).await;
        let mut prefix = table.clone();
        prefix.pop().unwrap();
        let longest = format!("{prefix}{}", "-".repeat(255-prefix.len()));
        assert_eq!(longest.len(),255); assert!(longest < table);
        assert_eq!(names(store,json!({"ExclusiveStartTableName":longest,"Limit":1})).await,std::slice::from_ref(&table));
        let short = "aa"; let over = format!("{longest}-"); let bad = format!("{table}#a");
        for (cursor, constraint) in [(short.to_owned(),"Member must have length greater than or equal to 3"),
            (over,"Member must have length less than or equal to 255"),
            (bad,"Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")] {
            assert_eq!(call(store,"ListTables",json!({"ExclusiveStartTableName":cursor})).await,
                (400,json!({"__type":"com.amazon.coral.validate#ValidationException",
                    "message":format!("1 validation error detected: Value '{cursor}' at 'exclusiveStartTableName' failed to satisfy constraint: {constraint}")})));
        }
        assert_eq!(walk(store,"aaa",100).await,std::slice::from_ref(&table));
        assert!(names(store,json!({})).await.contains(&table));
        for cursor in [table.clone(),format!("{table}-a")] {
            assert!(!walk(store,&cursor,100).await.contains(&table));
        }
        assert!(walk(store,&prefix,100).await.contains(&table));
    })).await;
}
