//! Source-reviewed DynamoDB limit and rejection controls.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{assert_ok, assert_validation, call},
    test_support::{TestStore, normalize_attribute_sets, unique_table_name},
};

const UPDATE_TOO_LARGE: &str = "Item size to update has exceeded the maximum allowed size";
const LIMIT: usize = 409_600;

async fn table(store: &TestStore, key_name: &str, sort: bool) -> String {
    let name = unique_table_name().to_string();
    let mut request = json!({"TableName":name,"KeySchema":[{"AttributeName":key_name,"KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":key_name,"AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"});
    if sort {
        request["KeySchema"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName":"sk","KeyType":"RANGE"}));
        request["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName":"sk","AttributeType":"S"}));
    }
    assert_ok(call(store, "CreateTable", request).await);
    name
}

async fn put(store: &TestStore, table: &str, item: &Value) {
    assert_ok(call(store, "PutItem", json!({"TableName":table,"Item":item})).await);
}

async fn read(store: &TestStore, table: &str, key: &Value) -> Value {
    assert_ok(
        call(
            store,
            "GetItem",
            json!({"TableName":table,"Key":key,"ConsistentRead":true}),
        )
        .await,
    )["Item"]
        .clone()
}

async fn update(
    store: &TestStore,
    table: &str,
    key: &Value,
    expression: &str,
    values: &Value,
) -> (u16, Value) {
    call(store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":values})).await
}

/// check_update_item_size_floor_excludes_short_sort_key.py
/// check_update_item_size_floor_treats_key_name_and_value_bytes_equally.py
#[tokio::test]
async fn given_short_and_long_keys_when_update_crosses_the_item_limit_then_exact_boundary_and_rollback_hold()
 {
    let store = TestStore::new().await;
    for sort in [false, true] {
        for (key_name, value) in [
            ("k", "0".to_owned()),
            ("long_partition_key_name", "0".to_owned()),
            ("k", "x".repeat(23)),
            ("k", "x".repeat(30)),
        ] {
            let table = table(&store, key_name, sort).await;
            let mut key = json!({(key_name):{"S":value}});
            if sort {
                key["sk"] = json!({"S":"0"});
            }
            let existing_bytes = key_name.len() + value.len() + if sort { 3 } else { 0 };
            let ceiling = LIMIT - 1 - existing_bytes;
            for _ in 0..2 {
                put(&store, &table, &key).await;
                assert_ok(
                    update(
                        &store,
                        &table,
                        &key,
                        "SET v = :v",
                        &json!({":v":{"S":"x".repeat(ceiling)}}),
                    )
                    .await,
                );
                assert_eq!(
                    read(&store, &table, &key).await["v"],
                    json!({"S":"x".repeat(ceiling)})
                );
                put(&store, &table, &key).await;
                let error = update(
                    &store,
                    &table,
                    &key,
                    "SET v = :v",
                    &json!({":v":{"S":"x".repeat(ceiling+1)}}),
                )
                .await;
                assert_validation(&error, UPDATE_TOO_LARGE);
                assert_eq!(read(&store, &table, &key).await, key);
            }
        }
    }
    store.finish().await;
}

fn stored_size(item: &Value) -> usize {
    let item: storage_types::AttributeMap = serde_json::from_value(item.clone()).unwrap();
    let size = storage_types::LogicalItemSize::try_from_entries(item.iter()).unwrap();
    usize::try_from(u64::from(size)).unwrap()
}

/// AWS probe, eu-central-1 and us-east-1, 2026-12-22: with a condition that
/// fails, only the size of the request's own operands can refuse the update.
#[tokio::test]
async fn given_failing_condition_when_operands_cross_the_limit_then_size_wins_exactly_past_409600_bytes()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"absent"}});
    let big = json!({"N":"12345678901234567890123456789012345678"});
    let text = |len: usize| json!({"S":"x".repeat(len)});
    let list = |len: usize| json!({"L":[text(len)]});
    // Each largest length was measured on AWS.
    let cases: [(&str, Value, bool, usize); 11] = [
        ("SET v=:s", json!({}), false, 409_599),
        ("SET v=if_not_exists(v,:s)", json!({}), false, 409_599),
        ("SET m.k=:s", json!({}), false, 409_598),
        ("SET l[0]=:s", json!({}), false, 409_599),
        ("SET v=list_append(v,:s)", json!({}), true, 409_595),
        ("SET v=:s REMOVE w", json!({}), false, 409_599),
        ("SET a=:t,b=:s", json!({":t":text(1000)}), false, 408_598),
        ("SET v=:s,n=n+:o", json!({":o":{"N":"1"}}), false, 409_596),
        (
            "SET v=:s,n=if_not_exists(n,:g)+:o",
            json!({":o":{"N":"1"},":g":big}),
            false,
            409_576,
        ),
        ("SET v=:s ADD n :g", json!({":g":big}), false, 409_578),
        (
            "SET w=if_not_exists(longlonglong,x),v=:s",
            json!({}),
            false,
            409_598,
        ),
    ];
    for (expression, extra, is_list, largest) in cases {
        for len in [largest, largest + 1] {
            let mut values = extra.clone();
            values[":s"] = if is_list { list(len) } else { text(len) };
            let reply = call(
                &store,
                "UpdateItem",
                json!({
                    "TableName":table,"Key":key,"UpdateExpression":expression,
                    "ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":values
                }),
            )
            .await;
            if len > largest {
                assert_validation(&reply, UPDATE_TOO_LARGE);
            } else {
                assert!(
                    reply.1["__type"]
                        .as_str()
                        .unwrap()
                        .ends_with("#ConditionalCheckFailedException"),
                    "{expression}"
                );
            }
        }
    }
    store.finish().await;
}

/// AWS probe, eu-central-1, 2026-12-22: Base64 comes back padded whatever the
/// caller sent.
#[tokio::test]
async fn given_unpadded_binary_when_put_updated_and_read_then_every_response_is_padded() {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"bin"}});
    let nested = |a: &str, b: &str| json!({"M":{"l":{"L":[{"B":a},{"BS":[b]}]}}});
    let sent = json!({"pk":{"S":"bin"},"b":{"B":"YQ"},"s":{"BS":["YWI"]},"m":nested("YQ","YWI")});
    let stored =
        json!({"pk":{"S":"bin"},"b":{"B":"YQ=="},"s":{"BS":["YWI="]},"m":nested("YQ==","YWI=")});
    assert_ok(call(&store, "PutItem", json!({"TableName":table,"Item":sent})).await);
    assert_eq!(read(&store, &table, &key).await, stored);
    let updated = assert_ok(call(&store, "UpdateItem", json!({
        "TableName":table,"Key":key,"UpdateExpression":"SET u = :u, m.k = :u ADD s :u2",
        "ConditionExpression":"b = :b AND contains(s, :c)",
        "ExpressionAttributeValues":{":u":{"B":"YWJjZA"},":u2":{"BS":["YWI"]},":b":{"B":"YQ"},":c":{"B":"YWI"}},
        "ReturnValues":"UPDATED_NEW"
    })).await);
    assert_eq!(
        updated["Attributes"],
        json!({"u":{"B":"YWJjZA=="},"m":{"M":{"k":{"B":"YWJjZA=="}}},"s":{"BS":["YWI="]}})
    );
    store.finish().await;
}

/// check_update_item_request_shape_byte_charges_by_clause_kind.py
/// Request sizes count SET and ADD targets and literals at their stored size
/// (eu-central-1 and us-east-1, 2026-12-22), so here the final item decides.
#[tokio::test]
async fn given_each_update_clause_kind_when_boundary_is_measured_then_the_final_item_size_decides_and_rejections_preserve_state()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"00000001"}});
    for (base, expression, extra) in [
        (json!({}), "SET v = :v", json!({})),
        (
            json!({"m":{"M":{"x":{"S":"a"}}}}),
            "SET v = :v, m.x = :mval",
            json!({":mval":{"S":"a"}}),
        ),
        (
            json!({"n":{"N":"0"}}),
            "SET v = :v, n = n + :one",
            json!({":one":{"N":"0"}}),
        ),
        (
            json!({"f":{"S":"a"}}),
            "SET v = :v, f = if_not_exists(f, :fval)",
            json!({":fval":{"S":"a"}}),
        ),
        (
            json!({"c":{"N":"0"}}),
            "SET v = :v ADD c :zero",
            json!({":zero":{"N":"0"}}),
        ),
        (
            json!({"s":{"SS":["a"]}}),
            "SET v = :v DELETE s :absent",
            json!({":absent":{"SS":["q"]}}),
        ),
    ] {
        let mut original = key.clone();
        original
            .as_object_mut()
            .unwrap()
            .extend(base.as_object().unwrap().clone());
        // Every extra action leaves the other attributes at their old size.
        let ceiling = LIMIT - stored_size(&original) - "v".len();
        for _ in 0..2 {
            put(&store, &table, &original).await;
            let mut values = extra.clone();
            values[":v"] = json!({"S":"x".repeat(ceiling)});
            assert_ok(update(&store, &table, &key, expression, &values).await);
            let mut expected = original.clone();
            expected["v"] = values[":v"].clone();
            assert_eq!(read(&store, &table, &key).await, expected);
            put(&store, &table, &original).await;
            values[":v"] = json!({"S":"x".repeat(ceiling+1)});
            let error = update(&store, &table, &key, expression, &values).await;
            assert_validation(&error, UPDATE_TOO_LARGE);
            assert_eq!(read(&store, &table, &key).await, original);
        }
    }
    store.finish().await;
}

/// check_update_item_add_delete_empty_set_operand_rejected.py
/// check_update_item_add_empty_number_and_binary_set_operand_rejected.py
/// check_update_expression_add_delete_duplicate_set_operand_members_rejected.py
#[tokio::test]
async fn given_sets_when_empty_or_duplicate_update_operands_are_used_then_exact_errors_preserve_members_and_valid_controls_apply()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"x"}});
    let original =
        json!({"pk":{"S":"x"},"tags":{"SS":["only"]},"nums":{"NS":["1"]},"blobs":{"BS":["YQ=="]}});
    put(&store, &table, &original).await;
    for (expression, value, message) in [
        (
            "ADD tags :e",
            json!({"SS":[]}),
            "1 validation error detected: One or more parameter values were invalid: An string \
             set  may not be empty",
        ),
        (
            "DELETE tags :e",
            json!({"SS":[]}),
            "1 validation error detected: One or more parameter values were invalid: An string \
             set  may not be empty",
        ),
        (
            "ADD nums :e",
            json!({"NS":[]}),
            "1 validation error detected: One or more parameter values were invalid: An number \
             set  may not be empty",
        ),
        (
            "ADD blobs :e",
            json!({"BS":[]}),
            "1 validation error detected: One or more parameter values were invalid: Binary sets \
             should not be empty",
        ),
        (
            "ADD tags :e",
            json!({"SS":["dup","dup"]}),
            r#"1 validation error detected: One or more parameter values were invalid: Input collection ["dup", "dup"] contains duplicates."#,
        ),
        (
            "DELETE blobs :e",
            json!({"BS":["bm8=","bm8="]}),
            r#"1 validation error detected: One or more parameter values were invalid: Input collection ["bm8=","bm8="]of type BS contains duplicates."#,
        ),
    ] {
        let error = update(&store, &table, &key, expression, &json!({":e":value})).await;
        assert_validation(&error, message);
        assert_eq!(read(&store, &table, &key).await, original);
    }
    for (expression, value) in [
        ("ADD tags :e", json!({"SS":["more"]})),
        ("ADD nums :e", json!({"NS":["2"]})),
        ("ADD blobs :e", json!({"BS":["Yg=="]})),
    ] {
        assert_ok(update(&store, &table, &key, expression, &json!({":e":value})).await);
    }
    let mut actual = read(&store, &table, &key).await;
    let mut expected = json!({"pk":{"S":"x"},"tags":{"SS":["only","more"]},"nums":{"NS":["1","2"]},"blobs":{"BS":["YQ==","Yg=="]}});
    normalize_attribute_sets(&mut actual);
    normalize_attribute_sets(&mut expected);
    assert_eq!(actual, expected);
    store.finish().await;
}

/// check_delete_set_operand_type_mismatch_rejected.py
/// check_update_item_add_delete_operand_type_rejects_list_and_string.py
/// check_update_item_add_map_operand_rejected.py
#[tokio::test]
async fn given_number_set_and_map_attributes_when_add_delete_operand_types_disagree_then_validation_preserves_items_and_legal_operands_apply()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"x"}});
    let original = json!({"pk":{"S":"x"},"credits":{"N":"7"},"tags":{"SS":["a","b"]},"prefs":{"M":{"theme":{"S":"dark"}}}});
    put(&store, &table, &original).await;
    for (expression, value, message) in [
        (
            "ADD freshList :v",
            json!({"L":[{"S":"z"}]}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: ADD, operand type: LIST, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "DELETE freshStr :v",
            json!({"S":"z"}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: DELETE, operand type: STRING, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "ADD credits :v",
            json!({"L":[{"S":"z"}]}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: ADD, operand type: LIST, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "DELETE tags :v",
            json!({"S":"z"}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: DELETE, operand type: STRING, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "DELETE tags :v",
            json!({"N":"1"}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: DELETE, operand type: NUMBER, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "DELETE tags :v",
            json!({"NS":["1"]}),
            "An operand in the update expression has an incorrect data type",
        ),
        (
            "ADD credits :v",
            json!({"M":{"bonus":{"N":"1"}}}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: ADD, operand type: MAP, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "ADD extras :v",
            json!({"M":{"bonus":{"N":"1"}}}),
            "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
             operator or function; operator: ADD, operand type: MAP, typeSet: \
             ALLOWED_FOR_ADD_OPERAND",
        ),
        (
            "ADD prefs :v",
            json!({"NS":["3"]}),
            "An operand in the update expression has an incorrect data type",
        ),
    ] {
        let error = update(&store, &table, &key, expression, &json!({":v":value})).await;
        assert_validation(&error, message);
        assert_eq!(read(&store, &table, &key).await, original);
    }
    assert_ok(
        update(
            &store,
            &table,
            &key,
            "ADD credits :n, tags :s",
            &json!({":n":{"N":"5"},":s":{"SS":["veteran"]}}),
        )
        .await,
    );
    assert_ok(
        update(
            &store,
            &table,
            &key,
            "DELETE tags :v",
            &json!({":v":{"SS":["a"]}}),
        )
        .await,
    );
    let mut got = read(&store, &table, &key).await;
    let mut expected = original;
    expected["credits"] = json!({"N":"12"});
    expected["tags"] = json!({"SS":["b","veteran"]});
    normalize_attribute_sets(&mut got);
    normalize_attribute_sets(&mut expected);
    assert_eq!(got, expected);
    store.finish().await;
}

/// check_ddb_ss_expression_values_without_a_filter_expression_rejected.py
/// check_ddb_ss_filter_naming_an_undefined_expression_value_rejected.py
/// check_ddb_ss_unused_expression_attribute_name_rejected.py
/// check_ddb_ss_attribute_type_with_an_unknown_type_name_rejected.py
/// check_ddb_ss_in_operator_with_101_operands_rejected.py
#[tokio::test]
async fn given_five_status_items_when_scan_expressions_are_invalid_then_exact_errors_and_independent_controls_hold()
 {
    use crate::aws_behavioral_sparse_status_tests::{ids, status_items, table};
    let store = TestStore::new().await;
    let items = status_items();
    let table = table(&store, items.clone()).await;
    for (options, message) in [
        (
            json!({"ProjectionExpression":"id","ExpressionAttributeValues":{":a":{"S":"active"}}}),
            "ExpressionAttributeValues can only be specified when using expressions",
        ),
        (
            json!({"FilterExpression":"#s = :missing","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":a":{"S":"active"}}}),
            "Invalid FilterExpression: An expression attribute value used in expression is not \
             defined; attribute value: :missing",
        ),
        (
            json!({"ProjectionExpression":"id","ExpressionAttributeNames":{"#s":"status"}}),
            "Value provided in ExpressionAttributeNames unused in expressions: keys: {#s}",
        ),
    ] {
        let mut request = options;
        request["TableName"] = json!(table);
        let error = call(&store, "Scan", request).await;
        assert_validation(&error, message);
        assert_eq!(
            assert_ok(
                call(
                    &store,
                    "Scan",
                    json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
                )
                .await
            )["Count"],
            5
        );
    }
    let filtered=assert_ok(call(&store,"Scan",json!({"TableName":table,"ProjectionExpression":"id","FilterExpression":"#s = :a","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":a":{"S":"active"}},"ConsistentRead":true})).await);
    assert_eq!(
        ids(filtered["Items"].as_array().unwrap()),
        vec!["user-001", "user-005"]
    );
    let projected=assert_ok(call(&store,"Scan",json!({"TableName":table,"ProjectionExpression":"id, #s","ExpressionAttributeNames":{"#s":"status"},"ConsistentRead":true})).await);
    assert_eq!(projected["Items"].as_array().unwrap().len(), 5);
    for item in projected["Items"].as_array().unwrap() {
        assert_eq!(
            item.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec!["id", "status"]
        );
    }
    for invalid in ["X", "s"] {
        let error=call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","FilterExpression":"attribute_type(score, :t)","ExpressionAttributeValues":{":t":{"S":invalid}}})).await;
        assert_eq!(error.0, 400);
        assert!(
            error.1["__type"]
                .as_str()
                .unwrap()
                .ends_with("#ValidationException")
        );
        let prefix = format!(
            "Invalid FilterExpression: Invalid attribute type name found; type: {invalid}, valid \
             types: {{"
        );
        let names = error.1["message"]
            .as_str()
            .unwrap()
            .strip_prefix(&prefix)
            .unwrap()
            .strip_suffix('}')
            .unwrap()
            .split(',')
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            names,
            ["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"]
                .into_iter()
                .collect()
        );
    }
    assert_eq!(assert_ok(call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","FilterExpression":"attribute_type(score, :t)","ExpressionAttributeValues":{":t":{"S":"N"}},"ConsistentRead":true})).await)["Count"],5);
    for count in [101, 100] {
        let values: serde_json::Map<String, Value> = (0..count)
            .map(|i| {
                (
                    format!(":v{i}"),
                    json!({"S":if i==0 {"active".to_owned()} else {format!("x{i}")}}),
                )
            })
            .collect();
        let expression = format!(
            "#s IN ({})",
            (0..count)
                .map(|i| format!(":v{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let reply=call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","FilterExpression":expression,"ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":values,"ConsistentRead":true})).await;
        if count == 101 {
            assert_validation(
                &reply,
                "Invalid FilterExpression: The IN operator is provided with too many operands; \
                 number of operands: 101",
            );
        } else {
            assert_eq!(assert_ok(reply)["Count"], 2);
        }
    }
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
            )
            .await
        )["Count"],
        5
    );
    store.finish().await;
}

/// check_ddb_ss_get_item_with_a_string_typed_numeric_sort_key_rejected.py
/// check_ddb_ss_batch_write_with_duplicate_keys_rejected.py
#[tokio::test]
async fn given_composite_status_keys_when_type_or_duplicates_are_invalid_then_rejections_preserve_state_and_distinct_keys_commit()
 {
    use crate::aws_behavioral_sparse_status_tests::{status_items, table};
    let store = TestStore::new().await;
    let items = status_items();
    let table = table(&store, items.clone()).await;
    let key = json!({"id":{"S":"user-001"},"timestamp":{"N":"1700000000"}});
    let error = call(
        &store,
        "GetItem",
        json!({"TableName":table,"Key":{"id":{"S":"user-001"},"timestamp":{"S":"1700000000"}}}),
    )
    .await;
    assert_validation(&error, "The provided key element does not match the schema");
    assert_eq!(read(&store, &table, &key).await, items[0]);
    let mut first = items[0].clone();
    first["score"] = json!({"N":"1"});
    let mut second = items[0].clone();
    second["score"] = json!({"N":"2"});
    let error=call(&store,"BatchWriteItem",json!({"RequestItems":{&table:[{"PutRequest":{"Item":first}},{"PutRequest":{"Item":second}}]}})).await;
    assert_validation(&error, "Provided list of item keys contains duplicates");
    assert_eq!(read(&store, &table, &key).await, items[0]);
    for (hashes, ranges, scores) in [
        (
            ["shared-hash", "shared-hash"],
            ["1700000101", "1700000102"],
            ["11", "12"],
        ),
        (
            ["range-a", "range-b"],
            ["1700000200", "1700000200"],
            ["21", "22"],
        ),
    ] {
        let writes:Vec<_>=(0..2).map(|i|json!({"id":{"S":hashes[i]},"timestamp":{"N":ranges[i]},"score":{"N":scores[i]}})).collect();
        assert_eq!(assert_ok(call(&store,"BatchWriteItem",json!({"RequestItems":{&table:writes.iter().map(|i|json!({"PutRequest":{"Item":i}})).collect::<Vec<_>>()}})).await)["UnprocessedItems"],json!({}));
        for item in writes {
            assert_eq!(
                read(
                    &store,
                    &table,
                    &json!({"id":item["id"],"timestamp":item["timestamp"]})
                )
                .await,
                item
            );
        }
    }
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
            )
            .await
        )["Count"],
        9
    );
    store.finish().await;
}

/// check_ddb_gsi_query_naming_an_absent_index_rejected.py
/// check_ddb_gsi_query_omitting_the_index_partition_key_rejected.py
/// check_ddb_gsi_query_on_numeric_index_key_with_a_string_value_rejected.py
#[tokio::test]
async fn given_twenty_tasks_when_index_query_key_is_invalid_then_exact_errors_preserve_estate_and_legal_controls_match()
 {
    use crate::aws_behavioral_index_estate_tests::{create_estate, index_page, task_estate};
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"TaskStatus_CreationTime"}),
        20,
    )
    .await;
    for (index, expression, values, message) in [
        (
            "NoSuchIndex",
            "TaskStatus = :st",
            json!({":st":{"S":"BLOCKED"}}),
            "The table does not have the specified index: NoSuchIndex",
        ),
        (
            "TaskStatus_CreationTime",
            "CreationTime > :when",
            json!({":when":{"N":"1700000000000"}}),
            "Query condition missed key schema element: TaskStatus",
        ),
        (
            "CreationTime",
            "CreationTime = :when",
            json!({":when":{"S":"1700000001000"}}),
            "One or more parameter values were invalid: Condition parameter type does not match \
             schema type",
        ),
    ] {
        let error=call(&store,"Query",json!({"TableName":table,"IndexName":index,"KeyConditionExpression":expression,"ExpressionAttributeValues":values})).await;
        assert_validation(&error, message);
        assert_eq!(
            assert_ok(
                call(
                    &store,
                    "Scan",
                    json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
                )
                .await
            )["Count"],
            20
        );
    }
    let blocked=index_page(&store,"Query",json!({"TableName":table,"IndexName":"TaskStatus_CreationTime","KeyConditionExpression":"TaskStatus = :st","ExpressionAttributeValues":{":st":{"S":"BLOCKED"}}}),3).await;
    assert_eq!(blocked["Count"], 3);
    let base=assert_ok(call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","FilterExpression":"TaskStatus = :st","ExpressionAttributeValues":{":st":{"S":"BLOCKED"}},"ConsistentRead":true})).await);
    assert_eq!(base["Count"], 3);
    let keyed=index_page(&store,"Query",json!({"TableName":table,"IndexName":"CreationTime","KeyConditionExpression":"CreationTime = :when","ExpressionAttributeValues":{":when":{"N":"1700000001000"}}}),1).await;
    assert_eq!(keyed["Items"][0]["ContentId"], json!({"S":"CONT001"}));
    store.finish().await;
}

/// check_ddb_gsi_select_count_scan_from_a_cursor_missing_its_sort_key_rejected.
/// py
#[tokio::test]
async fn given_count_scan_cursor_when_sort_key_is_removed_then_rejected_and_full_cursor_still_counts_remainder()
 {
    use crate::aws_behavioral_index_estate_tests::{create_estate, task_estate};
    let store = TestStore::new().await;
    let table = create_estate(&store, &task_estate()).await;
    let page = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"Select":"COUNT","Limit":5,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(page["Count"], 5);
    let cursor = &page["LastEvaluatedKey"];
    assert_eq!(
        cursor
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["ContentId", "TaskId"]
    );
    for iteration in 0..3 {
        if iteration == 1 {
            let mut partial = cursor.clone();
            partial.as_object_mut().unwrap().remove("TaskId");
            let error=call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","ExclusiveStartKey":partial,"ConsistentRead":true})).await;
            assert_validation(&error, "The provided starting key is invalid");
        } else {
            let rest=assert_ok(call(&store,"Scan",json!({"TableName":table,"Select":"COUNT","ExclusiveStartKey":cursor,"ConsistentRead":true})).await);
            assert_eq!(
                (rest["Count"].as_u64(), rest["ScannedCount"].as_u64()),
                (Some(15), Some(15))
            );
        }
    }
    store.finish().await;
}

/// check_ddb_wf_consistent_read_on_gsi_query_rejected.py
/// check_ddb_wf_get_item_missing_sort_key_rejected.py
/// check_ddb_wf_query_without_partition_key_rejected.py
/// check_ddb_wf_select_count_with_projection_expression_rejected.py
/// check_ddb_wf_unaliased_reserved_word_projection_rejected.py
#[tokio::test]
async fn given_original_workflows_when_key_consistency_or_projection_is_invalid_then_errors_are_distinct_and_valid_controls_return_exact_data()
 {
    use crate::aws_behavioral_index_estate_tests::{create_estate, index_page, workflow_estate};
    let store = TestStore::new().await;
    let estate = workflow_estate();
    let table = create_estate(&store, &estate).await;
    let values = json!({":w":{"S":"wf-alpha"}});
    let eventual=index_page(&store,"Query",json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":values}),2).await;
    assert_eq!(eventual["Count"], 2);
    for (index, strong, message) in [
        (
            "NoSuchWorkflowIndex",
            false,
            "The table does not have the specified index: NoSuchWorkflowIndex",
        ),
        (
            "NoSuchWorkflowIndex",
            true,
            "The table does not have the specified index: NoSuchWorkflowIndex",
        ),
        (
            "WorkflowIndex",
            true,
            "Consistent reads are not supported on global secondary indexes",
        ),
    ] {
        let error=call(&store,"Query",json!({"TableName":table,"IndexName":index,"ConsistentRead":strong,"KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":values})).await;
        assert_validation(&error, message);
    }
    let error = call(
        &store,
        "GetItem",
        json!({"TableName":table,"Key":{"id":{"S":"web-001"}}}),
    )
    .await;
    assert_validation(&error, "The provided key element does not match the schema");
    assert_eq!(
        read(
            &store,
            &table,
            &json!({"id":{"S":"web-001"},"timestamp":{"S":"2024-01-15T10:00:00Z"}})
        )
        .await,
        estate["items"][0]
    );
    assert!(
        read(
            &store,
            &table,
            &json!({"id":{"S":"web-001"},"timestamp":{"S":"1999-01-01T00:00:00Z"}})
        )
        .await
        .is_null()
    );
    let error=call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":values})).await;
    assert_validation(&error, "Query condition missed key schema element: id");
    assert_eq!(assert_ok(call(&store,"Scan",json!({"TableName":table,"FilterExpression":"workflowId = :w","ExpressionAttributeValues":values,"ConsistentRead":true})).await)["Count"],2);
    let mut base = json!({"TableName":table,"KeyConditionExpression":"id = :id","ExpressionAttributeValues":{":id":{"S":"web-001"}},"ConsistentRead":true});
    assert_eq!(
        assert_ok(call(&store, "Query", base.clone()).await)["Count"],
        1
    );
    base["Select"] = json!("COUNT");
    base["ProjectionExpression"] = json!("id");
    let error = call(&store, "Query", base.clone()).await;
    assert_validation(
        &error,
        "1 validation error detected: Cannot specify the ProjectionExpression when choosing to \
         get only the Count",
    );
    base.as_object_mut().unwrap().remove("ProjectionExpression");
    let counted = assert_ok(call(&store, "Query", base.clone()).await);
    assert_eq!(counted["Count"], 1);
    assert!(counted.get("Items").is_none());
    base.as_object_mut().unwrap().remove("Select");
    base["ProjectionExpression"] = json!("id");
    assert_eq!(
        assert_ok(call(&store, "Query", base).await)["Items"],
        json!([{"id":{"S":"web-001"}}])
    );
    let keys: Vec<_> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| json!({"id":i["id"],"timestamp":i["timestamp"]}))
        .collect();
    let error = call(
        &store,
        "BatchGetItem",
        json!({"RequestItems":{&table:{"Keys":keys,"ProjectionExpression":"id, status"}}}),
    )
    .await;
    assert_validation(
        &error,
        "Invalid ProjectionExpression: Attribute name is a reserved keyword; reserved keyword: \
         status",
    );
    let batch=assert_ok(call(&store,"BatchGetItem",json!({"RequestItems":{&table:{"Keys":keys,"ProjectionExpression":"id, #s","ExpressionAttributeNames":{"#s":"status"}}}})).await);
    assert_eq!(batch["UnprocessedKeys"], json!({}));
    let mut got = batch["Responses"][&table].as_array().unwrap().clone();
    got.sort_by_key(|i| i["id"]["S"].as_str().unwrap().to_owned());
    let mut want: Vec<_> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| json!({"id":i["id"],"status":i["status"]}))
        .collect();
    want.sort_by_key(|i| i["id"]["S"].as_str().unwrap().to_owned());
    assert_eq!(got, want);
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
            )
            .await
        )["Count"],
        3
    );
    store.finish().await;
}

/// check_list_append_wrong_case_function_name_rejected.py
/// check_update_item_nested_function_operand_rejected.py
/// check_nested_placeholder_path_missing_segment_rejected.py
#[tokio::test]
async fn given_document_functions_when_name_nesting_or_parent_path_is_invalid_then_errors_preserve_state_and_legal_controls_apply()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"x"}});
    let original = json!({"pk":{"S":"x"},"l":{"L":[{"N":"1"}]},"fis":{"M":{"isa":{"M":{"events":{"N":"0"}}}}}});
    put(&store, &table, &original).await;
    for (expression, names, values, message) in [
        (
            "SET #l = LIST_APPEND(#l, :v)",
            json!({"#l":"l"}),
            json!({":v":{"L":[{"N":"2"}]}}),
            "1 validation error detected: Invalid UpdateExpression: Invalid function name; \
             function: LIST_APPEND",
        ),
        (
            "SET #l = list_append(list_append(#l, :a), :b)",
            json!({"#l":"l"}),
            json!({":a":{"L":[{"N":"2"}]},":b":{"L":[{"N":"3"}]}}),
            "1 validation error detected: Invalid UpdateExpression: The function is not allowed \
             to be used this way in an expression; function: list_append",
        ),
        (
            "SET #l = if_not_exists(if_not_exists(#l, :a), :b)",
            json!({"#l":"l"}),
            json!({":a":{"L":[{"N":"2"}]},":b":{"L":[{"N":"3"}]}}),
            "1 validation error detected: Invalid UpdateExpression: Operator or function requires \
             a document path; operator or function: if_not_exists",
        ),
        (
            "ADD #f.#x.#e :one",
            json!({"#f":"fis","#x":"tags","#e":"events"}),
            json!({":one":{"N":"1"}}),
            "The document path provided in the update expression is invalid for update",
        ),
        (
            "DELETE #f.#y.#l :s",
            json!({"#f":"fis","#y":"tags","#l":"labels"}),
            json!({":s":{"SS":["a"]}}),
            "The document path provided in the update expression is invalid for update",
        ),
    ] {
        let error=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeNames":names,"ExpressionAttributeValues":values})).await;
        assert_validation(&error, message);
        assert_eq!(read(&store, &table, &key).await, original);
    }
    for (expression, names, values) in [
        (
            "SET #l = list_append(#l, :v)",
            json!({"#l":"l"}),
            json!({":v":{"L":[{"N":"2"}]}}),
        ),
        (
            "SET #m = list_append(if_not_exists(#m, :empty), :c)",
            json!({"#m":"m"}),
            json!({":empty":{"L":[]},":c":{"L":[{"N":"9"}]}}),
        ),
        (
            "ADD #f.#i.#e :one",
            json!({"#f":"fis","#i":"isa","#e":"events"}),
            json!({":one":{"N":"1"}}),
        ),
    ] {
        assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeNames":names,"ExpressionAttributeValues":values})).await);
    }
    let mut expected = original;
    expected["l"] = json!({"L":[{"N":"1"},{"N":"2"}]});
    expected["m"] = json!({"L":[{"N":"9"}]});
    expected["fis"]["M"]["isa"]["M"]["events"] = json!({"N":"1"});
    assert_eq!(read(&store, &table, &key).await, expected);
    store.finish().await;
}

/// check_update_item_add_arithmetic_result_exceeding_precision_rejected.py
/// check_put_item_number_precision_exceeds_limit_rejected.py
#[tokio::test]
async fn given_38_digit_number_when_add_result_or_put_literal_exceeds_precision_then_rejected_and_trimmable_result_commits()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"x"}});
    let original = json!({"pk":{"S":"x"},"bal":{"N":"9".repeat(38)}});
    put(&store, &table, &original).await;
    let error = update(
        &store,
        &table,
        &key,
        "ADD bal :inc",
        &json!({":inc":{"N":"9"}}),
    )
    .await;
    assert_validation(
        &error,
        "Number overflow. Attempting to store a number with magnitude larger than supported range",
    );
    assert_eq!(read(&store, &table, &key).await, original);
    let bad = json!({"pk":{"S":"bad"},"n":{"N":"123456789012345678901234567890123456789"}});
    let error = call(&store, "PutItem", json!({"TableName":table,"Item":bad})).await;
    assert_validation(
        &error,
        "1 validation error detected: Attempting to store more than 38 significant digits in a \
         Number",
    );
    assert!(
        read(&store, &table, &json!({"pk":{"S":"bad"}}))
            .await
            .is_null()
    );
    let response=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"ADD bal :one","ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"ALL_NEW"})).await);
    assert_eq!(
        response["Attributes"],
        json!({"pk":{"S":"x"},"bal":{"N":format!("1{}","0".repeat(38))}})
    );
    store.finish().await;
}

/// check_update_item_delete_string_operand_on_absent_item.py
#[tokio::test]
async fn given_absent_item_when_delete_operand_is_string_then_rejected_and_valid_set_noop_also_leaves_item_absent()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"missing"}});
    let error = update(
        &store,
        &table,
        &key,
        "DELETE tags :v",
        &json!({":v":{"S":"z"}}),
    )
    .await;
    assert_validation(
        &error,
        "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
         operator or function; operator: DELETE, operand type: STRING, typeSet: \
         ALLOWED_FOR_ADD_OPERAND",
    );
    assert!(read(&store, &table, &key).await.is_null());
    assert_ok(
        update(
            &store,
            &table,
            &key,
            "DELETE tags :v",
            &json!({":v":{"SS":["z"]}}),
        )
        .await,
    );
    assert!(read(&store, &table, &key).await.is_null());
    store.finish().await;
}

/// check_update_item_nested_path_set_target_charge_below_plain_set.py
/// check_update_item_list_index_set_target_charge_below_plain_set.py
#[tokio::test]
async fn given_nested_map_or_list_target_when_set_crosses_the_item_limit_then_only_stored_bytes_count_and_old_value_survives()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"00000001"}});
    for (expression, replaced_bytes) in
        [("SET v = :v", 0), ("SET m.x = :v", 1), ("SET l[0] = :v", 1)]
    {
        let mut original = key.clone();
        if expression.contains("l[0]") {
            original["l"] = json!({"L":[{"S":"z"}]});
        } else {
            original["m"] = json!({"M":{"x":{"S":"z"}}});
        }
        let target_bytes = usize::from(replaced_bytes == 0);
        let ceiling = LIMIT - stored_size(&original) - target_bytes + replaced_bytes;
        put(&store, &table, &original).await;
        assert_ok(
            update(
                &store,
                &table,
                &key,
                expression,
                &json!({":v":{"S":"x".repeat(ceiling)}}),
            )
            .await,
        );
        let got = read(&store, &table, &key).await;
        let value = if expression.contains("m.x") {
            &got["m"]["M"]["x"]
        } else if expression.contains("l[0]") {
            &got["l"]["L"][0]
        } else {
            &got["v"]
        };
        assert_eq!(value, &json!({"S":"x".repeat(ceiling)}));
        put(&store, &table, &original).await;
        let error = update(
            &store,
            &table,
            &key,
            expression,
            &json!({":v":{"S":"x".repeat(ceiling+1)}}),
        )
        .await;
        assert_validation(&error, UPDATE_TOO_LARGE);
        assert_eq!(read(&store, &table, &key).await, original);
    }
    store.finish().await;
}

fn assert_service_error(reply: &(u16, Value), code: &str, message: &str) {
    assert_eq!(reply.0, 400, "{}", reply.1);
    assert!(
        reply.1["__type"]
            .as_str()
            .unwrap()
            .ends_with(&format!("#{code}"))
    );
    assert_eq!(
        reply.1["message"]
            .as_str()
            .or_else(|| reply.1["Message"].as_str())
            .unwrap(),
        message
    );
}

/// check_update_table_gsi_update_absent_index_or_table_rejected.py
/// check_update_table_six_gsi_deletes_of_absent_indexes_limit_exceeded_rejected.py
#[tokio::test]
async fn given_table_without_indexes_when_absent_index_updates_or_many_deletes_run_then_lookup_and_count_errors_preserve_catalog()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for enabled in [true, false] {
        assert_ok(
            call(
                &store,
                "UpdateTable",
                json!({"TableName":table,"DeletionProtectionEnabled":enabled}),
            )
            .await,
        );
        assert_eq!(
            assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"]
                ["DeletionProtectionEnabled"],
            enabled
        );
    }
    for (read, write) in [(1_000_000_001_u64, 5), (5, 1_000_000_001)] {
        let error=call(&store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"absent-index","ProvisionedThroughput":{"ReadCapacityUnits":read,"WriteCapacityUnits":write}}}]})).await;
        assert_service_error(
            &error,
            "ResourceNotFoundException",
            &format!("Requested resource not found: Index absent-index for table {table}"),
        );
    }
    let missing = unique_table_name().to_string();
    let error=call(&store,"UpdateTable",json!({"TableName":missing,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"absent-index","ProvisionedThroughput":{"ReadCapacityUnits":1_000_000_001_u64,"WriteCapacityUnits":5}}}]})).await;
    assert_service_error(
        &error,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Table: {missing} not found"),
    );
    let deletes: Vec<_> = (0..6)
        .map(|i| json!({"Delete":{"IndexName":format!("absent-index-{i}")}}))
        .collect();
    let error = call(
        &store,
        "UpdateTable",
        json!({"TableName":table,"GlobalSecondaryIndexUpdates":deletes}),
    )
    .await;
    assert_service_error(
        &error,
        "LimitExceededException",
        "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously \
         per table",
    );
    let error=call(&store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"absent-index-0"}}]})).await;
    assert_service_error(
        &error,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Index absent-index-0 for table {table}"),
    );
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    assert!(desc.get("GlobalSecondaryIndexes").is_none());
    assert_eq!(desc["DeletionProtectionEnabled"], false);
    store.finish().await;
}

/// check_ddb_gsi_create_and_delete_paired_in_one_update_rejected.py
#[tokio::test]
async fn given_six_indexes_when_one_create_and_one_delete_are_paired_then_online_change_limit_preserves_every_index()
 {
    use crate::aws_behavioral_index_estate_tests::{create_estate, task_estate};
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    let names = |indexes: &Value| {
        indexes
            .as_array()
            .unwrap()
            .iter()
            .map(|index| index["IndexName"].as_str().unwrap().to_owned())
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)
        ["Table"]["GlobalSecondaryIndexes"]
        .clone();
    assert_eq!(
        names(&before),
        names(&estate["create"]["GlobalSecondaryIndexes"])
    );
    let error=call(&store,"UpdateTable",json!({"TableName":table,"AttributeDefinitions":[{"AttributeName":"Description","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"DescriptionIndex","KeySchema":[{"AttributeName":"Description","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}},{"Delete":{"IndexName":"TaskId"}}]})).await;
    assert_service_error(
        &error,
        "LimitExceededException",
        "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously \
         per table",
    );
    let after = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"]
        ["GlobalSecondaryIndexes"]
        .clone();
    assert_eq!(names(&before), names(&after));
    store.finish().await;
}

/// check_create_table_gsi_and_lsi_sharing_index_name_rejected.py
/// Actual LSI descriptions are excluded; shape rejection and the supported GSI
/// control remain.
#[tokio::test]
async fn given_global_and_local_indexes_with_same_name_when_create_runs_then_duplicate_is_rejected_and_distinct_local_name_allows_global_schema()
 {
    let store = TestStore::new().await;
    let name = unique_table_name().to_string();
    let global = json!({"IndexName":"shared-idx","KeySchema":[{"AttributeName":"gsiPk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}});
    let mut request = json!({"TableName":name,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gsiPk","AttributeType":"S"},{"AttributeName":"lsiSk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[global],"LocalSecondaryIndexes":[{"IndexName":"shared-idx","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"lsiSk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}]});
    let error = call(&store, "CreateTable", request.clone()).await;
    assert_validation(
        &error,
        "One or more parameter values were invalid: Duplicate index name: shared-idx",
    );
    let missing = call(&store, "DescribeTable", json!({"TableName":name})).await;
    assert_service_error(
        &missing,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Table: {name} not found"),
    );
    request["LocalSecondaryIndexes"][0]["IndexName"] = json!("renamed-lsi");
    assert_ok(call(&store, "CreateTable", request).await);
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":name})).await)["Table"].clone();
    let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0]["IndexName"], "shared-idx");
    assert_eq!(indexes[0]["KeySchema"], global["KeySchema"]);
    assert_eq!(indexes[0]["Projection"], global["Projection"]);
    store.finish().await;
}

/// check_update_table_gsi_update_shape_validation_precedes_table_lookup_rejected.py
#[tokio::test]
async fn given_malformed_index_capacity_shapes_when_table_exists_or_is_missing_then_all_shape_errors_precede_lookup_and_catalog_is_unchanged()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for enabled in [true, false] {
        assert_ok(
            call(
                &store,
                "UpdateTable",
                json!({"TableName":table,"DeletionProtectionEnabled":enabled}),
            )
            .await,
        );
        assert_eq!(
            assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"]
                ["DeletionProtectionEnabled"],
            enabled
        );
    }
    let error=call(&store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"bad name!","ProvisionedThroughput":{"ReadCapacityUnits":null,"WriteCapacityUnits":null}}},{"Update":{"IndexName":"cd","ProvisionedThroughput":{"ReadCapacityUnits":5}}}]})).await;
    assert_validation(
        &error,
        "5 validation errors detected: Value 'bad name!' at \
         'globalSecondaryIndexUpdates.1.member.update.indexName' failed to satisfy constraint: \
         Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value null at \
         'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.writeCapacityUnits' \
         failed to satisfy constraint: Member must not be null; Value null at \
         'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.readCapacityUnits' \
         failed to satisfy constraint: Member must not be null; Value 'cd' at \
         'globalSecondaryIndexUpdates.2.member.update.indexName' failed to satisfy constraint: \
         Member must have length greater than or equal to 3; Value null at \
         'globalSecondaryIndexUpdates.2.member.update.provisionedThroughput.writeCapacityUnits' \
         failed to satisfy constraint: Member must not be null",
    );
    let error=call(&store,"UpdateTable",json!({"TableName":unique_table_name().to_string(),"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":"whatever","ProvisionedThroughput":{"ReadCapacityUnits":-1,"WriteCapacityUnits":0}}}]})).await;
    assert_validation(
        &error,
        "2 validation errors detected: Value '0' at \
         'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.writeCapacityUnits' \
         failed to satisfy constraint: Member must have value greater than or equal to 1; Value \
         '-1' at 'globalSecondaryIndexUpdates.1.member.update.provisionedThroughput.\
         readCapacityUnits' failed to satisfy constraint: Member must have value greater than or \
         equal to 1",
    );
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    assert!(desc.get("GlobalSecondaryIndexes").is_none());
    assert_eq!(desc["DeletionProtectionEnabled"], false);
    store.finish().await;
}

/// check_malformed_n_in_key_is_top_level_validation_not_cancellation.py
#[tokio::test]
async fn given_malformed_numeric_sort_keys_when_six_public_reads_or_writes_run_then_top_level_errors_preserve_item_and_transaction_sibling()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let key = json!({"pk":{"S":"k1"},"sk":{"N":"5"}});
    let original = json!({"pk":{"S":"k1"},"sk":{"N":"5"},"v":{"S":"orig"}});
    put(&store, &table, &original).await;
    let sibling = json!({"pk":{"S":"sibling"},"sk":{"N":"1"}});
    let mut failures = Vec::new();
    for malformed in ["abc", "", "1e99999"] {
        let bad_key = json!({"pk":{"S":"k1"},"sk":{"N":malformed}});
        let expected = if malformed == "1e99999" {
            "Number overflow. Attempting to store a number with magnitude larger than supported \
             range"
                .to_owned()
        } else {
            format!("The parameter cannot be converted to a numeric value: {malformed}")
        };
        for (operation, request) in [
            ("GetItem", json!({"TableName":table,"Key":bad_key})),
            ("DeleteItem", json!({"TableName":table,"Key":bad_key})),
            (
                "Query",
                json!({"TableName":table,"KeyConditionExpression":"pk = :pk and sk = :sk","ExpressionAttributeValues":{":pk":{"S":"k1"},":sk":{"N":malformed}}}),
            ),
            (
                "BatchGetItem",
                json!({"RequestItems":{&table:{"Keys":[bad_key]}}}),
            ),
            (
                "TransactGetItems",
                json!({"TransactItems":[{"Get":{"TableName":table,"Key":bad_key}}]}),
            ),
            (
                "TransactWriteItems",
                json!({"TransactItems":[{"Put":{"TableName":table,"Item":{"pk":{"S":"sibling"},"sk":{"N":"1"},"v":{"S":"new"}}}},{"Update":{"TableName":table,"Key":bad_key,"UpdateExpression":"SET v = :v","ExpressionAttributeValues":{":v":{"S":"updated"}}}}]}),
            ),
        ] {
            let error = call(&store, operation, request).await;
            let message = if operation == "TransactWriteItems" && malformed.is_empty() {
                // The strict wire corpus omits the colon on empty numeric write
                // keys.
                "The parameter cannot be converted to a numeric value".to_owned()
            } else if operation == "DeleteItem" {
                format!("1 validation error detected: {expected}")
            } else {
                expected.clone()
            };
            if error.0 != 400
                || !error.1["__type"]
                    .as_str()
                    .is_some_and(|code| code.ends_with("#ValidationException"))
                || error.1["message"] != message
                || error.1.get("CancellationReasons").is_some()
            {
                failures.push(format!(
                    "{operation} / {malformed}: expected ValidationException {message:?}; got \
                     {error:?}"
                ));
            }
            assert_eq!(read(&store, &table, &key).await, original);
            assert!(read(&store, &table, &sibling).await.is_null());
        }
    }
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    assert!(read(&store, &table, &key).await.is_null());
    store.finish().await;
    assert!(failures.is_empty(), "{failures:#?}");
}

const ITEM_TOO_LARGE: &str = "Item size has exceeded the maximum allowed size";
const NESTING_TOO_DEEP: &str = "Nesting Levels have exceeded supported limits: Attributes in the \
                                item have nested levels beyond supported limit";

fn wrap_document(wrappers: usize, list: bool) -> Value {
    let mut value = json!({"S":"leaf"});
    for _ in 0..wrappers {
        value = if list {
            json!({"L":[value]})
        } else {
            json!({"M":{"n":value}})
        };
    }
    value
}

async fn batch_put(store: &TestStore, table: &str, items: &[Value]) -> (u16, Value) {
    let requests: Vec<_> = items
        .iter()
        .map(|item| json!({"PutRequest":{"Item":item}}))
        .collect();
    call(
        store,
        "BatchWriteItem",
        json!({"RequestItems":{(table):requests}}),
    )
    .await
}

/// check_attribute_name_length_limit.py;
/// check_put_item_nested_map_key_byte_limit_rejected.py
#[tokio::test]
async fn given_top_level_and_nested_names_when_byte_limits_are_crossed_then_exact_errors_leave_no_item()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for nested in [false, true] {
        let widest = "m".repeat(65535);
        let mut item = json!({"pk":{"S":"fits"}});
        if nested {
            item["doc"] = json!({"M":{(widest.clone()):{"N":"7"},"short":{"S":"kept"}}});
        } else {
            item[&widest] = json!({"S":"value"});
        }
        put(&store, &table, &item).await;
        assert_eq!(
            read(&store, &table, &json!({"pk":{"S":"fits"}})).await,
            item
        );
        for (name, message) in [
            (
                "m".repeat(65536),
                "1 validation error detected: Attribute name is too large, must be less than \
                 65536 bytes",
            ),
            (
                "é".repeat(32768),
                "1 validation error detected: Attribute name is too large, must be less than \
                 65536 bytes",
            ),
            (
                String::new(),
                "1 validation error detected: Empty attribute name",
            ),
        ] {
            if !nested && name.is_empty() {
                continue;
            }
            let mut rejected = json!({"pk":{"S":"bad"}});
            if nested {
                rejected["doc"] = json!({"M":{(name):{"S":"x"}}});
            } else {
                rejected[&name] = json!({"S":"value"});
            }
            let error = call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":rejected}),
            )
            .await;
            assert_validation(&error, message);
            assert!(
                read(&store, &table, &json!({"pk":{"S":"bad"}}))
                    .await
                    .is_null()
            );
        }
    }
    store.finish().await;
}

/// check_batch_write_item_key_defects_message_diverges_from_put_item.py
#[tokio::test]
async fn given_wrong_list_or_missing_keys_when_put_and_batch_write_run_then_messages_differ_and_valid_writes_persist()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for (item, suffix) in [
        (
            json!({"pk":{"N":"1"}}),
            "Type mismatch for key pk expected: S actual: N",
        ),
        (
            json!({"pk":{"L":[{"S":"x"}]}}),
            "Type mismatch for key pk expected: S actual: L",
        ),
        (json!({"other":{"S":"x"}}), "Missing the key pk in the item"),
    ] {
        let put_error = call(&store, "PutItem", json!({"TableName":table,"Item":item})).await;
        assert_validation(
            &put_error,
            &format!("One or more parameter values were invalid: {suffix}"),
        );
        for request in [
            json!({"PutRequest":{"Item":item}}),
            json!({"DeleteRequest":{"Key":item}}),
        ] {
            let batch_error = call(
                &store,
                "BatchWriteItem",
                json!({"RequestItems":{(table.clone()):[request]}}),
            )
            .await;
            assert_validation(
                &batch_error,
                "The provided key element does not match the schema",
            );
            assert_ne!(batch_error.1["message"], put_error.1["message"]);
        }
    }
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true})
            )
            .await
        )["Count"],
        0
    );
    for (pk, note, batch) in [
        ("item-1", "good-put", false),
        ("item-2", "good-batch", true),
    ] {
        let item = json!({"pk":{"S":pk},"note":{"S":note}});
        if batch {
            assert_eq!(
                assert_ok(batch_put(&store, &table, std::slice::from_ref(&item)).await)
                    ["UnprocessedItems"],
                json!({})
            );
        } else {
            put(&store, &table, &item).await;
        }
        assert_eq!(read(&store, &table, &json!({"pk":{"S":pk}})).await, item);
    }
    store.finish().await;
}

/// check_batch_write_item_oversized_item_among_valid_batch_rejected_whole.py
#[tokio::test]
async fn given_24_valid_batch_siblings_when_one_item_exceeds_400kb_then_whole_batch_is_rejected_and_valid_subset_commits()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let valid: Vec<_> = (0..24)
        .map(|i| json!({"pk":{"S":format!("bw-mix-ok-{i:03}")},"data":{"S":"fine"}}))
        .collect();
    let oversized_pk = "bw-mix-oversized";
    let filler = LIMIT + 1 - 2 - oversized_pk.len() - 4;
    assert!(filler > 0);
    let mut mixed = valid.clone();
    mixed.push(json!({"pk":{"S":oversized_pk},"data":{"S":"x".repeat(filler)}}));
    assert_validation(&batch_put(&store, &table, &mixed).await, ITEM_TOO_LARGE);
    for item in &mixed {
        assert!(
            read(&store, &table, &json!({"pk":item["pk"]}))
                .await
                .is_null()
        );
    }
    assert_eq!(
        assert_ok(batch_put(&store, &table, &valid).await)["UnprocessedItems"],
        json!({})
    );
    for item in &valid {
        assert_eq!(read(&store, &table, &json!({"pk":item["pk"]})).await, *item);
    }
    store.finish().await;
}

/// check_batch_write_item_put_request_accepts_32_levels_rejects_33.py
/// check_batch_write_item_rejects_whole_call_for_one_oversized_nested_put.py
/// check_nesting_depth_limit_enforced_at_32_levels.py
#[tokio::test]
async fn given_map_and_list_documents_when_put_or_batch_crosses_32_levels_then_exact_error_preserves_siblings_and_32_levels_round_trip()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for batch in [false, true] {
        for list in [false, true] {
            let item = json!({"pk":{"S":"accepted"},"d":wrap_document(31,list)});
            if batch {
                assert_eq!(
                    assert_ok(batch_put(&store, &table, std::slice::from_ref(&item)).await)
                        ["UnprocessedItems"],
                    json!({})
                );
            } else {
                put(&store, &table, &item).await;
            }
            assert_eq!(
                read(&store, &table, &json!({"pk":{"S":"accepted"}})).await,
                item
            );
            let bad = json!({"pk":{"S":"bad"},"d":wrap_document(32,list)});
            let sibling = json!({"pk":{"S":"sibling"},"v":{"S":"fine"}});
            let error = if batch {
                batch_put(&store, &table, &[sibling, bad.clone()]).await
            } else {
                call(&store, "PutItem", json!({"TableName":table,"Item":bad})).await
            };
            assert_validation(
                &error,
                &if batch {
                    NESTING_TOO_DEEP.to_owned()
                } else {
                    format!("1 validation error detected: {NESTING_TOO_DEEP}")
                },
            );
            for pk in ["bad", "sibling"] {
                assert!(
                    read(&store, &table, &json!({"pk":{"S":pk}}))
                        .await
                        .is_null()
                );
            }
        }
    }
    store.finish().await;
}

/// check_batch_write_item_size_boundary_missing_table.py
#[tokio::test]
async fn given_exact_400kb_single_long_or_multiple_attributes_when_batch_names_missing_table_then_lookup_error_follows_size_admission()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let missing = unique_table_name().to_string();
    let long_names: Vec<_> = (0..3)
        .map(|i| {
            let prefix = format!("payload-attr-{i:02}-");
            format!("{}{}", prefix, "n".repeat(27 - prefix.len()))
        })
        .collect();
    for names in [
        vec!["data".to_owned()],
        vec![long_names[0].clone()],
        long_names,
    ] {
        assert!(names.iter().all(|n| n == "data" || n.len() == 27));
        let pk = "missing-shape";
        let payload = LIMIT - 2 - pk.len() - names.iter().map(String::len).sum::<usize>();
        assert!(payload >= names.len());
        let mut item = json!({"pk":{"S":pk}});
        for (i, name) in names.iter().enumerate() {
            item[name] =
                json!({"S":"x".repeat(payload/names.len()+if i==0 {payload%names.len()} else {0})});
        }
        assert_eq!(
            assert_ok(batch_put(&store, &table, std::slice::from_ref(&item)).await)
                ["UnprocessedItems"],
            json!({})
        );
        assert_eq!(read(&store, &table, &json!({"pk":{"S":pk}})).await, item);
        assert_service_error(
            &batch_put(&store, &missing, &[item]).await,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
    }
    assert_service_error(
        &call(&store, "DescribeTable", json!({"TableName":missing})).await,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Table: {missing} not found"),
    );
    store.finish().await;
}

/// check_item_size_400kb_limit.py
#[tokio::test]
async fn given_small_near_limit_items_when_put_runs_then_full_values_persist_and_400kb_attribute_is_rejected()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for (pk, size) in [("small", 2), ("near", 399 * 1024)] {
        let value = if pk == "small" {
            "ok".to_owned()
        } else {
            "n".repeat(size)
        };
        let item = json!({"pk":{"S":pk},"data":{"S":value}});
        put(&store, &table, &item).await;
        assert_eq!(read(&store, &table, &json!({"pk":{"S":pk}})).await, item);
    }
    let bad = json!({"pk":{"S":"big"},"data":{"S":"x".repeat(LIMIT)}});
    assert_validation(
        &call(&store, "PutItem", json!({"TableName":table,"Item":bad})).await,
        ITEM_TOO_LARGE,
    );
    assert!(
        read(&store, &table, &json!({"pk":{"S":"big"}}))
            .await
            .is_null()
    );
    store.finish().await;
}

/// check_number_byte_cost_exact_at_400kb_boundary_put_item_and_batch_write_item.py
/// check_number_byte_cost_trailing_zero_trim_depends_on_fraction_presence.py
/// check_number_byte_cost_zero_trim_and_mid_fraction_literals_at_409600_boundary.py
/// check_number_byte_cost_matches_documented_approximation.py
#[tokio::test]
async fn given_numeric_literals_when_put_and_batch_reach_exact_byte_cost_then_canonical_numbers_and_fillers_round_trip_and_one_more_byte_rejects()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let exponent_positive = format!("1{}", "0".repeat(125));
    let exponent_negative = format!("0.{}1", "0".repeat(99));
    let values = [
        ("0", "0", 1_usize),
        ("1", "1", 2),
        ("123", "123", 3),
        ("1234", "1234", 3),
        ("123456", "123456", 4),
        ("1.5", "1.5", 3),
        ("3.14159", "3.14159", 5),
        ("0.15", "0.15", 2),
        ("-42", "-42", 3),
        ("1E125", exponent_positive.as_str(), 2),
        ("1E-100", exponent_negative.as_str(), 2),
        (
            "12345678901234567890123456789012345678",
            "12345678901234567890123456789012345678",
            20,
        ),
        ("100", "100", 2),
        ("1010", "1010", 3),
        ("12", "12", 2),
        ("15", "15", 2),
        ("100.5", "100.5", 4),
        ("-0", "0", 1),
        ("0.0000001", "0.0000001", 2),
        ("0042", "42", 2),
        ("1.2", "1.2", 3),
        ("1.200", "1.2", 3),
        ("1.234", "1.234", 4),
        ("12345678901234567890", "12345678901234567890", 11),
    ];
    for batch in [false, true] {
        for (raw, canonical, cost) in values {
            if [
                "0",
                "1.5",
                "100.5",
                "3.14159",
                "-42",
                "12345678901234567890",
            ]
            .contains(&raw)
            {
                let digits = raw
                    .trim_start_matches('-')
                    .replace('.', "")
                    .trim_start_matches('0')
                    .len();
                let approximate = digits.div_ceil(2) + 1;
                assert!(cost.abs_diff(approximate) <= 1);
            }
            for over in [false, true] {
                let pk = if over { "over" } else { "at" };
                let filler = LIMIT + usize::from(over) - 2 - pk.len() - 1 - cost - 1;
                assert!(filler > 0);
                let item = json!({"pk":{"S":pk},"n":{"N":raw},"f":{"S":"x".repeat(filler)}});
                let reply = if batch {
                    batch_put(&store, &table, std::slice::from_ref(&item)).await
                } else {
                    call(&store, "PutItem", json!({"TableName":table,"Item":item})).await
                };
                if over {
                    assert_validation(&reply, ITEM_TOO_LARGE);
                    assert!(
                        read(&store, &table, &json!({"pk":{"S":pk}}))
                            .await
                            .is_null()
                    );
                } else {
                    let response = assert_ok(reply);
                    if batch {
                        assert_eq!(response["UnprocessedItems"], json!({}));
                    }
                    let mut expected = item.clone();
                    expected["n"] = json!({"N":canonical});
                    assert_eq!(
                        read(&store, &table, &json!({"pk":{"S":pk}})).await,
                        expected
                    );
                }
            }
        }
    }
    store.finish().await;
}

/// check_batch_write_item_two_number_attributes_byte_cost_sum_pinned_at_400kb_boundary.py
#[tokio::test]
async fn given_two_large_exponent_numbers_when_batch_crosses_combined_41_byte_cost_then_canonical_values_persist_or_whole_item_rejects()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let canonical = format!("{}{}", "9".repeat(38), "0".repeat(88));
    for over in [false, true] {
        let pk = if over { "over-limit" } else { "at-limit" };
        let filler = LIMIT + usize::from(over) - 2 - pk.len() - 2 - 20 - 2 - 21 - 1;
        assert!(filler > 0);
        let item = json!({"pk":{"S":pk},"n1":{"N":"9.9999999999999999999999999999999999999E+125"},"n2":{"N":"-9.9999999999999999999999999999999999999E+125"},"f":{"S":"x".repeat(filler)}});
        let reply = batch_put(&store, &table, std::slice::from_ref(&item)).await;
        if over {
            assert_validation(&reply, ITEM_TOO_LARGE);
            assert!(
                read(&store, &table, &json!({"pk":{"S":pk}}))
                    .await
                    .is_null()
            );
        } else {
            assert_eq!(assert_ok(reply)["UnprocessedItems"], json!({}));
            let mut expected = item;
            expected["n1"] = json!({"N":canonical});
            expected["n2"] = json!({"N":format!("-{canonical}")});
            assert_eq!(
                read(&store, &table, &json!({"pk":{"S":pk}})).await,
                expected
            );
        }
    }
    let control = json!({"pk":{"S":"ctrl"},"n1":{"N":"1"}});
    assert_ok(batch_put(&store, &table, std::slice::from_ref(&control)).await);
    assert_eq!(
        read(&store, &table, &json!({"pk":{"S":"ctrl"}})).await,
        control
    );
    store.finish().await;
}

/// check_put_and_delete_item_reject_return_values_all_new.py
/// check_validation_before_table_lookup_deleteitem_and_getitem_rejected.py
/// (capacity amount excluded)
#[tokio::test]
async fn given_invalid_return_modes_when_put_delete_or_missing_table_read_runs_then_validation_precedes_lookup_and_valid_modes_return_old_values()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"item"}});
    let original = json!({"pk":{"S":"item"},"body":{"S":"present"}});
    put(&store, &table, &original).await;
    let mode_message = "1 validation error detected: ReturnValues can only be ALL_OLD or NONE";
    for value in ["ALL_NEW", "UPDATED_OLD", "UPDATED_NEW"] {
        for operation in ["PutItem", "DeleteItem"] {
            let mut request = json!({"TableName":table,"ReturnValues":value});
            if operation == "PutItem" {
                request["Item"] = json!({"pk":{"S":"item"},"body":{"S":"rejected"}});
            } else {
                request["Key"] = key.clone();
            }
            assert_validation(&call(&store, operation, request).await, mode_message);
            assert_eq!(read(&store, &table, &key).await, original);
        }
    }
    let missing = unique_table_name().to_string();
    assert_validation(
        &call(
            &store,
            "DeleteItem",
            json!({"TableName":missing,"Key":key,"ReturnValues":"UPDATED_NEW"}),
        )
        .await,
        mode_message,
    );
    assert_validation(
        &call(
            &store,
            "GetItem",
            json!({"TableName":missing,"Key":key,"ReturnConsumedCapacity":"INVALID_VALUE"}),
        )
        .await,
        "1 validation error detected: Value 'INVALID_VALUE' at 'returnConsumedCapacity' failed to \
         satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
    );
    for (operation, field, value) in [
        ("DeleteItem", "ReturnValues", "ALL_OLD"),
        ("GetItem", "ReturnConsumedCapacity", "TOTAL"),
    ] {
        assert_service_error(
            &call(
                &store,
                operation,
                json!({"TableName":missing,"Key":key,(field):value}),
            )
            .await,
            "ResourceNotFoundException",
            "Requested resource not found",
        );
    }
    assert_eq!(assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":key,"ReturnConsumedCapacity":"TOTAL","ConsistentRead":true})).await)["Item"],original);
    let updated = json!({"pk":{"S":"item"},"body":{"S":"updated"}});
    assert_eq!(assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET body = :v","ExpressionAttributeValues":{":v":{"S":"updated"}},"ReturnValues":"ALL_NEW"})).await)["Attributes"],updated);
    let replaced = json!({"pk":{"S":"item"},"body":{"S":"replaced"}});
    assert_eq!(
        assert_ok(
            call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":replaced,"ReturnValues":"ALL_OLD"})
            )
            .await
        )["Attributes"],
        updated
    );
    assert_eq!(
        assert_ok(
            call(
                &store,
                "DeleteItem",
                json!({"TableName":table,"Key":key,"ReturnValues":"ALL_OLD"})
            )
            .await
        )["Attributes"],
        replaced
    );
    assert!(read(&store, &table, &key).await.is_null());
    store.finish().await;
}

/// check_update_item_if_not_exists_charge_only_refused_on_existing_target.py
#[tokio::test]
async fn given_existing_if_not_exists_target_when_oversized_fallback_is_unused_then_size_rejects_with_or_without_passing_condition()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"target"}});
    let original = json!({"pk":{"S":"target"},"bigattr":{"S":"orig"},"flag":{"BOOL":true}});
    put(&store, &table, &original).await;
    for condition in [true, false] {
        for large in [false, true] {
            let mut request = json!({"TableName":table,"Key":key,"UpdateExpression":"SET bigattr = if_not_exists(bigattr, :v)","ExpressionAttributeValues":{":v":{"S":if large {"x".repeat(409700)} else {"small".to_owned()}}}});
            if condition {
                request["ConditionExpression"] = json!("flag = :true");
                request["ExpressionAttributeValues"][":true"] = json!({"BOOL":true});
            }
            let reply = call(&store, "UpdateItem", request).await;
            if large {
                assert_validation(&reply, UPDATE_TOO_LARGE);
            } else {
                assert_ok(reply);
            }
            assert_eq!(read(&store, &table, &key).await, original);
        }
    }
    store.finish().await;
}

/// check_transact_write_items_put_string_set_with_zero_members_rejected.py
#[tokio::test]
async fn given_transaction_put_with_zero_member_string_set_when_valid_sibling_is_present_then_top_level_error_has_no_reasons_and_no_members_commit()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let control = json!({"pk":{"S":"control"},"tags":{"SS":[""]}});
    assert_ok(
        call(
            &store,
            "TransactWriteItems",
            json!({"TransactItems":[{"Put":{"TableName":table,"Item":control}}]}),
        )
        .await,
    );
    assert_eq!(
        read(&store, &table, &json!({"pk":{"S":"control"}})).await,
        control
    );
    let error=call(&store,"TransactWriteItems",json!({"TransactItems":[{"Put":{"TableName":table,"Item":{"pk":{"S":"sibling"},"v":{"S":"x"}}}},{"Put":{"TableName":table,"Item":{"pk":{"S":"bad"},"tags":{"SS":[]}}}}]})).await;
    assert_validation(
        &error,
        "One or more parameter values were invalid: An string set  may not be empty",
    );
    assert!(error.1.get("CancellationReasons").is_none());
    for pk in ["bad", "sibling"] {
        assert!(
            read(&store, &table, &json!({"pk":{"S":pk}}))
                .await
                .is_null()
        );
    }
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true})
            )
            .await
        )["Count"],
        1
    );
    store.finish().await;
}

/// check_deep_expression_attribute_value_in_condition_and_set_rejected_before_conditional_check.py
/// Supported expression requests from
/// check_nesting_depth_limit_applies_to_attribute_updates_and_condition_only_values.
/// py.
#[tokio::test]
async fn given_overdeep_expression_values_when_conditions_fail_or_values_are_unused_then_validation_precedes_condition_and_32_levels_work()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"target"}});
    let original = json!({"pk":{"S":"target"},"ctr":{"N":"1"},"v":{"S":"orig"}});
    put(&store, &table, &original).await;
    let deep = wrap_document(32, false);
    let requests = [
        (
            "PutItem",
            json!({"TableName":table,"Item":{"pk":{"S":"target"},"ctr":{"N":"2"}},"ConditionExpression":"attribute_not_exists(pk) OR ctr = :deep","ExpressionAttributeValues":{":deep":deep}}),
        ),
        (
            "UpdateItem",
            json!({"TableName":table,"Key":key,"UpdateExpression":"SET ctr = :deep","ConditionExpression":"ctr = :mismatch","ExpressionAttributeValues":{":deep":deep,":mismatch":{"N":"999"}}}),
        ),
        (
            "UpdateItem",
            json!({"TableName":table,"Key":key,"UpdateExpression":"SET deep = if_not_exists(deep, :d)","ExpressionAttributeValues":{":d":deep}}),
        ),
        (
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ConditionExpression":"attribute_exists(pk) OR :d = :d","ExpressionAttributeValues":{":d":deep}}),
        ),
        (
            "UpdateItem",
            json!({"TableName":table,"Key":key,"UpdateExpression":"SET v = :s","ConditionExpression":"attribute_exists(pk) OR :d = :d","ExpressionAttributeValues":{":s":{"S":"changed"},":d":deep}}),
        ),
    ];
    for (operation, request) in requests {
        assert_validation(
            &call(&store, operation, request).await,
            &format!("1 validation error detected: {NESTING_TOO_DEEP}"),
        );
        assert_eq!(read(&store, &table, &key).await, original);
    }
    let shallow = wrap_document(31, false);
    let control_key = json!({"pk":{"S":"at-limit"}});
    let mut expected = json!({"pk":{"S":"at-limit"},"v":{"S":"ok"}});
    assert_ok(call(&store,"PutItem",json!({"TableName":table,"Item":expected,"ConditionExpression":"attribute_not_exists(pk) OR :d = :d","ExpressionAttributeValues":{":d":shallow}})).await);
    assert_eq!(read(&store, &table, &control_key).await, expected);
    expected["deep"] = shallow.clone();
    put(&store, &table, &expected).await;
    assert_ok(
        update(
            &store,
            &table,
            &control_key,
            "SET deep2 = if_not_exists(deep2, :d)",
            &json!({":d":shallow}),
        )
        .await,
    );
    expected["deep2"] = shallow.clone();
    assert_eq!(read(&store, &table, &control_key).await, expected);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":control_key,"UpdateExpression":"SET v = :s","ConditionExpression":"attribute_exists(pk) OR :d = :d","ExpressionAttributeValues":{":s":{"S":"changed"},":d":shallow}})).await);
    expected["v"] = json!({"S":"changed"});
    assert_eq!(read(&store, &table, &control_key).await, expected);
    assert_ok(call(&store,"DeleteItem",json!({"TableName":table,"Key":control_key,"ConditionExpression":"attribute_exists(pk) OR :d = :d","ExpressionAttributeValues":{":d":shallow}})).await);
    assert!(read(&store, &table, &control_key).await.is_null());
    store.finish().await;
}

/// check_transact_write_items_nesting_violation_is_top_level_validation_not_cancellation.py
/// Supported transaction and number-set assertions from
/// check_nesting_depth_limit_covers_transact_condition_check_and_legacy_expected_values.
/// py.
#[tokio::test]
async fn given_overdeep_transaction_put_update_or_condition_check_when_valid_sibling_exists_then_top_level_error_rolls_back_all_members()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"update-target"}});
    let original = json!({"pk":{"S":"update-target"},"ctr":{"N":"1"}});
    put(&store, &table, &original).await;
    let deep = wrap_document(32, false);
    let requests = [
        json!([{"Put":{"TableName":table,"Item":{"pk":{"S":"bad"},"v":deep}}},{"Update":{"TableName":table,"Key":key,"UpdateExpression":"SET ctr = :two","ExpressionAttributeValues":{":two":{"N":"2"}}}}]),
        json!([{"Put":{"TableName":table,"Item":{"pk":{"S":"sibling"},"v":{"S":"fine"}}}},{"Update":{"TableName":table,"Key":key,"UpdateExpression":"SET v = :deep","ExpressionAttributeValues":{":deep":deep}}}]),
        json!([{"ConditionCheck":{"TableName":table,"Key":key,"ConditionExpression":"attribute_exists(pk) OR :d = :d","ExpressionAttributeValues":{":d":deep}}},{"Put":{"TableName":table,"Item":{"pk":{"S":"marker"}}}}]),
    ];
    for items in requests {
        let error = call(&store, "TransactWriteItems", json!({"TransactItems":items})).await;
        assert_validation(&error, NESTING_TOO_DEEP);
        assert!(error.1.get("CancellationReasons").is_none());
        assert_eq!(read(&store, &table, &key).await, original);
        for pk in ["bad", "sibling", "marker"] {
            assert!(
                read(&store, &table, &json!({"pk":{"S":pk}}))
                    .await
                    .is_null()
            );
        }
    }
    let mut doc = json!({"NS":["1","2"]});
    for _ in 0..31 {
        doc = json!({"M":{"a":doc}});
    }
    let mut item = json!({"pk":{"S":"ns"},"doc":doc});
    put(&store, &table, &item).await;
    let mut got = read(&store, &table, &json!({"pk":{"S":"ns"}})).await;
    normalize_attribute_sets(&mut got);
    normalize_attribute_sets(&mut item);
    assert_eq!(got, item);
    store.finish().await;
}

/// check_delete_item_condition_expression_invalid_attribute_name_rejected.py
#[tokio::test]
async fn given_undeclared_delete_condition_alias_when_delete_runs_then_exact_error_preserves_item_and_declared_alias_deletes()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"item-1"}});
    let item = json!({"pk":{"S":"item-1"},"status":{"S":"active"}});
    put(&store, &table, &item).await;
    assert_validation(&call(&store,"DeleteItem",json!({"TableName":table,"Key":key,"ConditionExpression":"#missing = :v","ExpressionAttributeNames":{"#other":"status"},"ExpressionAttributeValues":{":v":{"S":"active"}}})).await,"1 validation error detected: Invalid ConditionExpression: An expression attribute name used in the document path is not defined; attribute name: #missing");
    assert_eq!(read(&store, &table, &key).await, item);
    assert_ok(call(&store,"DeleteItem",json!({"TableName":table,"Key":key,"ConditionExpression":"#s = :v","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":v":{"S":"active"}}})).await);
    assert!(read(&store, &table, &key).await.is_null());
    store.finish().await;
}

/// check_put_item_nested_map_set_and_number_list_contents_count_toward_item_size_limit.py
#[tokio::test]
async fn given_nested_maps_sets_and_number_lists_when_content_exceeds_400kb_then_size_error_leaves_no_item_and_smaller_content_round_trips()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    for kind in 0..3 {
        for over in [false, true] {
            let pk = if over { "over" } else { "ok" };
            let data = match kind {
                0 => {
                    let entries: serde_json::Map<String, Value> = (0..if over { 250 } else { 10 })
                        .map(|i| (format!("k{i}"), json!({"M":{"v":{"S":"x".repeat(2000)}}})))
                        .collect();
                    json!({"M":entries})
                }
                1 => {
                    json!({"SS":(0..if over {100} else {10}).map(|i|format!("{i:04}{}","s".repeat(4196))).collect::<Vec<_>>()})
                }
                _ => json!({"L":vec![json!({"N":"9".repeat(38)});if over {21000} else {15000}]}),
            };
            let mut expected = json!({"pk":{"S":pk},"data":data});
            let reply = call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":expected}),
            )
            .await;
            if over {
                assert_validation(&reply, ITEM_TOO_LARGE);
                assert!(
                    read(&store, &table, &json!({"pk":{"S":pk}}))
                        .await
                        .is_null()
                );
            } else {
                assert_ok(reply);
                let mut got = read(&store, &table, &json!({"pk":{"S":pk}})).await;
                normalize_attribute_sets(&mut got);
                normalize_attribute_sets(&mut expected);
                assert_eq!(got, expected);
            }
        }
    }
    store.finish().await;
}

/// check_query_filter_attribute_type_with_an_unknown_type_name_rejected.py
#[tokio::test]
async fn given_unknown_or_lowercase_attribute_type_when_query_runs_then_error_names_exact_type_set_and_numeric_control_returns_item()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", true).await;
    let item = json!({"pk":{"S":"p1"},"sk":{"S":"a"},"attr":{"N":"1"}});
    put(&store, &table, &item).await;
    for name in ["XX", "n", "N"] {
        let reply=call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :p","FilterExpression":"attribute_type(#a, :t)","ExpressionAttributeNames":{"#a":"attr"},"ExpressionAttributeValues":{":p":{"S":"p1"},":t":{"S":name}},"ConsistentRead":true})).await;
        if name == "N" {
            let response = assert_ok(reply);
            assert_eq!(response["Count"], 1);
            assert_eq!(response["Items"], json!([item]));
        } else {
            assert_eq!(reply.0, 400);
            assert!(
                reply.1["__type"]
                    .as_str()
                    .unwrap()
                    .ends_with("#ValidationException")
            );
            let message = reply.1["message"]
                .as_str()
                .or_else(|| reply.1["Message"].as_str())
                .unwrap();
            let head = format!(
                "Invalid FilterExpression: Invalid attribute type name found; type: {name}, valid \
                 types: {{"
            );
            let types = message
                .strip_prefix(&head)
                .unwrap()
                .strip_suffix('}')
                .unwrap();
            let mut actual: Vec<_> = types.split(',').collect();
            actual.sort();
            let mut expected = vec!["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"];
            expected.sort();
            assert_eq!(actual, expected);
        }
    }
    store.finish().await;
}

/// check_scan_filter_ordering_comparators_reject_list_and_map_operands.py
#[tokio::test]
async fn given_list_and_map_operands_when_scan_uses_ordering_then_exact_type_errors_preserve_equality_result()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let list = json!({"L":[{"S":"x"}]});
    let map = json!({"M":{"a":{"S":"1"}}});
    put(&store, &table, &json!({"pk":{"S":"item-l"},"val":list})).await;
    put(&store, &table, &json!({"pk":{"S":"item-m"},"val":map})).await;
    for phase in 0..2 {
        assert_eq!(assert_ok(call(&store,"Scan",json!({"TableName":table,"FilterExpression":"val = :v","ExpressionAttributeValues":{":v":list},"ConsistentRead":true,"Select":"COUNT"})).await)["Count"],1);
        if phase == 0 {
            for (operator, value, kind) in [
                ("<", &list, "L"),
                ("<=", &list, "L"),
                (">", &list, "L"),
                (">=", &list, "L"),
                (">", &map, "M"),
            ] {
                assert_validation(&call(&store,"Scan",json!({"TableName":table,"FilterExpression":format!("val {operator} :v"),"ExpressionAttributeValues":{":v":value},"ConsistentRead":true})).await,&format!("Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: {operator}, operand type: {kind}"));
            }
        }
    }
    store.finish().await;
}

/// check_ddb_gsi_create_table_with_an_undeclared_index_key_rejected.py
#[tokio::test]
async fn given_six_indexes_with_undeclared_shared_key_when_create_runs_then_exact_first_index_error_leaves_no_table_and_full_declaration_succeeds()
 {
    use crate::aws_behavioral_index_estate_tests::task_estate;
    let store = TestStore::new().await;
    let estate = task_estate();
    let name = unique_table_name().to_string();
    let mut request = estate["create"].clone();
    request["TableName"] = json!(name);
    request["AttributeDefinitions"]
        .as_array_mut()
        .unwrap()
        .retain(|attribute| attribute["AttributeName"] != "TaskStatus");
    assert_validation(
        &call(&store, "CreateTable", request.clone()).await,
        "One or more parameter values were invalid: Some index key attributes are not defined in \
         AttributeDefinitions. Keys: [TaskStatus, CreationTime], AttributeDefinitions: \
         [CreationTime, AssignedTo, ContentId, TaskId, Priority]",
    );
    assert_service_error(
        &call(&store, "DescribeTable", json!({"TableName":name})).await,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Table: {name} not found"),
    );
    request["AttributeDefinitions"] = estate["create"]["AttributeDefinitions"].clone();
    assert_ok(call(&store, "CreateTable", request).await);
    let indexes = assert_ok(call(&store, "DescribeTable", json!({"TableName":name})).await)
        ["Table"]["GlobalSecondaryIndexes"]
        .clone();
    let mut actual: Vec<_> = indexes
        .as_array()
        .unwrap()
        .iter()
        .map(|index| index["IndexName"].as_str().unwrap())
        .collect();
    actual.sort();
    let mut expected = vec![
        "TaskStatus_CreationTime",
        "TaskId",
        "CreationTime",
        "ContentIdOnly",
        "AssignedTo_TaskStatus",
        "Priority_CreationTime",
    ];
    expected.sort();
    assert_eq!(actual, expected);
    for (index_name, role) in [
        ("TaskStatus_CreationTime", "HASH"),
        ("AssignedTo_TaskStatus", "RANGE"),
    ] {
        let index = indexes
            .as_array()
            .unwrap()
            .iter()
            .find(|index| index["IndexName"] == index_name)
            .unwrap();
        let keys: Vec<_> = index["KeySchema"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|key| key["KeyType"] == role)
            .map(|key| key["AttributeName"].as_str().unwrap())
            .collect();
        assert_eq!(keys, vec!["TaskStatus"]);
    }
    store.finish().await;
}

/// check_ddb_ss_all_projected_attributes_on_a_base_table_scan_rejected.py
#[tokio::test]
async fn given_include_projection_with_five_users_when_scan_selects_all_projected_then_base_rejects_and_index_returns_exact_four_attributes()
 {
    let store = TestStore::new().await;
    let name = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":name,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"N"},{"AttributeName":"category","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"category-index","KeySchema":[{"AttributeName":"category","KeyType":"HASH"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["status"]}}]})).await);
    let rows = [
        (
            "user-001",
            "1700000000",
            "active",
            "premium",
            "95",
            "John Doe",
            "john@example.com",
        ),
        (
            "user-002",
            "1700000001",
            "inactive",
            "basic",
            "67",
            "Jane Smith",
            "jane@example.com",
        ),
        (
            "user-003",
            "1700000002",
            "pending",
            "standard",
            "78",
            "Bob Wilson",
            "bob@example.com",
        ),
        (
            "user-004",
            "1700000003",
            "suspended",
            "basic",
            "45",
            "Alice Brown",
            "alice@example.com",
        ),
        (
            "user-005",
            "1700000004",
            "active",
            "premium",
            "92",
            "Charlie Davis",
            "charlie@example.com",
        ),
    ];
    let items:Vec<_>=rows.iter().map(|(id,timestamp,status,category,score,display,email)|json!({"id":{"S":id},"timestamp":{"N":timestamp},"status":{"S":status},"category":{"S":category},"score":{"N":score},"name":{"S":display},"email":{"S":email}})).collect();
    assert_eq!(
        assert_ok(batch_put(&store, &name, &items).await)["UnprocessedItems"],
        json!({})
    );
    assert_validation(
        &call(
            &store,
            "Scan",
            json!({"TableName":name,"Select":"ALL_PROJECTED_ATTRIBUTES"}),
        )
        .await,
        "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying \
         using an IndexName",
    );
    let base = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":name,"Select":"ALL_ATTRIBUTES","ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(base["Items"].as_array().unwrap().len(), 5);
    assert!(
        base["Items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item.as_object().unwrap().len() == 7)
    );
    let mut observed = None;
    for _ in 0..200 {
        let response=assert_ok(call(&store,"Scan",json!({"TableName":name,"IndexName":"category-index","Select":"ALL_PROJECTED_ATTRIBUTES"})).await);
        if response["Items"].as_array().unwrap().len() == 5 {
            observed = Some(response);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let observed = observed.expect("five seeded users become visible through the index");
    let mut expected:Vec<_>=items.iter().map(|item|json!({"id":item["id"],"timestamp":item["timestamp"],"category":item["category"],"status":item["status"]})).collect();
    let mut actual = observed["Items"].as_array().unwrap().clone();
    expected.sort_by_key(|item| item["id"]["S"].as_str().unwrap().to_owned());
    actual.sort_by_key(|item| item["id"]["S"].as_str().unwrap().to_owned());
    assert_eq!(actual, expected);
    store.finish().await;
}

/// check_ddb_update_guarded_remove_on_a_missing_record_rejected_without_creating_it.py
#[tokio::test]
async fn given_guarded_remove_when_target_is_missing_then_no_phantom_is_created_and_existing_or_newly_inserted_records_return_removed_values()
 {
    let store = TestStore::new().await;
    let table = table(&store, "id", false).await;
    let seed = [
        json!({"id":{"S":"PROD-EC2-015"},"name":{"S":"orders-api"},"environment":{"S":"production"},"created_by":{"S":"platform"},"ec2_instance_id":{"S":"i-0aaa1"},"ec2_instance_type":{"S":"m5.large"}}),
        json!({"id":{"S":"PROD-EC2-027"},"name":{"S":"billing-worker"},"environment":{"S":"staging"},"created_by":{"S":"platform"},"ec2_instance_id":{"S":"i-0bbb2"},"ec2_instance_type":{"S":"c5.xlarge"}}),
        json!({"id":{"S":"PROD-LAMBDA-002"},"name":{"S":"thumbnailer"},"environment":{"S":"production"},"created_by":{"S":"media"}}),
    ];
    for item in &seed {
        put(&store, &table, item).await;
    }
    for (id, expected) in [
        (
            "PROD-EC2-015",
            Some(json!({"ec2_instance_id":{"S":"i-0aaa1"},"ec2_instance_type":{"S":"m5.large"}})),
        ),
        ("PROD-EC2-099", None),
        ("PROD-LAMBDA-002", Some(Value::Null)),
    ] {
        let key = json!({"id":{"S":id}});
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE ec2_instance_id, ec2_instance_type","ConditionExpression":"attribute_exists(id)","ReturnValues":"UPDATED_OLD"})).await;
        if let Some(expected) = expected {
            let response = assert_ok(reply);
            if expected.is_null() {
                assert!(response.get("Attributes").is_none());
                assert_eq!(read(&store, &table, &key).await, seed[2]);
            } else {
                assert_eq!(response["Attributes"], expected);
            }
        } else {
            assert_service_error(
                &reply,
                "ConditionalCheckFailedException",
                "The conditional request failed",
            );
            assert!(read(&store, &table, &key).await.is_null());
        }
    }
    let response = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    let mut ids: Vec<_> = response["Items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"]["S"].as_str().unwrap())
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["PROD-EC2-015", "PROD-EC2-027", "PROD-LAMBDA-002"]);
    put(&store,&table,&json!({"id":{"S":"PROD-EC2-099"},"name":{"S":"late-joiner"},"ec2_instance_id":{"S":"i-0ddd4"},"ec2_instance_type":{"S":"t3.small"}})).await;
    let key = json!({"id":{"S":"PROD-EC2-099"}});
    assert_eq!(assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE ec2_instance_id, ec2_instance_type","ConditionExpression":"attribute_exists(id)","ReturnValues":"UPDATED_OLD"})).await)["Attributes"],json!({"ec2_instance_id":{"S":"i-0ddd4"},"ec2_instance_type":{"S":"t3.small"}}));
    assert_eq!(
        read(&store, &table, &key).await,
        json!({"id":{"S":"PROD-EC2-099"},"name":{"S":"late-joiner"}})
    );
    store.finish().await;
}

/// check_ddb_wf_batch_write_item_missing_the_sort_key_rejected_whole.py
#[tokio::test]
async fn given_composite_batch_with_missing_sort_key_when_batch_runs_then_all_siblings_stay_absent_and_restored_batch_round_trips()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let control = json!({"id":{"S":"ctl-000"},"timestamp":{"S":"2024-01-15T09:00:00Z"},"workflowId":{"S":"wf-control"},"status":{"S":"completed"}});
    assert_eq!(
        assert_ok(batch_put(&store, &table, std::slice::from_ref(&control)).await)
            ["UnprocessedItems"],
        json!({})
    );
    let items:Vec<_>=[("web-001","2024-01-15T10:00:00Z","wf-alpha","completed"),("web-002","2024-01-15T11:30:00Z","wf-beta","processing"),("web-003","2024-01-15T12:45:00Z","wf-alpha","completed")].iter().map(|(id,timestamp,workflow,status)|json!({"id":{"S":id},"timestamp":{"S":timestamp},"workflowId":{"S":workflow},"status":{"S":status}})).collect();
    let mut malformed = items.clone();
    malformed[1].as_object_mut().unwrap().remove("timestamp");
    assert_validation(
        &batch_put(&store, &table, &malformed).await,
        "The provided key element does not match the schema",
    );
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true})
            )
            .await
        )["Items"],
        json!([control])
    );
    assert_eq!(
        assert_ok(batch_put(&store, &table, &items).await)["UnprocessedItems"],
        json!({})
    );
    for item in items {
        assert_eq!(
            read(
                &store,
                &table,
                &json!({"id":item["id"],"timestamp":item["timestamp"]})
            )
            .await,
            item
        );
    }
    store.finish().await;
}

/// Measures public UpdateItem admission and repeats the adjacent
/// accepted/refused pair. Each attempt restores the complete authored base, so
/// failed requests cannot hide partial writes.
async fn measure_update_limit(
    store: &TestStore,
    table: &str,
    base: &Value,
    expression: &str,
    extra: &Value,
    names: &Value,
) -> usize {
    let key = json!({"pk":{"S":"00000001"}});
    let mut original = key.clone();
    original
        .as_object_mut()
        .unwrap()
        .extend(base.as_object().unwrap().clone());
    let mut low = 0;
    let mut high = 410 * 1024;
    while high - low > 1 {
        let length = (low + high) / 2;
        put(store, table, &original).await;
        let mut values = extra.clone();
        values[":v"] = json!({"S":"x".repeat(length)});
        let mut request = json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":values});
        if !names.as_object().unwrap().is_empty() {
            request["ExpressionAttributeNames"] = names.clone();
        }
        let reply = call(store, "UpdateItem", request).await;
        if reply.0 == 200 {
            low = length;
        } else {
            assert_validation(&reply, UPDATE_TOO_LARGE);
            assert_eq!(read(store, table, &key).await, original);
            high = length;
        }
    }
    assert_eq!(high, low + 1);
    for length in [low, high] {
        put(store, table, &original).await;
        let mut values = extra.clone();
        values[":v"] = json!({"S":"x".repeat(length)});
        let mut request = json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":values});
        if !names.as_object().unwrap().is_empty() {
            request["ExpressionAttributeNames"] = names.clone();
        }
        let reply = call(store, "UpdateItem", request).await;
        if length == low {
            assert_ok(reply);
            assert_eq!(read(store, table, &key).await["v"], values[":v"]);
        } else {
            assert_validation(&reply, UPDATE_TOO_LARGE);
            assert_eq!(read(store, table, &key).await, original);
        }
    }
    low
}

/// check_update_item_arithmetic_clause_overhead_ignores_operand_name_length_and_alias.py
#[tokio::test]
async fn given_short_long_and_aliased_arithmetic_operands_when_update_boundary_is_measured_then_operand_spelling_does_not_change_clause_charge()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let mut overheads = Vec::new();
    for length in [10, 25] {
        let p = "p".repeat(length);
        let q = "q".repeat(length);
        let base = json!({"g":{"N":"0"},(p.clone()):{"N":"0"},(q.clone()):{"N":"0"}});
        let plain =
            measure_update_limit(&store, &table, &base, "SET v = :v", &json!({}), &json!({})).await;
        let direct = measure_update_limit(
            &store,
            &table,
            &base,
            &format!("SET v = :v, g = {p} + {q}"),
            &json!({}),
            &json!({}),
        )
        .await;
        overheads.push(plain - direct);
        for (p_alias, q_alias) in [
            ("#p", "#q"),
            ("#reallylongaliastoken1", "#reallylongaliastoken2"),
        ] {
            let aliased = measure_update_limit(
                &store,
                &table,
                &base,
                &format!("SET v = :v, g = {p_alias} + {q_alias}"),
                &json!({}),
                &json!({(p_alias):p,(q_alias):q}),
            )
            .await;
            assert_eq!(direct, aliased);
        }
    }
    assert_eq!(overheads[0], overheads[1]);
    store.finish().await;
}

/// check_update_item_clause_overhead_ignores_operand_value_and_removed_members.
/// py
#[tokio::test]
async fn given_delete_members_and_path_values_of_different_sizes_when_update_boundary_is_measured_then_clause_charges_are_equal_and_delete_removes_attribute()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let mut overheads = Vec::new();
    let plain = measure_update_limit(
        &store,
        &table,
        &json!({}),
        "SET v = :v",
        &json!({}),
        &json!({}),
    )
    .await;
    for members in [
        vec!["a".to_owned()],
        vec!["x".repeat(200)],
        vec!["a".to_owned(), "z".to_owned()],
    ] {
        let limit = measure_update_limit(
            &store,
            &table,
            &json!({"s":{"SS":members}}),
            "SET v = :v DELETE s :op",
            &json!({":op":{"SS":members}}),
            &json!({}),
        )
        .await;
        overheads.push(plain - limit);
        let key = json!({"pk":{"S":"00000001"}});
        put(
            &store,
            &table,
            &json!({"pk":{"S":"00000001"},"s":{"SS":members}}),
        )
        .await;
        assert_ok(
            update(
                &store,
                &table,
                &key,
                "SET v = :v DELETE s :op",
                &json!({":v":{"S":"x".repeat(limit)},":op":{"SS":members}}),
            )
            .await,
        );
        let item = read(&store, &table, &key).await;
        assert!(item.get("s").is_none());
        assert_eq!(item["v"]["S"].as_str().unwrap().len(), limit);
    }
    assert!(overheads.iter().all(|value| *value == overheads[0]));
    let mut path_overheads = Vec::new();
    for value in [
        json!({"S":"x".repeat(50)}),
        json!({"S":"x".repeat(300)}),
        json!({"B":"eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXl5eXk="}),
    ] {
        let reference = measure_update_limit(
            &store,
            &table,
            &json!({"b":value,"c":value}),
            "SET v = :v",
            &json!({}),
            &json!({}),
        )
        .await;
        let copy = measure_update_limit(
            &store,
            &table,
            &json!({"b":value}),
            "SET v = :v, c = b",
            &json!({}),
            &json!({}),
        )
        .await;
        path_overheads.push(reference - copy);
    }
    assert!(
        path_overheads
            .iter()
            .all(|value| *value == path_overheads[0])
    );
    store.finish().await;
}

/// Independent plain-table controls from the two ALL-projected-LSI size bodies.
#[tokio::test]
async fn given_plain_composite_table_when_390kb_put_or_update_runs_then_exact_authored_payload_round_trips()
 {
    let store = TestStore::new().await;
    let name = unique_table_name().to_string();
    assert_ok(call(&store,"CreateTable",json!({"TableName":name,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let filler = 390000 - 2 - "put-plain".len() - 2 - 1 - 2 - 3 - 4;
    assert!(filler > 0);
    let item = json!({"pk":{"S":"put-plain"},"sk":{"N":"1"},"li":{"S":"idx"},"data":{"S":"x".repeat(filler)}});
    put(&store, &name, &item).await;
    assert_eq!(
        read(
            &store,
            &name,
            &json!({"pk":{"S":"put-plain"},"sk":{"N":"1"}})
        )
        .await,
        item
    );
    let key = json!({"pk":{"S":"upd-plain"},"sk":{"N":"1"}});
    put(&store, &name, &key).await;
    assert_ok(call(&store,"UpdateItem",json!({"TableName":name,"Key":key,"UpdateExpression":"SET #d = :v","ExpressionAttributeNames":{"#d":"data"},"ExpressionAttributeValues":{":v":{"S":"y".repeat(389800)}}})).await);
    assert_eq!(
        read(&store, &name, &key).await["data"],
        json!({"S":"y".repeat(389800)})
    );
    store.finish().await;
}

/// check_nesting_depth_limit_enforced_at_32_levels.py preserves the authored
/// map-key spelling.
#[tokio::test]
async fn given_31_map_wrappers_named_k_when_put_reads_or_rejects_next_level_then_every_authored_wrapper_and_leaf_are_preserved()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let mut value = json!({"S":"leaf"});
    for _ in 0..31 {
        value = json!({"M":{"k":value}});
    }
    let item = json!({"pk":{"S":"deepest"},"v":value});
    put(&store, &table, &item).await;
    assert_eq!(
        read(&store, &table, &json!({"pk":{"S":"deepest"}})).await,
        item
    );
    value = json!({"M":{"k":value}});
    assert_validation(
        &call(
            &store,
            "PutItem",
            json!({"TableName":table,"Item":{"pk":{"S":"too-deep"},"v":value}}),
        )
        .await,
        &format!("1 validation error detected: {NESTING_TOO_DEEP}"),
    );
    assert!(
        read(&store, &table, &json!({"pk":{"S":"too-deep"}}))
            .await
            .is_null()
    );
    assert_validation(
        &call(
            &store,
            "PutItem",
            json!({"TableName":table,"Item":{"pk":{"S":"deep-list"},"v":wrap_document(32,true)}}),
        )
        .await,
        &format!("1 validation error detected: {NESTING_TOO_DEEP}"),
    );
    store.finish().await;
}

/// Independent unsegmented controls from
/// check_ddb_wf_scan_segment_without_total_segments_rejected.py.
#[tokio::test]
async fn given_three_authored_workflows_when_unsegmented_index_scan_runs_then_every_id_remains_visible()
 {
    use crate::aws_behavioral_index_estate_tests::{create_estate, index_page, workflow_estate};
    let store = TestStore::new().await;
    let estate = workflow_estate();
    let table = create_estate(&store, &estate).await;
    let expected = vec!["web-001", "web-002", "web-003"];
    for _ in 0..2 {
        let page = index_page(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":"WorkflowIndex"}),
            3,
        )
        .await;
        let mut ids: Vec<_> = page["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"]["S"].as_str().unwrap())
            .collect();
        ids.sort();
        assert_eq!(ids, expected);
    }
    store.finish().await;
}

/// Independent seeding and unsegmented control from
/// check_scan_exclusive_start_key_from_another_segment_rejected.py.
#[tokio::test]
async fn given_60_authored_keys_when_seeded_in_batches_then_no_items_are_unprocessed_and_unsegmented_scan_counts_all()
 {
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let items: Vec<_> = (0..60)
        .map(|i| json!({"pk":{"S":format!("item-{i:03}")}}))
        .collect();
    for batch in items.chunks(25) {
        assert_eq!(
            assert_ok(batch_put(&store, &table, batch).await)["UnprocessedItems"],
            json!({})
        );
    }
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true})
            )
            .await
        )["Count"],
        60
    );
    store.finish().await;
}

#[tokio::test]
async fn given_list_and_set_update_shapes_when_item_reaches_limit_then_only_the_final_size_applies()
{
    let store = TestStore::new().await;
    let table = table(&store, "pk", false).await;
    let key = json!({"pk":{"S":"00000001"}});
    let key_bytes = "pk".len() + "00000001".len();
    let set = |length: usize| json!({"SS":["x".repeat(length)]});
    let list = |length: usize| json!({"L":[{"S":"x".repeat(length)}]});
    // A one-member list costs its 3-byte overhead and 1 byte for the member.
    for (base, expression, value, attribute, largest) in [
        (
            json!({}),
            "SET v = :v",
            &set as &dyn Fn(usize) -> Value,
            "v",
            LIMIT - key_bytes - 1,
        ),
        (
            json!({}),
            "SET v = :v",
            &list,
            "v",
            LIMIT - key_bytes - 1 - 4,
        ),
        (
            json!({"l":{"L":[]}}),
            "SET l = list_append(l, :v)",
            &list,
            "l",
            LIMIT - key_bytes - 1 - 4,
        ),
    ] {
        let mut original = key.clone();
        original
            .as_object_mut()
            .unwrap()
            .extend(base.as_object().unwrap().clone());
        put(&store, &table, &original).await;
        let values = json!({":v": value(largest + 1)});
        let error = update(&store, &table, &key, expression, &values).await;
        assert_validation(&error, UPDATE_TOO_LARGE);
        assert_eq!(read(&store, &table, &key).await, original);
        let values = json!({":v": value(largest)});
        assert_ok(update(&store, &table, &key, expression, &values).await);
        assert_eq!(read(&store, &table, &key).await[attribute], values[":v"]);
    }
    store.finish().await;
}
