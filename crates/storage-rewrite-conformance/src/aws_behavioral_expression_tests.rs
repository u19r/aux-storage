//! Source-composed DynamoDB condition controls, including final reads.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{
        assert_condition_failed, assert_ok, assert_validation, call, get, pk_sk_table, pk_table,
        put,
    },
    test_support::TestStore,
};

fn parse_json(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn expression_maps(condition: &str, names: &Value, values: &Value) -> Value {
    let tokens: Vec<_> = condition
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '#' && c != ':' && c != '_')
        .collect();
    let mut result = json!({});
    for (field, entries) in [
        ("ExpressionAttributeNames", names),
        ("ExpressionAttributeValues", values),
    ] {
        let selected: serde_json::Map<String, Value> = entries
            .as_object()
            .unwrap()
            .iter()
            .filter(|(key, _)| tokens.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        if !selected.is_empty() {
            result[field] = Value::Object(selected);
        }
    }
    result
}

/// check_condition_nested_document_paths_that_hold_apply_the_write.py,
/// including final DeleteItem.
#[tokio::test]
async fn given_nested_paths_when_conditions_hold_then_updates_and_composed_delete_persist() {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let key = json!({"pk":{"S":"nested"},"sk":{"S":"item"}});
    let mut original = parse_json(
        r##"{"m":{"M":{"k":{"S":"inner"},"n":{"L":[{"N":"10"},{"S":"b"}]},"mm":{"M":{"k":{"S":"deep"}}}}},"l":{"L":[{"M":{"k":{"S":"first"}}},{"S":"s"}]},"t":{"M":{"M":{"S":"tm"},"L":{"S":"tl"},"S":{"S":"ts"},"0":{"S":"t0"}}},"g":{"L":[{"S":"g0"},{"S":"g1"},{"L":[{"S":"g20"},{"S":"g21"}]}]}}"##,
    );
    original
        .as_object_mut()
        .unwrap()
        .extend(key.as_object().unwrap().clone());
    let names = parse_json(
        r##"{"#m":"m","#k":"k","#n":"n","#mm":"mm","#l":"l","#z":"z","#u":"u","#t":"t","#M":"M","#L":"L","#S":"S","#zero":"0","#g":"g"}"##,
    );
    let values = parse_json(
        r##"{":inner":{"S":"inner"},":deep":{"S":"deep"},":first":{"S":"first"},":b":{"S":"b"},":in":{"S":"in"},":ner":{"S":"ner"},":S":{"S":"S"},":M":{"S":"M"},":s":{"S":"s"},":tm":{"S":"tm"},":tl":{"S":"tl"},":ts":{"S":"ts"},":t0":{"S":"t0"},":g21":{"S":"g21"}}"##,
    );
    let conditions = parse_json(
        r##"["attribute_exists(#m.#k)","attribute_not_exists(#m.#z)","#m.#k = :inner","begins_with(#m.#k, :in)","contains(#m.#k, :ner)","attribute_type(#m.#k, :S)","attribute_type(#m.#mm, :M)","#m.#mm.#k = :deep","#l[0].#k = :first","#m.#n[1] = :b","#l[1] = :s","attribute_exists(#m.#k) AND #m.#mm.#k = :deep AND #l[0].#k = :first","NOT attribute_exists(#m.#mm.#z)","#t.#M = :tm","#t.#L = :tl","#t.#S = :ts","#t.#zero = :t0","#g[2][1] = :g21"]"##,
    );
    assert_ok(put(&store, &table, original.clone()).await);
    for (index, condition) in conditions.as_array().unwrap().iter().enumerate() {
        let condition = condition.as_str().unwrap();
        let mut request = expression_maps(&format!("SET #u = :x {condition}"), &names, &values);
        request["ExpressionAttributeNames"]["#u"] = json!("u");
        request["ExpressionAttributeValues"][":x"] = json!({"S":format!("u{index}")});
        request["TableName"] = json!(table);
        request["Key"] = key.clone();
        request["UpdateExpression"] = json!("SET #u = :x");
        request["ConditionExpression"] = json!(condition);
        assert_ok(call(&store, "UpdateItem", request).await);
        original["u"] = json!({"S":format!("u{index}")});
        assert_eq!(
            get(&store, &table, key.clone()).await,
            Some(original.clone())
        );
    }
    let mut request = expression_maps("#m.#mm.#k = :inner", &names, &values);
    request["TableName"] = json!(table);
    request["Key"] = key.clone();
    request["UpdateExpression"] = json!("SET #u = :x");
    request["ConditionExpression"] = json!("#m.#mm.#k = :inner");
    request["ExpressionAttributeNames"]["#u"] = json!("u");
    request["ExpressionAttributeValues"][":x"] = json!({"S":"miss"});
    assert_condition_failed(&call(&store, "UpdateItem", request).await);
    assert_eq!(get(&store, &table, key.clone()).await, Some(original));
    let condition = "#m.#mm.#k = :deep AND #l[0].#k = :first AND #g[2][1] = :g21";
    let mut request = expression_maps(condition, &names, &values);
    request["TableName"] = json!(table);
    request["Key"] = key.clone();
    request["ConditionExpression"] = json!(condition);
    assert_ok(call(&store, "DeleteItem", request).await);
    assert_eq!(get(&store, &table, key).await, None);
    store.finish().await;
}

/// check_condition_nested_path_type_mismatch_fails_the_condition.py, Delete
/// rejection and legal neighbour.
#[tokio::test]
async fn given_nested_item_when_delete_condition_misses_then_item_survives_and_valid_update_succeeds()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"nested"}});
    let mut original = parse_json(
        r##"{"m":{"M":{"k":{"S":"inner"},"mm":{"M":{"k":{"S":"deep"}}}}},"l":{"L":[{"M":{"k":{"S":"first"}}},{"S":"s"}]}}"##,
    );
    original["pk"] = key["pk"].clone();
    assert_ok(put(&store, &table, original.clone()).await);
    let request = json!({"TableName":table,"Key":key,"ConditionExpression":"#m.#mm.#k = :other","ExpressionAttributeNames":{"#m":"m","#mm":"mm","#k":"k"},"ExpressionAttributeValues":{":other":{"S":"other"}}});
    assert_condition_failed(&call(&store, "DeleteItem", request).await);
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(original.clone())
    );
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #u = :x","ConditionExpression":"#l[0].#k = :first","ExpressionAttributeNames":{"#u":"u","#l":"l","#k":"k"},"ExpressionAttributeValues":{":x":{"S":"z"},":first":{"S":"first"}}})).await);
    original["u"] = json!({"S":"z"});
    assert_eq!(get(&store, &table, key).await, Some(original));
    store.finish().await;
}

/// check_update_condition_ordering_comparator_with_number_set_operand_rejected.
/// py:97,101.
#[tokio::test]
async fn given_absent_item_when_ordering_uses_number_set_then_validation_precedes_missing_condition()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"vacant"}});
    for operator in ["<", "<=", ">", ">="] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET rev = :next","ConditionExpression":format!("sizes {operator} :bound"),"ExpressionAttributeValues":{":next":{"N":"1"},":bound":{"NS":["9"]}}})).await;
        assert_validation(
            &reply,
            &format!(
                "1 validation error detected: Invalid ConditionExpression: Incorrect operand type \
                 for operator or function; operator or function: {operator}, operand type: NS"
            ),
        );
    }
    assert_eq!(get(&store, &table, key).await, None);
    store.finish().await;
}

/// check_scan_filter_begins_with_non_string_operand_rejected.py, including
/// read-only state controls.
#[tokio::test]
async fn given_empty_and_populated_tables_when_scan_prefix_operand_is_invalid_then_state_is_unchanged()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    for populated in [false, true] {
        if populated {
            assert_ok(
                put(
                    &store,
                    &table,
                    json!({"pk":{"S":"alpha-item"},"attr":{"S":"alphabet"}}),
                )
                .await,
            );
            assert_ok(
                put(
                    &store,
                    &table,
                    json!({"pk":{"S":"zeta-item"},"attr":{"S":"zebra"}}),
                )
                .await,
            );
        }
        for (operand, kind) in [(json!({"N":"1"}), "N"), (json!({"BOOL":true}), "BOOL")] {
            let reply=call(&store,"Scan",json!({"TableName":table,"FilterExpression":"begins_with(attr, :v)","ExpressionAttributeValues":{":v":operand},"ConsistentRead":true})).await;
            assert_validation(
                &reply,
                &format!(
                    "Invalid FilterExpression: Incorrect operand type for operator or function; \
                     operator or function: begins_with, operand type: {kind}"
                ),
            );
        }
        let response = assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true}),
            )
            .await,
        );
        assert_eq!(response["Count"], json!(if populated { 2 } else { 0 }));
    }
    let response=assert_ok(call(&store,"Scan",json!({"TableName":table,"FilterExpression":"begins_with(attr, :p)","ExpressionAttributeValues":{":p":{"S":"alpha"}},"ConsistentRead":true})).await);
    assert_eq!(
        response["Items"],
        json!([{"pk":{"S":"alpha-item"},"attr":{"S":"alphabet"}}])
    );
    store.finish().await;
}

/// check_legacy_attributes_to_get_duplicate_name_rejected.py; KeyConditions
/// branches excluded.
#[tokio::test]
async fn given_projected_reads_when_attribute_names_repeat_then_reads_reject_and_unique_name_succeeds()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"p1"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"p1"},"name":{"S":"alpha"}}),
        )
        .await,
    );
    for operation in ["GetItem", "BatchGetItem", "Scan"] {
        for duplicate in [true, false] {
            let attributes = if duplicate {
                json!(["name", "name"])
            } else {
                json!(["name"])
            };
            let request = match operation {
                "GetItem" => {
                    json!({"TableName":table,"Key":key,"AttributesToGet":attributes,"ConsistentRead":true})
                }
                "BatchGetItem" => {
                    json!({"RequestItems":{&table:{"Keys":[key],"AttributesToGet":attributes,"ConsistentRead":true}}})
                }
                _ => json!({"TableName":table,"AttributesToGet":attributes,"ConsistentRead":true}),
            };
            let reply = call(&store, operation, request).await;
            if duplicate {
                assert_validation(
                    &reply,
                    "One or more parameter values were invalid: Duplicate value in attribute \
                     name: name",
                );
            } else {
                let response = assert_ok(reply);
                let expected = json!({"name":{"S":"alpha"}});
                match operation {
                    "GetItem" => assert_eq!(response["Item"], expected),
                    "BatchGetItem" => assert_eq!(response["Responses"][&table], json!([expected])),
                    _ => assert_eq!(response["Items"], json!([expected])),
                }
            }
        }
    }
    let final_read = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(final_read["Count"], json!(1));
    store.finish().await;
}

/// check_empty_string_expression_rejected_across_operations.py: positive
/// controls omitted by the refusal fixture.
#[tokio::test]
async fn given_real_expressions_when_write_and_read_controls_run_then_each_shape_succeeds() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"item-1"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"item-1"},"color":{"S":"red"}}),
        )
        .await,
    );
    assert_ok(call(&store,"PutItem",json!({"TableName":table,"Item":{"pk":{"S":"item-1"},"color":{"S":"green"}},"ConditionExpression":"attribute_exists(pk)"})).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #c = :v","ExpressionAttributeNames":{"#c":"color"},"ExpressionAttributeValues":{":v":{"S":"yellow"}}})).await);
    let expected = json!([{"pk":{"S":"item-1"},"color":{"S":"yellow"}}]);
    let query=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"item-1"}}})).await);
    assert_eq!(query["Items"], expected);
    let scan = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"FilterExpression":"attribute_exists(pk)"}),
        )
        .await,
    );
    assert_eq!(scan["Items"], expected);
    let projection = assert_ok(
        call(
            &store,
            "GetItem",
            json!({"TableName":table,"Key":key,"ProjectionExpression":"pk"}),
        )
        .await,
    );
    assert_eq!(projection["Item"], key);
    store.finish().await;
}

/// check_consumed_capacity_indexes_breakdown_sums_to_total_over_lsi_fanout.py:
/// 49,112. Capacity amounts and LSI reads are excluded; capacity metadata
/// presence and base reads remain supported.
#[tokio::test]
async fn given_lsi_declarations_when_capacity_metadata_is_requested_then_base_writes_remain_readable()
 {
    let store = TestStore::new().await;
    let table = crate::test_support::unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"l1","AttributeType":"S"},{"AttributeName":"l2","AttributeType":"S"}],"LocalSecondaryIndexes":[{"IndexName":"lsi1","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l1","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}},{"IndexName":"lsi2","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"l2","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],"BillingMode":"PAY_PER_REQUEST"})).await);
    for (label, extra) in [
        ("both", json!({"l1":{"S":"a"},"l2":{"S":"b"}})),
        ("one", json!({"l1":{"S":"a"}})),
        ("none", json!({})),
    ] {
        let key = json!({"pk":{"S":label},"sk":{"S":"only"}});
        let mut item = key.clone();
        item.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let response = assert_ok(
            call(
                &store,
                "PutItem",
                json!({"TableName":table,"Item":item,"ReturnConsumedCapacity":"INDEXES"}),
            )
            .await,
        );
        assert!(response.get("ConsumedCapacity").is_some());
        assert_eq!(get(&store, &table, key).await, Some(item));
    }
    store.finish().await;
}
