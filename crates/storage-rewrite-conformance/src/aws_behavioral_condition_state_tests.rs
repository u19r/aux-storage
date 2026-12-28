//! Source condition sequences keep the state changes that make their guards
//! change truth value.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{
        assert_condition_failed, assert_ok, assert_validation, call, get, put,
    },
    test_support::{TestStore, normalize_attribute_sets, unique_table_name},
};

async fn create_string_key_table(store: &TestStore, key_name: &str) -> String {
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":key_name,"KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":key_name,"AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    table
}
fn assert_same_item(mut actual: Value, mut expected: Value) {
    normalize_attribute_sets(&mut actual);
    normalize_attribute_sets(&mut expected);
    assert_eq!(actual, expected);
}

/// check_update_item_attribute_type_string_set_matches_only_ss.py
#[tokio::test]
async fn given_string_set_when_type_guarded_add_runs_then_only_string_set_type_allows_growth() {
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "sku").await;
    let key = json!({"sku":{"S":"lamp-02"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"sku":{"S":"lamp-02"},"finishes":{"SS":["brass","matte"]}}),
        )
        .await,
    );
    for (token, finish, allowed) in [
        ("SS", "chrome", true),
        ("S", "copper", false),
        ("NS", "copper", false),
    ] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"ADD #f :new","ConditionExpression":"attribute_type(#f, :t)","ExpressionAttributeNames":{"#f":"finishes"},"ExpressionAttributeValues":{":t":{"S":token},":new":{"SS":[finish]}},"ReturnValues":"UPDATED_NEW"})).await;
        if allowed {
            assert_same_item(
                assert_ok(reply)["Attributes"].clone(),
                json!({"finishes":{"SS":["brass","chrome","matte"]}}),
            );
        } else {
            assert_condition_failed(&reply);
        }
    }
    assert_same_item(
        get(&store, &table, key).await.unwrap(),
        json!({"sku":{"S":"lamp-02"},"finishes":{"SS":["brass","chrome","matte"]}}),
    );
    store.finish().await;
}

/// check_update_item_attribute_not_exists_on_present_string_set_rejected.py
#[tokio::test]
async fn given_present_string_set_when_absence_guard_runs_then_remove_makes_the_same_guard_succeed()
{
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "user").await;
    let key = json!({"user":{"S":"member-42"}});
    let original = json!({"user":{"S":"member-42"},"roles":{"SS":["reader","editor"]}});
    assert_ok(put(&store, &table, original.clone()).await);
    for (probe, flag, allowed) in [("roles", "onboarded", false), ("groups", "invited", true)] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #flag = :on","ConditionExpression":"attribute_not_exists(#probe)","ExpressionAttributeNames":{"#flag":flag,"#probe":probe},"ExpressionAttributeValues":{":on":{"BOOL":true}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"})).await;
        if allowed {
            assert_ok(reply);
            assert_eq!(
                get(&store, &table, key.clone()).await.unwrap()["invited"],
                json!({"BOOL":true})
            );
        } else {
            assert_condition_failed(&reply);
            assert_same_item(reply.1["Item"].clone(), original.clone());
            assert_same_item(
                get(&store, &table, key.clone()).await.unwrap(),
                original.clone(),
            );
        }
    }
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE #r","ExpressionAttributeNames":{"#r":"roles"}})).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #flag = :on","ConditionExpression":"attribute_not_exists(#probe)","ExpressionAttributeNames":{"#flag":"onboarded","#probe":"roles"},"ExpressionAttributeValues":{":on":{"BOOL":true}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD"})).await);
    assert_eq!(
        get(&store, &table, key).await.unwrap(),
        json!({"user":{"S":"member-42"},"invited":{"BOOL":true},"onboarded":{"BOOL":true}})
    );
    store.finish().await;
}

/// check_update_item_begins_with_on_number_attribute_rejected.py
#[tokio::test]
async fn given_number_and_string_twins_when_prefix_condition_runs_then_types_control_error_and_mutation()
 {
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "acct").await;
    let key = json!({"acct":{"S":"ledger-9"}});
    let mut expected = json!({"acct":{"S":"ledger-9"},"code_n":{"N":"4815"},"code_s":{"S":"4815"},"hits":{"N":"0"}});
    assert_ok(put(&store, &table, expected.clone()).await);
    for (attribute, prefix, outcome) in [
        ("code_s", json!({"S":"48"}), "allowed"),
        ("code_n", json!({"S":"48"}), "condition"),
        ("code_n", json!({"N":"48"}), "validation"),
    ] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET hits = hits + :one","ConditionExpression":"begins_with(#a, :pre)","ExpressionAttributeNames":{"#a":attribute},"ExpressionAttributeValues":{":one":{"N":"1"},":pre":prefix},"ReturnValues":"UPDATED_NEW"})).await;
        match outcome {
            "allowed" => assert_eq!(assert_ok(reply)["Attributes"], json!({"hits":{"N":"1"}})),
            "condition" => assert_condition_failed(&reply),
            _ => assert_validation(
                &reply,
                "1 validation error detected: Invalid ConditionExpression: Incorrect operand type \
                 for operator or function; operator or function: begins_with, operand type: N",
            ),
        }
    }
    expected["hits"] = json!({"N":"1"});
    assert_eq!(get(&store, &table, key).await, Some(expected));
    store.finish().await;
}

/// check_update_item_attribute_exists_on_zero_number_gates_the_increment.py
#[tokio::test]
async fn given_zero_number_when_presence_guarded_add_runs_then_missing_attribute_and_item_remain_absent()
 {
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "acct").await;
    let counted = json!({"acct":{"S":"counter-a"}});
    let ghost = json!({"acct":{"S":"counter-never-written"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"acct":{"S":"counter-a"},"hits":{"N":"0"}}),
        )
        .await,
    );
    for (key, attribute, allowed) in [
        (&counted, "hits", true),
        (&counted, "misses", false),
        (&ghost, "hits", false),
    ] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"ADD #c :one","ConditionExpression":"attribute_exists(#c)","ExpressionAttributeNames":{"#c":attribute},"ExpressionAttributeValues":{":one":{"N":"1"}},"ReturnValues":"UPDATED_NEW"})).await;
        if allowed {
            assert_eq!(assert_ok(reply)["Attributes"], json!({"hits":{"N":"1"}}));
        } else {
            assert_condition_failed(&reply);
        }
    }
    assert_eq!(
        get(&store, &table, counted).await,
        Some(json!({"acct":{"S":"counter-a"},"hits":{"N":"1"}}))
    );
    assert_eq!(get(&store, &table, ghost).await, None);
    store.finish().await;
}

/// check_update_item_attribute_not_exists_on_binary_set_rejected_until_emptied.
/// py
#[tokio::test]
async fn given_binary_set_when_absence_guard_refuses_then_deleting_every_member_allows_finalization()
 {
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "upload").await;
    let key = json!({"upload":{"S":"multipart-3"}});
    let parts = json!({"BS":["ABA=","IDBA"]});
    let original = json!({"upload":{"S":"multipart-3"},"pending":parts});
    assert_ok(put(&store, &table, original.clone()).await);
    let finalize = json!({"TableName":table,"Key":key,"UpdateExpression":"SET #done = :yes","ConditionExpression":"attribute_not_exists(#p)","ExpressionAttributeNames":{"#done":"complete","#p":"pending"},"ExpressionAttributeValues":{":yes":{"S":"sealed"}}});
    assert_condition_failed(&call(&store, "UpdateItem", finalize.clone()).await);
    assert_same_item(get(&store, &table, key.clone()).await.unwrap(), original);
    let emptied=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"DELETE #p :all","ExpressionAttributeNames":{"#p":"pending"},"ExpressionAttributeValues":{":all":parts},"ReturnValues":"ALL_NEW"})).await);
    assert_eq!(emptied["Attributes"], key);
    assert_ok(call(&store, "UpdateItem", finalize).await);
    assert_eq!(
        get(&store, &table, key).await,
        Some(json!({"upload":{"S":"multipart-3"},"complete":{"S":"sealed"}}))
    );
    store.finish().await;
}

/// check_update_item_attribute_not_exists_on_false_bool_set_once_rejected.py
#[tokio::test]
async fn given_false_boolean_when_set_once_update_runs_then_existing_value_blocks_and_new_key_creates_once()
 {
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "device").await;
    let opted_out = json!({"device":{"S":"sensor-off"}});
    let fresh = json!({"device":{"S":"sensor-new"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"device":{"S":"sensor-off"},"enrolled":{"BOOL":false}}),
        )
        .await,
    );
    for (key, allowed) in [(&opted_out, false), (&fresh, true), (&fresh, false)] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #e = :yes","ConditionExpression":"attribute_not_exists(#e)","ExpressionAttributeNames":{"#e":"enrolled"},"ExpressionAttributeValues":{":yes":{"BOOL":true}},"ReturnValues":"ALL_NEW"})).await;
        if allowed {
            assert_eq!(
                assert_ok(reply)["Attributes"],
                json!({"device":{"S":"sensor-new"},"enrolled":{"BOOL":true}})
            );
        } else {
            assert_condition_failed(&reply);
        }
    }
    assert_eq!(
        get(&store, &table, opted_out).await,
        Some(json!({"device":{"S":"sensor-off"},"enrolled":{"BOOL":false}}))
    );
    assert_eq!(
        get(&store, &table, fresh).await,
        Some(json!({"device":{"S":"sensor-new"},"enrolled":{"BOOL":true}}))
    );
    store.finish().await;
}

fn replace_fixture_table(value: &mut Value, table: &str) {
    match value {
        Value::String(text) if text == "<<table>>" => *text = table.to_owned(),
        Value::Array(values) => {
            for value in values {
                replace_fixture_table(value, table);
            }
        }
        Value::Object(values) => {
            if let Some(value) = values.remove("<<table>>") {
                values.insert(table.to_owned(), value);
            }
            for value in values.values_mut() {
                replace_fixture_table(value, table);
            }
        }
        _ => {}
    }
}

fn read_response_path<'a>(body: &'a Value, path: &Value) -> &'a Value {
    let mut value = body;
    for part in path.as_array().expect("response path") {
        value = if let Some(index) = part.as_u64() {
            &value[index as usize]
        } else {
            &value[part.as_str().expect("response member")]
        };
    }
    value
}

fn select_response_members(value: &Value, projection: &Value) -> Value {
    let paths = projection
        .get("tuple_paths")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| vec![projection.clone()]);
    let mut selected = json!({});
    for path in paths {
        let parts = path.as_array().expect("selected response path");
        let mut target = &mut selected;
        for (index, part) in parts.iter().enumerate() {
            let key = part.as_str().expect("selected response member");
            if index + 1 == parts.len() {
                target[key] = read_response_path(value, &path).clone();
            } else {
                if target.get(key).is_none() {
                    target[key] = json!({});
                }
                target = &mut target[key];
            }
        }
    }
    selected
}

fn assert_sequence_value(mut actual: Value, mut expected: Value, unordered: bool) {
    normalize_attribute_sets(&mut actual);
    normalize_attribute_sets(&mut expected);
    if unordered {
        let actual = actual.as_array_mut().expect("unordered response values");
        actual.sort_by_key(Value::to_string);
        let expected = expected.as_array_mut().expect("unordered expected values");
        expected.sort_by_key(Value::to_string);
    }
    assert_eq!(actual, expected);
}

async fn run_source_sequence(source: &str) {
    let case: Value = include_str!("../fixtures/aws_condition_sequences.jsonl")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|case| case["source"] == source)
        .expect("source fixture exists");
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    let names = case["key_names"].as_array().unwrap();
    let schema: Vec<Value>=names.iter().enumerate().map(|(index,name)|json!({"AttributeName":name,"KeyType":if index==0 {"HASH"} else {"RANGE"}})).collect();
    let definitions: Vec<Value> = names
        .iter()
        .map(|name| json!({"AttributeName":name,"AttributeType":"S"}))
        .collect();
    let mut table_request=case.get("table_request").cloned().unwrap_or_else(||json!({"KeySchema":schema,"AttributeDefinitions":definitions,"BillingMode":"PAY_PER_REQUEST"}));
    table_request["TableName"] = json!(table);
    assert_ok(call(&store, "CreateTable", table_request).await);
    let mut previous_responses: Vec<Value> = Vec::new();
    for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
        let mut request = step["request"].clone();
        replace_fixture_table(&mut request, &table);
        let operation = step["operation"].as_str().unwrap();
        if request.get("RequestItems").is_none() && request.get("TransactItems").is_none() {
            request["TableName"] = json!(table);
        }

        let reply = call(&store, operation, request).await;
        let body = if let Some(error) = step.get("error") {
            assert_eq!(reply.0, 400, "{source} step {index}: {}", reply.1);
            assert!(
                reply.1["__type"]
                    .as_str()
                    .unwrap()
                    .ends_with(&format!("#{}", error["code"].as_str().unwrap())),
                "{source} step {index}: {}",
                reply.1
            );
            assert_eq!(
                reply
                    .1
                    .get("message")
                    .or_else(|| reply.1.get("Message"))
                    .unwrap_or(&Value::Null),
                &error["message"],
                "{source} step {index}"
            );
            reply.1
        } else {
            assert_ok(reply)
        };
        if let Some(fields) = step.get("expected_fields") {
            for (name, expected) in fields.as_object().unwrap() {
                assert_same_item(body[name].clone(), expected.clone());
            }
        }
        if let Some(fields) = step.get("absent_fields") {
            for name in fields.as_array().unwrap() {
                assert!(
                    body.get(name.as_str().unwrap()).is_none(),
                    "{source} step {index}: {body}"
                );
            }
        }
        if let Some(checks) = step.get("error_not_equal") {
            for check in checks.as_array().unwrap() {
                let actual = if check["path"][0] == 0 {
                    json!(body["__type"].as_str().unwrap().rsplit('#').next().unwrap())
                } else {
                    body["message"].clone()
                };
                assert_ne!(actual, check["expected"], "{source} step {index}");
            }
        }
        if let Some(checks) = step.get("expected_paths") {
            for check in checks.as_array().unwrap() {
                let mut path = check["path"].clone();
                replace_fixture_table(&mut path, &table);
                let mut actual = read_response_path(&body, &path).clone();
                if let Some(projection) = check.get("projection") {
                    actual = Value::Array(
                        actual
                            .as_array()
                            .expect("projected response values")
                            .iter()
                            .map(|value| select_response_members(value, projection))
                            .collect(),
                    );
                }
                if check["length"] == true {
                    actual = json!(actual.as_array().expect("response array").len());
                }
                let mut expected = if let Some(previous) = check.get("expected_from") {
                    read_response_path(
                        &previous_responses[previous["step"].as_u64().unwrap() as usize],
                        &previous["path"],
                    )
                    .clone()
                } else {
                    check["expected"].clone()
                };
                replace_fixture_table(&mut expected, &table);
                assert_sequence_value(actual, expected, check["unordered"] == true);
            }
        }
        if let Some(paths) = step.get("absent_paths") {
            for path in paths.as_array().unwrap() {
                assert!(
                    read_response_path(&body, path).is_null(),
                    "{source} step {index}: {body}"
                );
            }
        }
        if let Some(paths) = step.get("present_paths") {
            for path in paths.as_array().unwrap() {
                assert!(
                    !read_response_path(&body, path).is_null(),
                    "{source} step {index}: {body}"
                );
            }
        }
        previous_responses.push(body.clone());
        if let Some(keys) = step.get("expected_item_keys") {
            let key_name = step
                .get("item_key_name")
                .and_then(Value::as_str)
                .unwrap_or("pk");
            let mut actual: Vec<&str> = body["Items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item[key_name]["S"].as_str().unwrap())
                .collect();
            actual.sort_unstable();
            let mut expected: Vec<&str> = keys
                .as_array()
                .unwrap()
                .iter()
                .map(|key| key.as_str().unwrap())
                .collect();
            expected.sort_unstable();
            assert_eq!(actual, expected, "{source} step {index}");
        }
    }
    store.finish().await;
}

macro_rules! source_sequence {
    ($name:ident, $source:literal) => {
        #[tokio::test]
        async fn $name() {
            run_source_sequence($source).await;
        }
    };
}

source_sequence!(given_source_sequence_condition_attribute_not_exists_when_operations_run_then_errors_and_state_match,"check_condition_attribute_not_exists.py");

source_sequence!(given_source_sequence_scan_filter_not_equal_type_strict_across_s_n_b_when_operations_run_then_errors_and_state_match,"check_scan_filter_not_equal_type_strict_across_s_n_b.py");

source_sequence!(given_source_sequence_query_key_condition_expression_contains_function_rejected_when_operations_run_then_errors_and_state_match,"check_query_key_condition_expression_contains_function_rejected.py");

source_sequence!(given_source_sequence_scan_filter_in_operator_empty_operand_list_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_in_operator_empty_operand_list_rejected.py");

source_sequence!(given_source_sequence_put_item_condition_expression_equality_n_attribute_vs_s_value_evaluates_false_when_operations_run_then_errors_and_state_match,"check_put_item_condition_expression_equality_n_attribute_vs_s_value_evaluates_false.py");

source_sequence!(given_source_sequence_scan_filter_expression_between_mixed_type_bounds_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_expression_between_mixed_type_bounds_rejected.py");

source_sequence!(given_source_sequence_delete_item_condition_or_and_precedence_applies_the_delete_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_or_and_precedence_applies_the_delete.py");

source_sequence!(given_source_sequence_put_item_not_attribute_exists_condition_on_new_key_when_operations_run_then_errors_and_state_match,"check_put_item_not_attribute_exists_condition_on_new_key.py");

source_sequence!(given_source_sequence_delete_item_condition_contains_list_of_maps_partial_operand_false_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_contains_list_of_maps_partial_operand_false.py");

source_sequence!(given_source_sequence_delete_item_condition_in_operand_compares_maps_structurally_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_in_operand_compares_maps_structurally.py");

source_sequence!(
    given_source_sequence_condition_on_missing_item_when_operations_run_then_errors_and_state_match,
    "check_condition_on_missing_item.py"
);

source_sequence!(given_source_sequence_condition_attribute_type_gates_the_write_when_operations_run_then_errors_and_state_match,"check_condition_attribute_type_gates_the_write.py");

source_sequence!(given_source_sequence_condition_attribute_exists_when_operations_run_then_errors_and_state_match,"check_condition_attribute_exists.py");

source_sequence!(given_source_sequence_delete_item_condition_expression_attribute_not_exists_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_expression_attribute_not_exists.py");

source_sequence!(given_source_sequence_condition_size_counts_string_length_not_bytes_when_operations_run_then_errors_and_state_match,"check_condition_size_counts_string_length_not_bytes.py");

source_sequence!(
    given_source_sequence_condition_and_or_not_when_operations_run_then_errors_and_state_match,
    "check_condition_and_or_not.py"
);

source_sequence!(given_source_sequence_condition_comparison_operators_when_operations_run_then_errors_and_state_match,"check_condition_comparison_operators.py");

source_sequence!(given_source_sequence_put_item_condition_expression_between_true_and_false_when_operations_run_then_errors_and_state_match,"check_put_item_condition_expression_between_true_and_false.py");

source_sequence!(given_source_sequence_delete_item_condition_attribute_type_with_an_unknown_type_name_rejected_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_attribute_type_with_an_unknown_type_name_rejected.py");

source_sequence!(given_source_sequence_reserved_word_needs_expression_attribute_name_when_operations_run_then_errors_and_state_match,"check_reserved_word_needs_expression_attribute_name.py");

source_sequence!(given_source_sequence_query_filter_contains_binary_set_selects_exact_member_when_operations_run_then_errors_and_state_match,"check_query_filter_contains_binary_set_selects_exact_member.py");

source_sequence!(given_source_sequence_condition_expression_gt_begins_with_in_as_put_item_condition_when_operations_run_then_errors_and_state_match,"check_condition_expression_gt_begins_with_in_as_put_item_condition.py");

source_sequence!(given_source_sequence_scan_filter_in_operator_binary_operand_exact_byte_match_when_operations_run_then_errors_and_state_match,"check_scan_filter_in_operator_binary_operand_exact_byte_match.py");

source_sequence!(given_source_sequence_putitem_condition_size_of_missing_attribute_evaluates_false_when_operations_run_then_errors_and_state_match,"check_putitem_condition_size_of_missing_attribute_evaluates_false.py");

source_sequence!(given_source_sequence_putitem_condition_expression_le_lt_ge_ordering_operators_when_operations_run_then_errors_and_state_match,"check_putitem_condition_expression_le_lt_ge_ordering_operators.py");

source_sequence!(given_source_sequence_putitem_condition_contains_partial_map_in_list_is_false_when_operations_run_then_errors_and_state_match,"check_putitem_condition_contains_partial_map_in_list_is_false.py");

source_sequence!(given_source_sequence_scan_filter_nested_document_path_forms_when_operations_run_then_errors_and_state_match,"check_scan_filter_nested_document_path_forms.py");

source_sequence!(given_source_sequence_update_item_add_string_set_onto_scalar_string_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_add_string_set_onto_scalar_string_rejected.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_and_comparison_condition_on_absent_key_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_and_comparison_condition_on_absent_key.py");

source_sequence!(given_source_sequence_condition_contains_on_string_is_case_sensitive_for_update_when_operations_run_then_errors_and_state_match,"check_condition_contains_on_string_is_case_sensitive_for_update.py");

source_sequence!(given_source_sequence_batch_get_item_expression_attribute_name_over_65535_characters_rejected_when_operations_run_then_errors_and_state_match,"check_batch_get_item_expression_attribute_name_over_65535_characters_rejected.py");

source_sequence!(given_source_sequence_condition_attribute_type_names_on_update_item_when_operations_run_then_errors_and_state_match,"check_condition_attribute_type_names_on_update_item.py");

source_sequence!(given_source_sequence_condition_contains_list_map_ns_bs_membership_on_update_item_when_operations_run_then_errors_and_state_match,"check_condition_contains_list_map_ns_bs_membership_on_update_item.py");

source_sequence!(given_source_sequence_condition_contains_set_element_gates_update_and_delete_when_operations_run_then_errors_and_state_match,"check_condition_contains_set_element_gates_update_and_delete.py");

source_sequence!(given_source_sequence_condition_expression_contains_same_path_and_between_reversed_rejected_when_operations_run_then_errors_and_state_match,"check_condition_expression_contains_same_path_and_between_reversed_rejected.py");

source_sequence!(given_source_sequence_condition_non_orderable_path_and_size_of_unsupported_type_evaluate_false_when_operations_run_then_errors_and_state_match,"check_condition_non_orderable_path_and_size_of_unsupported_type_evaluate_false.py");

source_sequence!(given_source_sequence_condition_ordering_comparison_non_orderable_literal_rejected_when_operations_run_then_errors_and_state_match,"check_condition_ordering_comparison_non_orderable_literal_rejected.py");

source_sequence!(given_source_sequence_condition_size_of_multibyte_string_counts_utf16_units_when_operations_run_then_errors_and_state_match,"check_condition_size_of_multibyte_string_counts_utf16_units.py");

source_sequence!(given_source_sequence_delete_item_condition_between_bounds_validated_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_between_bounds_validated.py");

source_sequence!(given_source_sequence_delete_item_condition_expression_non_distinct_operands_rejected_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_expression_non_distinct_operands_rejected.py");

source_sequence!(given_source_sequence_delete_item_condition_function_pins_size_nested_absence_bs_type_and_members_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_function_pins_size_nested_absence_bs_type_and_members.py");

source_sequence!(given_source_sequence_delete_item_condition_functions_that_hold_apply_the_delete_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_functions_that_hold_apply_the_delete.py");

source_sequence!(given_source_sequence_delete_item_condition_list_nested_ordering_not_in_parenthesized_forms_near_miss_rejected_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_list_nested_ordering_not_in_parenthesized_forms_near_miss_rejected.py");

source_sequence!(given_source_sequence_delete_item_condition_nested_map_member_existence_gates_the_delete_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_nested_map_member_existence_gates_the_delete.py");

source_sequence!(given_source_sequence_delete_item_condition_type_mismatch_and_absent_size_evaluate_false_when_operations_run_then_errors_and_state_match,"check_delete_item_condition_type_mismatch_and_absent_size_evaluate_false.py");

source_sequence!(given_source_sequence_delete_item_three_term_condition_expression_and_gates_the_delete_when_operations_run_then_errors_and_state_match,"check_delete_item_three_term_condition_expression_and_gates_the_delete.py");

source_sequence!(given_source_sequence_expression_attribute_keys_without_prefix_rejected_on_item_ops_when_operations_run_then_errors_and_state_match,"check_expression_attribute_keys_without_prefix_rejected_on_item_ops.py");

source_sequence!(given_source_sequence_projection_overlap_path_order_and_list_index_rendering_rejected_when_operations_run_then_errors_and_state_match,"check_projection_overlap_path_order_and_list_index_rendering_rejected.py");

source_sequence!(given_source_sequence_projection_overlap_rejected_on_query_batch_and_transact_get_when_operations_run_then_errors_and_state_match,"check_projection_overlap_rejected_on_query_batch_and_transact_get.py");

source_sequence!(given_source_sequence_put_item_condition_attribute_exists_and_contains_set_member_when_operations_run_then_errors_and_state_match,"check_put_item_condition_attribute_exists_and_contains_set_member.py");

source_sequence!(given_source_sequence_put_item_condition_in_operator_number_list_and_map_structural_equality_when_operations_run_then_errors_and_state_match,"check_put_item_condition_in_operator_number_list_and_map_structural_equality.py");

source_sequence!(given_source_sequence_put_item_condition_three_level_path_list_index_and_nested_comparison_hold_when_operations_run_then_errors_and_state_match,"check_put_item_condition_three_level_path_list_index_and_nested_comparison_hold.py");

source_sequence!(given_source_sequence_put_item_condition_three_level_path_list_index_and_nested_comparison_rejected_when_operations_run_then_errors_and_state_match,"check_put_item_condition_three_level_path_list_index_and_nested_comparison_rejected.py");

source_sequence!(given_source_sequence_putitem_condition_attribute_type_matches_bool_null_string_binary_set_when_operations_run_then_errors_and_state_match,"check_putitem_condition_attribute_type_matches_bool_null_string_binary_set.py");

source_sequence!(given_source_sequence_putitem_condition_begins_with_ns_ss_contains_and_size_between_gate_the_write_when_operations_run_then_errors_and_state_match,"check_putitem_condition_begins_with_ns_ss_contains_and_size_between_gate_the_write.py");

source_sequence!(given_source_sequence_putitem_condition_contains_binary_set_member_gates_the_write_when_operations_run_then_errors_and_state_match,"check_putitem_condition_contains_binary_set_member_gates_the_write.py");

source_sequence!(given_source_sequence_putitem_condition_not_over_attribute_exists_and_less_than_boundary_when_operations_run_then_errors_and_state_match,"check_putitem_condition_not_over_attribute_exists_and_less_than_boundary.py");

source_sequence!(given_source_sequence_query_and_put_item_placeholder_and_reserved_word_validation_when_operations_run_then_errors_and_state_match,"check_query_and_put_item_placeholder_and_reserved_word_validation.py");

source_sequence!(given_source_sequence_query_and_update_item_placeholders_without_an_expression_rejected_when_operations_run_then_errors_and_state_match,"check_query_and_update_item_placeholders_without_an_expression_rejected.py");

source_sequence!(given_source_sequence_query_filter_expression_parentheses_and_document_paths_when_operations_run_then_errors_and_state_match,"check_query_filter_expression_parentheses_and_document_paths.py");

source_sequence!(given_source_sequence_query_filter_expression_redundant_parentheses_rejected_when_operations_run_then_errors_and_state_match,"check_query_filter_expression_redundant_parentheses_rejected.py");

source_sequence!(given_source_sequence_query_filter_nested_map_list_paths_and_number_index_when_operations_run_then_errors_and_state_match,"check_query_filter_nested_map_list_paths_and_number_index.py");

source_sequence!(given_source_sequence_reserved_word_bare_rejected_across_update_filter_and_projection_when_operations_run_then_errors_and_state_match,"check_reserved_word_bare_rejected_across_update_filter_and_projection.py");

source_sequence!(given_source_sequence_scan_filter_between_dangling_and_conjunct_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_between_dangling_and_conjunct_rejected.py");

source_sequence!(given_source_sequence_scan_filter_between_trailing_and_conjunct_precedence_when_operations_run_then_errors_and_state_match,"check_scan_filter_between_trailing_and_conjunct_precedence.py");

source_sequence!(given_source_sequence_scan_filter_expression_non_distinct_comparator_and_aliased_operands_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_expression_non_distinct_comparator_and_aliased_operands_rejected.py");

source_sequence!(given_source_sequence_scan_filter_expression_non_distinct_function_nested_path_operands_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_expression_non_distinct_function_nested_path_operands_rejected.py");

source_sequence!(given_source_sequence_scan_filter_expression_not_and_per_comparison_parens_when_operations_run_then_errors_and_state_match,"check_scan_filter_expression_not_and_per_comparison_parens.py");

source_sequence!(given_source_sequence_scan_filter_expression_redundant_nested_parens_rejected_when_operations_run_then_errors_and_state_match,"check_scan_filter_expression_redundant_nested_parens_rejected.py");

source_sequence!(given_source_sequence_transact_update_bare_guard_shapes_on_absent_key_cancel_when_operations_run_then_errors_and_state_match,"check_transact_update_bare_guard_shapes_on_absent_key_cancel.py");

source_sequence!(given_source_sequence_transact_update_condition_needs_item_cancels_the_passing_sibling_when_operations_run_then_errors_and_state_match,"check_transact_update_condition_needs_item_cancels_the_passing_sibling.py");

source_sequence!(given_source_sequence_update_condition_size_of_string_set_tracks_distinct_members_when_operations_run_then_errors_and_state_match,"check_update_condition_size_of_string_set_tracks_distinct_members.py");

source_sequence!(given_source_sequence_update_delete_last_set_element_removes_attribute_when_operations_run_then_errors_and_state_match,"check_update_delete_last_set_element_removes_attribute.py");

source_sequence!(given_source_sequence_update_item_add_and_delete_through_nested_placeholders_match_whole_item_exactly_when_operations_run_then_errors_and_state_match,"check_update_item_add_and_delete_through_nested_placeholders_match_whole_item_exactly.py");

source_sequence!(given_source_sequence_update_item_add_and_delete_through_nested_placeholders_reject_mismatched_leaf_types_when_operations_run_then_errors_and_state_match,"check_update_item_add_and_delete_through_nested_placeholders_reject_mismatched_leaf_types.py");

source_sequence!(given_source_sequence_update_item_add_delete_empty_string_set_member_and_zero_length_binary_set_member_when_operations_run_then_errors_and_state_match,"check_update_item_add_delete_empty_string_set_member_and_zero_length_binary_set_member.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_holds_for_a_false_boolean_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_holds_for_a_false_boolean.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_number_set_until_last_element_deleted_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_number_set_until_last_element_deleted.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_on_binary_set_until_last_element_deleted_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_on_binary_set_until_last_element_deleted.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_on_empty_list_and_list_index_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_on_empty_list_and_list_index.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_on_a_present_list_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_on_a_present_list_rejected.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_on_null_typed_attribute_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_on_null_typed_attribute_rejected.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_on_number_set_rejected_until_members_deleted_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_on_number_set_rejected_until_members_deleted.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_on_present_binary_attribute_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_on_present_binary_attribute_rejected.py");

source_sequence!(given_source_sequence_update_item_begins_with_bool_operand_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_begins_with_bool_operand_rejected.py");

source_sequence!(given_source_sequence_update_item_begins_with_string_prefix_gates_the_write_when_operations_run_then_errors_and_state_match,"check_update_item_begins_with_string_prefix_gates_the_write.py");

source_sequence!(given_source_sequence_update_item_between_on_number_orders_numerically_inclusive_when_operations_run_then_errors_and_state_match,"check_update_item_between_on_number_orders_numerically_inclusive.py");

source_sequence!(given_source_sequence_update_item_between_with_boolean_bounds_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_between_with_boolean_bounds_rejected.py");

source_sequence!(given_source_sequence_update_item_bool_condition_value_exists_form_and_expression_equality_return_values_when_operations_run_then_errors_and_state_match,"check_update_item_bool_condition_value_exists_form_and_expression_equality_return_values.py");

source_sequence!(given_source_sequence_update_item_condition_failure_surfaces_nested_item_on_deep_path_when_operations_run_then_errors_and_state_match,"check_update_item_condition_failure_surfaces_nested_item_on_deep_path.py");

source_sequence!(given_source_sequence_update_item_condition_in_compares_numbers_by_value_and_type_when_operations_run_then_errors_and_state_match,"check_update_item_condition_in_compares_numbers_by_value_and_type.py");

source_sequence!(given_source_sequence_update_item_condition_list_null_bool_equality_and_in_over_map_when_operations_run_then_errors_and_state_match,"check_update_item_condition_list_null_bool_equality_and_in_over_map.py");

source_sequence!(given_source_sequence_update_item_delete_action_removes_number_set_members_by_numeric_value_when_operations_run_then_errors_and_state_match,"check_update_item_delete_action_removes_number_set_members_by_numeric_value.py");

source_sequence!(given_source_sequence_update_item_delete_subset_from_stored_string_attribute_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_delete_subset_from_stored_string_attribute_rejected.py");

source_sequence!(given_source_sequence_update_item_list_append_on_null_attribute_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_list_append_on_null_attribute_rejected.py");

source_sequence!(given_source_sequence_update_item_list_append_on_string_set_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_list_append_on_string_set_rejected.py");

source_sequence!(given_source_sequence_update_item_nested_path_into_binary_set_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_nested_path_into_binary_set_rejected.py");

source_sequence!(given_source_sequence_update_item_number_comparison_exact_beyond_double_precision_when_operations_run_then_errors_and_state_match,"check_update_item_number_comparison_exact_beyond_double_precision.py");

source_sequence!(given_source_sequence_update_item_ordering_comparison_against_binary_set_operand_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_ordering_comparison_against_binary_set_operand_rejected.py");

source_sequence!(given_source_sequence_update_item_ordering_comparison_with_null_operand_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_ordering_comparison_with_null_operand_rejected.py");

source_sequence!(given_source_sequence_update_item_remove_list_index_on_binary_set_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_remove_list_index_on_binary_set_rejected.py");

source_sequence!(given_source_sequence_update_item_return_values_pin_deep_nested_leaf_updates_when_operations_run_then_errors_and_state_match,"check_update_item_return_values_pin_deep_nested_leaf_updates.py");

source_sequence!(given_source_sequence_update_item_set_arithmetic_on_stored_binary_attribute_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_set_arithmetic_on_stored_binary_attribute_rejected.py");

source_sequence!(given_source_sequence_update_item_set_to_current_value_still_enforces_condition_expression_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_set_to_current_value_still_enforces_condition_expression_rejected.py");

source_sequence!(given_source_sequence_update_item_size_condition_caps_list_length_on_append_when_operations_run_then_errors_and_state_match,"check_update_item_size_condition_caps_list_length_on_append.py");

source_sequence!(given_source_sequence_update_item_updated_new_includes_unchanged_set_value_and_upsert_when_operations_run_then_errors_and_state_match,"check_update_item_updated_new_includes_unchanged_set_value_and_upsert.py");

source_sequence!(given_source_sequence_update_return_values_updated_old_and_new_scope_when_operations_run_then_errors_and_state_match,"check_update_return_values_updated_old_and_new_scope.py");

source_sequence!(given_source_sequence_write_condition_parenthesized_forms_evaluate_like_unparenthesized_when_operations_run_then_errors_and_state_match,"check_write_condition_parenthesized_forms_evaluate_like_unparenthesized.py");

source_sequence!(given_source_sequence_consumed_capacity_indexes_breakdown_when_operations_run_then_errors_and_state_match,"check_consumed_capacity_indexes_breakdown.py");

source_sequence!(given_source_sequence_update_item_delete_action_subtracts_members_from_binary_set_when_operations_run_then_errors_and_state_match,"check_update_item_delete_action_subtracts_members_from_binary_set.py");

#[tokio::test]
async fn given_stored_number_paths_when_each_comparator_guards_an_update_then_both_fields_are_read()
{
    let store = TestStore::new().await;
    let table = create_string_key_table(&store, "pk").await;
    let key = json!({"pk":{"S":"path-comparisons"}});
    let mut item = json!({"pk":{"S":"path-comparisons"},"low":{"N":"5"},"high":{"N":"10"},"same":{"N":"10.0"},"hits":{"N":"0"}});
    assert_ok(put(&store, &table, item.clone()).await);
    item["same"] = json!({"N":"10"});
    let mut applied = 0;
    for (condition, allowed) in [
        ("low < high", true),
        ("low <= high", true),
        ("high > low", true),
        ("high >= low", true),
        ("high = same", true),
        ("low <> high", true),
        ("low > high", false),
        ("high = low", false),
        ("high <> same", false),
    ] {
        let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"ConditionExpression":condition,"UpdateExpression":"ADD hits :one","ExpressionAttributeValues":{":one":{"N":"1"}}})).await;
        if allowed {
            assert_ok(reply);
            applied += 1;
        } else {
            assert_condition_failed(&reply);
        }
        item["hits"] = json!({"N":applied.to_string()});
        assert_same_item(
            get(&store, &table, key.clone()).await.unwrap(),
            item.clone(),
        );
    }
    store.finish().await;
}

source_sequence!(given_source_sequence_update_item_attribute_not_exists_accepts_stored_map_operand_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_accepts_stored_map_operand.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_accepts_stored_number_operand_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_accepts_stored_number_operand.py");

source_sequence!(given_source_sequence_update_item_attribute_not_exists_accepts_stored_string_operand_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_not_exists_accepts_stored_string_operand.py");

source_sequence!(given_source_sequence_condition_between_null_operand_rejected_when_operations_run_then_errors_and_state_match,"check_condition_between_null_operand_rejected.py");

source_sequence!(given_source_sequence_condition_between_number_set_operand_rejected_when_operations_run_then_errors_and_state_match,"check_condition_between_number_set_operand_rejected.py");

source_sequence!(given_source_sequence_update_condition_string_between_is_inclusive_and_byte_ordered_when_operations_run_then_errors_and_state_match,"check_update_condition_string_between_is_inclusive_and_byte_ordered.py");

source_sequence!(given_source_sequence_update_item_condition_size_counts_binary_set_members_and_rejects_byte_count_when_operations_run_then_errors_and_state_match,"check_update_item_condition_size_counts_binary_set_members_and_rejects_byte_count.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_holds_on_binary_attribute_top_level_and_nested_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_holds_on_binary_attribute_top_level_and_nested.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_holds_on_string_attribute_even_when_empty_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_holds_on_string_attribute_even_when_empty.py");

source_sequence!(given_source_sequence_update_item_attribute_exists_holds_on_string_set_attribute_when_operations_run_then_errors_and_state_match,"check_update_item_attribute_exists_holds_on_string_set_attribute.py");

source_sequence!(given_source_sequence_update_item_begins_with_number_set_operand_rejected_when_operations_run_then_errors_and_state_match,"check_update_item_begins_with_number_set_operand_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_condition_attribute_type_with_an_unknown_type_name_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_condition_attribute_type_with_an_unknown_type_name_rejected.py");

source_sequence!(given_source_sequence_delete_item_return_values_on_condition_check_failure_all_new_rejected_when_operations_run_then_errors_and_state_match,"check_delete_item_return_values_on_condition_check_failure_all_new_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_attribute_exists_on_a_value_placeholder_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_attribute_exists_on_a_value_placeholder_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_attribute_exists_with_two_operands_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_attribute_exists_with_two_operands_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_bare_reserved_sort_key_timestamp_in_key_condition_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_bare_reserved_sort_key_timestamp_in_key_condition_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_legacy_not_null_with_a_value_list_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_legacy_not_null_with_a_value_list_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_legacy_scan_filter_mixed_with_filter_expression_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_legacy_scan_filter_mixed_with_filter_expression_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_misspelled_attribute_exists_function_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_misspelled_attribute_exists_function_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_undefined_expression_attribute_name_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_undefined_expression_attribute_name_rejected.py");

source_sequence!(given_source_sequence_ddb_sfa_unused_expression_attribute_name_in_scan_rejected_when_operations_run_then_errors_and_state_match,"check_ddb_sfa_unused_expression_attribute_name_in_scan_rejected.py");

source_sequence!(given_source_sequence_query_scan_filterexpression_nested_path_into_unqueried_index_key_when_operations_run_then_errors_and_state_match,"check_query_scan_filterexpression_nested_path_into_unqueried_index_key.py");
