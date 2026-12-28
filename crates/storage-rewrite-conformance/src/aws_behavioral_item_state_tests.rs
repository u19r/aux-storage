//! Complete CRUD and validation operations copied from the pinned behavioural
//! sources.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{
        assert_condition_failed, assert_error, assert_ok, assert_validation, call, get,
        pk_sk_table, pk_table, put, scan_count,
    },
    test_support::{TestStore, normalize_attribute_sets, unique_table_name},
};

fn assert_item(mut actual: Value, mut expected: Value) {
    normalize_attribute_sets(&mut actual);
    normalize_attribute_sets(&mut expected);
    assert_eq!(actual, expected);
}

/// check_delete_item.py, check_delete_item_idempotent_missing_key.py,
/// check_delete_item_nonexistent_key_is_noop.py,
/// check_error_conditional_check_failed_shape.py.
#[tokio::test]
async fn given_missing_and_present_items_when_deleted_or_guarded_then_old_values_absence_and_conditions_follow_state()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let key = json!({"pk":{"S":"present"},"sk":{"S":"y"}});
    let control = json!({"pk":{"S":"control"},"sk":{"S":"x"},"data":{"S":"untouched"}});
    assert_ok(put(&store, &table, control.clone()).await);
    for key in [json!({"pk":{"S":"missing"},"sk":{"S":"x"}}), key.clone()] {
        for _ in 0..2 {
            let body = assert_ok(
                call(
                    &store,
                    "DeleteItem",
                    json!({"TableName":table,"Key":key,"ReturnValues":"ALL_OLD"}),
                )
                .await,
            );
            assert!(body.get("Attributes").is_none());
            assert_eq!(get(&store, &table, key.clone()).await, None);
        }
    }
    let create = json!({"TableName":table,"Item":{"pk":{"S":"present"},"sk":{"S":"y"},"payload":{"S":"hello"},"v":{"N":"1"}},"ConditionExpression":"attribute_not_exists(pk)"});
    assert_ok(call(&store, "PutItem", create.clone()).await);
    let original = get(&store, &table, key.clone()).await.unwrap();
    let mut refused = create.clone();
    refused["Item"]["v"] = json!({"N":"2"});
    assert_condition_failed(&call(&store, "PutItem", refused).await);
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(original.clone())
    );
    let deleted = assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ReturnValues":"ALL_OLD"}),
        )
        .await,
    );
    assert_eq!(deleted["Attributes"], original);
    assert_eq!(get(&store, &table, key.clone()).await, None);
    assert_condition_failed(
        &call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ConditionExpression":"attribute_exists(pk)"}),
        )
        .await,
    );
    let mut restored = create;
    restored["Item"]["v"] = json!({"N":"3"});
    assert_ok(call(&store, "PutItem", restored).await);
    assert_eq!(
        get(&store, &table, key.clone()).await.unwrap()["v"],
        json!({"N":"3"})
    );
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    let repeat = assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ReturnValues":"ALL_OLD"}),
        )
        .await,
    );
    assert!(repeat.get("Attributes").is_none());
    assert_eq!(get(&store, &table, key).await, None);
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"control"},"sk":{"S":"x"}})).await,
        Some(control)
    );
    store.finish().await;
}

/// check_put_get_all_scalar_types.py, check_put_get_collection_types.py,
/// check_put_get_roundtrip_string.py,
/// check_put_item_overwrite_replaces_item.py, check_put_return_values_all_old.
/// py, check_put_item_default_response_omits_attributes.py.
#[tokio::test]
async fn given_scalar_and_collection_items_when_put_get_and_replaced_then_values_round_trip_and_old_attributes_disappear()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let items = [
        json!({"pk":{"S":"types-test"},"str_attr":{"S":"text"},"num_attr":{"N":"123.456"},"bin_attr":{"B":"YmluYXJ5LXBheWxvYWQ="},"bool_true":{"BOOL":true},"bool_false":{"BOOL":false},"null_attr":{"NULL":true}}),
        json!({"pk":{"S":"collections"},"string_set":{"SS":["a","b","c"]},"number_set":{"NS":["1","2","3"]},"binary_set":{"BS":["eA==","eQ==","eg=="]},"list_attr":{"L":[{"S":"x"},{"N":"42"},{"BOOL":true}]},"map_attr":{"M":{"nested":{"S":"value"},"count":{"N":"7"}}}}),
        json!({"pk":{"S":"test-1"},"data":{"S":"hello world"}}),
    ];
    for item in items {
        assert_ok(put(&store, &table, item.clone()).await);
        assert_item(
            get(&store, &table, json!({"pk":item["pk"]})).await.unwrap(),
            item,
        );
    }
    let key = json!({"pk":{"S":"k1"}});
    let original = json!({"pk":{"S":"k1"},"a":{"N":"1"},"b":{"N":"2"}});
    assert_ok(put(&store, &table, original.clone()).await);
    let replacement = json!({"pk":{"S":"k1"},"c":{"N":"3"}});
    let body = assert_ok(
        call(
            &store,
            "PutItem",
            json!({"TableName":table,"Item":replacement,"ReturnValues":"ALL_OLD"}),
        )
        .await,
    );
    assert_eq!(body["Attributes"], original);
    assert_eq!(get(&store, &table, key.clone()).await, Some(replacement));
    let body = assert_ok(put(&store, &table, json!({"pk":{"S":"k1"},"v":{"N":"2"}})).await);
    assert!(body.get("Attributes").is_none());
    assert!(body.get("ConsumedCapacity").is_none());
    assert_eq!(
        get(&store, &table, key).await,
        Some(json!({"pk":{"S":"k1"},"v":{"N":"2"}}))
    );
    store.finish().await;
}

/// check_update_item_set_null_overwrites_scalar_type_and_creates_new_attribute.
/// py, check_update_item_add_null_operand_rejected.py.
#[tokio::test]
async fn given_scalar_and_missing_attributes_when_null_is_set_added_and_removed_then_type_and_old_values_are_exact()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"x"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"x"},"note":{"S":"hello"},"count":{"N":"3"},"tally":{"N":"10"}}),
        )
        .await,
    );
    let body=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET note = :null, extra = :null","ExpressionAttributeValues":{":null":{"NULL":true}},"ReturnValues":"UPDATED_NEW"})).await);
    let nulls = json!({"note":{"NULL":true},"extra":{"NULL":true}});
    assert_eq!(body["Attributes"], nulls);
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(
            json!({"pk":{"S":"x"},"note":{"NULL":true},"extra":{"NULL":true},"count":{"N":"3"},"tally":{"N":"10"}})
        )
    );
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET #c = #c + :one","ConditionExpression":"attribute_type(extra, :t)","ExpressionAttributeNames":{"#c":"count"},"ExpressionAttributeValues":{":one":{"N":"1"},":t":{"S":"NULL"}}})).await);
    let body=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE note, extra","ReturnValues":"UPDATED_OLD"})).await);
    assert_eq!(body["Attributes"], nulls);
    let original = json!({"pk":{"S":"x"},"count":{"N":"4"},"tally":{"N":"10"}});
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(original.clone())
    );
    let reply=call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"ADD #t :v","ExpressionAttributeNames":{"#t":"tally"},"ExpressionAttributeValues":{":v":{"NULL":true}}})).await;
    assert_validation(
        &reply,
        "1 validation error detected: Invalid UpdateExpression: Incorrect operand type for \
         operator or function; operator: ADD, operand type: NULL, typeSet: ALLOWED_FOR_ADD_OPERAND",
    );
    assert_eq!(get(&store, &table, key.clone()).await, Some(original));
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"ADD #t :v","ExpressionAttributeNames":{"#t":"tally"},"ExpressionAttributeValues":{":v":{"N":"5"}}})).await);
    assert_eq!(
        get(&store, &table, key).await.unwrap()["tally"],
        json!({"N":"15"})
    );
    store.finish().await;
}

/// check_projection_nested_map_path_returns_leaf_under_parent.py,
/// check_projection_overlapping_document_paths_rejected.py.
#[tokio::test]
async fn given_nested_maps_when_projected_then_parents_wrap_leaves_and_overlap_errors_precede_missing_items()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"nested-map"}});
    let item = json!({"pk":{"S":"nested-map"},"profile":{"M":{"city":{"S":"sea"},"zip":{"S":"98101"},"unit":{"M":{"floor":{"N":"7"}}}}},"doc":{"M":{"keep":{"S":"k"},"zeta":{"S":"z"}}},"unrelated":{"S":"untouched"}});
    assert_ok(put(&store, &table, item.clone()).await);
    for (projection, names, expected) in [
        (
            "profile.city",
            json!({}),
            json!({"profile":{"M":{"city":{"S":"sea"}}}}),
        ),
        ("profile.absent", json!({}), json!({})),
        (
            "#p.#c",
            json!({"#p":"profile","#c":"city"}),
            json!({"profile":{"M":{"city":{"S":"sea"}}}}),
        ),
        (
            "profile.city, profile.zip",
            json!({}),
            json!({"profile":{"M":{"city":{"S":"sea"},"zip":{"S":"98101"}}}}),
        ),
        ("profile", json!({}), json!({"profile":item["profile"]})),
        (
            "#p.#c, #p.#z",
            json!({"#p":"profile","#c":"city","#z":"zip"}),
            json!({"profile":{"M":{"city":{"S":"sea"},"zip":{"S":"98101"}}}}),
        ),
        (
            "#p.#u.#f",
            json!({"#p":"profile","#u":"unit","#f":"floor"}),
            json!({"profile":{"M":{"unit":{"M":{"floor":{"N":"7"}}}}}}),
        ),
        (
            "#p.#nope",
            json!({"#p":"profile","#nope":"not_a_key"}),
            json!({}),
        ),
        (
            "#p",
            json!({"#p":"profile"}),
            json!({"profile":item["profile"]}),
        ),
        ("doc.keep, doc.zeta", json!({}), json!({"doc":item["doc"]})),
    ] {
        let mut request = json!({"TableName":table,"Key":key,"ConsistentRead":true,"ProjectionExpression":projection});
        if !names.as_object().unwrap().is_empty() {
            request["ExpressionAttributeNames"] = names;
        }
        assert_eq!(
            assert_ok(call(&store, "GetItem", request).await)["Item"],
            expected,
            "{projection}"
        );
    }
    for (projection, names, path_two) in [
        ("doc, doc", json!({}), "[doc]"),
        ("doc, doc.keep", json!({}), "[doc, keep]"),
        ("doc, #d", json!({"#d":"doc"}), "[doc]"),
        ("#d, #d", json!({"#d":"doc"}), "[doc]"),
    ] {
        let mut request = json!({"TableName":table,"Key":key,"ConsistentRead":true,"ProjectionExpression":projection});
        if !names.as_object().unwrap().is_empty() {
            request["ExpressionAttributeNames"] = names;
        }
        let message = format!(
            "Invalid ProjectionExpression: Two document paths overlap with each other; must \
             remove or rewrite one of these paths; path one: [doc], path two: {path_two}"
        );
        assert_validation(&call(&store, "GetItem", request).await, &message);
    }
    let reply=call(&store,"GetItem",json!({"TableName":table,"Key":{"pk":{"S":"no-such-item"}},"ProjectionExpression":"doc, doc.keep"})).await;
    assert_validation(
        &reply,
        "Invalid ProjectionExpression: Two document paths overlap with each other; must remove or \
         rewrite one of these paths; path one: [doc], path two: [doc, keep]",
    );
    assert_eq!(get(&store, &table, key).await, Some(item));
    store.finish().await;
}

/// check_projection_negative_list_index_rejected_across_read_operations.py,
/// check_projection_list_index_out_of_range_null_element_and_nested_list.py.
#[tokio::test]
async fn given_lists_with_null_and_nested_lists_when_projected_then_out_of_range_is_omitted_null_is_retained_and_negative_indices_fail()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let key = json!({"pk":{"S":"doc"},"sk":{"S":"only"}});
    let item = json!({"pk":{"S":"doc"},"sk":{"S":"only"},"mylist":{"L":[{"S":"zero"},{"S":"one"}]},"listWithNull":{"L":[{"S":"keep0"},{"NULL":true},{"S":"keep2"}]},"nestedList":{"L":[{"M":{"inner":{"L":[{"S":"i0"},{"S":"i1"},{"S":"i2"}]},"other":{"S":"o"}}},{"M":{"inner":{"L":[{"S":"j0"}]}}}]}});
    assert_ok(put(&store, &table, item.clone()).await);
    for (expression, expected) in [
        ("mylist[99]", json!({})),
        (
            "pk, mylist[99], mylist[1]",
            json!({"pk":{"S":"doc"},"mylist":{"L":[{"S":"one"}]}}),
        ),
        ("listWithNull", json!({"listWithNull":item["listWithNull"]})),
        (
            "listWithNull[1]",
            json!({"listWithNull":{"L":[{"NULL":true}]}}),
        ),
        (
            "listWithNull[0], listWithNull[2]",
            json!({"listWithNull":{"L":[{"S":"keep0"},{"S":"keep2"}]}}),
        ),
        (
            "nestedList[0].#i[1]",
            json!({"nestedList":{"L":[{"M":{"inner":{"L":[{"S":"i1"}]}}}]}}),
        ),
    ] {
        let mut request = json!({"TableName":table,"Key":key,"ConsistentRead":true,"ProjectionExpression":expression});
        if expression.contains("#i") {
            request["ExpressionAttributeNames"] = json!({"#i":"inner"});
        }
        assert_eq!(
            assert_ok(call(&store, "GetItem", request).await)["Item"],
            expected,
            "{expression}"
        );
    }
    for operation in ["GetItem", "Query", "Scan", "BatchGetItem"] {
        let request = match operation {
            "Query" => {
                json!({"TableName":table,"KeyConditionExpression":"#pk = :pk","ExpressionAttributeNames":{"#pk":"pk","#l":"mylist"},"ExpressionAttributeValues":{":pk":{"S":"doc"}},"ProjectionExpression":"#l[-1]","ConsistentRead":true})
            }
            "Scan" => {
                json!({"TableName":table,"ExpressionAttributeNames":{"#l":"mylist"},"ProjectionExpression":"#l[-1]","ConsistentRead":true})
            }
            "BatchGetItem" => {
                json!({"RequestItems":{&table:{"Keys":[key],"ExpressionAttributeNames":{"#l":"mylist"},"ProjectionExpression":"#l[-1]","ConsistentRead":true}}})
            }
            _ => {
                json!({"TableName":table,"Key":key,"ExpressionAttributeNames":{"#l":"mylist"},"ProjectionExpression":"#l[-1]","ConsistentRead":true})
            }
        };
        assert_validation(
            &call(&store, operation, request).await,
            "Invalid ProjectionExpression: Syntax error; token: \"-\", near: \"[-1\"",
        );
    }
    assert_eq!(assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":key,"ExpressionAttributeNames":{"#l":"mylist"},"ProjectionExpression":"#l[1]","ConsistentRead":true})).await)["Item"],json!({"mylist":{"L":[{"S":"one"}]}}));
    assert_eq!(get(&store, &table, key).await, Some(item));
    store.finish().await;
}

/// check_update_item_legacy_delete_and_arithmetic_set_on_hash_key_rejected.py,
#[tokio::test]
async fn given_key_and_regular_attributes_when_arithmetic_set_or_remove_touches_key_then_the_entire_update_is_refused()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"hk-item"}});
    let item = json!({"pk":{"S":"hk-item"},"note":{"S":"orig-note"},"tally":{"N":"1"},"m":{"M":{"b":{"N":"2"}}},"lst":{"L":[{"N":"10"},{"N":"20"}]}});
    assert_ok(put(&store, &table, item).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET note = :v1, tally = tally + :v2","ExpressionAttributeValues":{":v1":{"S":"updated-note"},":v2":{"N":"4"}}})).await);
    let baseline = get(&store, &table, key.clone()).await.unwrap();
    assert_eq!(baseline["note"], json!({"S":"updated-note"}));
    assert_eq!(baseline["tally"], json!({"N":"5"}));
    for change in [
        json!({"UpdateExpression":"SET note = :v3, pk = m.b + lst[1]","ExpressionAttributeValues":{":v3":{"S":"should-not-apply"}}}),
        json!({"UpdateExpression":"REMOVE note, tally, pk"}),
    ] {
        let mut request = change;
        request["TableName"] = json!(table);
        request["Key"] = key.clone();
        assert_validation(
            &call(&store, "UpdateItem", request).await,
            "One or more parameter values were invalid: Cannot update attribute pk. This \
             attribute is part of the key",
        );
        assert_eq!(
            get(&store, &table, key.clone()).await,
            Some(baseline.clone())
        );
    }
    let response=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE note, tally","ReturnValues":"ALL_NEW"})).await);
    let mut expected = baseline;
    expected.as_object_mut().unwrap().remove("note");
    expected.as_object_mut().unwrap().remove("tally");
    assert_eq!(response["Attributes"], expected);
    assert_eq!(get(&store, &table, key).await, Some(expected));
    store.finish().await;
}

/// check_create_table_billing_mode_outside_enum_rejected.py,
/// check_create_table_bool_key_attribute_type_rejected.py,
/// check_create_table_stream_enabled_without_a_view_type_rejected.py.
#[tokio::test]
async fn given_bad_billing_key_type_and_stream_specifications_when_created_then_no_table_exists_and_corrected_requests_serve_data()
 {
    let store = TestStore::new().await;
    for defect in ["billing", "key", "stream"] {
        let table = unique_table_name().as_ref().to_owned();
        let mut request = json!({"TableName":table,"KeySchema":[{"AttributeName":"part","KeyType":"HASH"},{"AttributeName":"blob","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"part","AttributeType":"S"},{"AttributeName":"blob","AttributeType":"B"}],"BillingMode":"PAY_PER_REQUEST"});
        let message = match defect {
            "billing" => {
                request["BillingMode"] = json!("PayPerRequest");
                "1 validation error detected: Value 'PayPerRequest' at 'billingMode' failed to \
                 satisfy constraint: Member must satisfy enum value set: [PROVISIONED, \
                 PAY_PER_REQUEST]"
            }
            "key" => {
                request["AttributeDefinitions"][1]["AttributeType"] = json!("BOOL");
                "1 validation error detected: Value 'BOOL' at \
                 'attributeDefinitions.2.member.attributeType' failed to satisfy constraint: \
                 Member must satisfy enum value set: [B, N, S]"
            }
            _ => {
                request["StreamSpecification"] = json!({"StreamEnabled":true});
                "One or more parameter values were invalid: Table is being created with a stream \
                 enabled, UpdateViewType is required"
            }
        };
        assert_validation(&call(&store, "CreateTable", request.clone()).await, message);
        assert_error(
            &call(&store, "DescribeTable", json!({"TableName":table})).await,
            "ResourceNotFoundException",
            &format!("Requested resource not found: Table: {table} not found"),
        );
        request["BillingMode"] = json!("PAY_PER_REQUEST");
        request["AttributeDefinitions"][1]["AttributeType"] = json!("B");
        if defect == "stream" {
            request["StreamSpecification"] =
                json!({"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"});
        }
        assert_ok(call(&store, "CreateTable", request).await);
        let described = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
        assert_eq!(described["Table"]["TableStatus"], "ACTIVE");
        assert_eq!(
            described["Table"]["BillingModeSummary"]["BillingMode"],
            "PAY_PER_REQUEST"
        );

        let definitions = described["Table"]["AttributeDefinitions"]
            .as_array()
            .unwrap();
        assert_eq!(definitions.len(), 2);
        for (name, kind) in [("part", "S"), ("blob", "B")] {
            assert!(
                definitions
                    .iter()
                    .any(|definition| definition["AttributeName"] == name
                        && definition["AttributeType"] == kind)
            );
        }
        if defect == "stream" {
            assert_eq!(
                described["Table"]["StreamSpecification"],
                json!({"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"})
            );
        }
        for blob in ["gAA=", "AQ==", "f/8=", "gA=="] {
            assert_ok(
                put(
                    &store,
                    &table,
                    json!({"part":{"S":"p"},"blob":{"B":blob},"qty":{"N":"7"}}),
                )
                .await,
            );
        }
        let response=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"part = :p","ExpressionAttributeValues":{":p":{"S":"p"}},"ConsistentRead":true})).await);
        let order: Vec<_> = response["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["blob"]["B"].as_str().unwrap())
            .collect();
        assert_eq!(order, ["AQ==", "f/8=", "gA==", "gAA="]);
        assert_eq!(
            get(
                &store,
                &table,
                json!({"part":{"S":"p"},"blob":{"B":"AQ=="}})
            )
            .await,
            Some(json!({"part":{"S":"p"},"blob":{"B":"AQ=="},"qty":{"N":"7"}}))
        );
    }
    store.finish().await;
}

/// check_update_item_condition_expression_over_4096_bytes_rejected.py,
/// check_delete_item_expression_attribute_name_value_over_65535_rejected.py.
#[tokio::test]
async fn given_existing_item_when_condition_or_expression_name_limits_are_exceeded_then_item_survives_and_boundary_controls_apply()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"row-1"}});
    let mut expected = json!({"pk":{"S":"row-1"},"colour":{"S":"teal"},"val":{"S":"orig"}});
    assert_ok(put(&store, &table, expected.clone()).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET val = :v","ConditionExpression":"attribute_exists(pk)","ExpressionAttributeValues":{":v":{"S":"updated-control"}}})).await);
    expected["val"] = json!({"S":"updated-control"});
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(expected.clone())
    );
    let condition = format!(
        "attribute_exists(pk){}",
        " ".repeat(4097 - "attribute_exists(pk)".len())
    );
    assert_eq!(condition.len(), 4097);
    assert_validation(&call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET val = :v","ConditionExpression":condition,"ExpressionAttributeValues":{":v":{"S":"should-not-apply"}}})).await,"1 validation error detected: Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;");
    assert_eq!(
        get(&store, &table, key.clone()).await,
        Some(expected.clone())
    );
    for length in [65536, 65535] {
        let reply=call(&store,"DeleteItem",json!({"TableName":table,"Key":key,"ConditionExpression":"attribute_not_exists(#absent)","ExpressionAttributeNames":{"#absent":"q".repeat(length)}})).await;
        if length == 65536 {
            assert_validation(
                &reply,
                "1 validation error detected: Attribute name is too large, must be less than \
                 65536 bytes for key #absent",
            );
            assert_eq!(
                get(&store, &table, key.clone()).await,
                Some(expected.clone())
            );
        } else {
            assert_ok(reply);
            assert_eq!(get(&store, &table, key.clone()).await, None);
        }
    }
    store.finish().await;
}

/// check_key_size_limits_on_batch_get_delete_update_and_binary_keys.py.
#[tokio::test]
async fn given_keys_at_and_over_limits_when_read_updated_or_deleted_then_limits_count_decoded_bytes_and_missing_table_wins()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let binary_table = unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":binary_table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"B"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let key = json!({"pk":{"S":"a".repeat(2048)},"sk":{"S":"b".repeat(1024)}});
    let mut item = key.clone();
    item["v"] = json!({"S":"at-limit"});
    assert_ok(put(&store, &table, item.clone()).await);
    let batch = assert_ok(
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":[key],"ConsistentRead":true}}}),
        )
        .await,
    );
    assert_eq!(batch["Responses"][&table], json!([item]));
    let big_hash = json!({"pk":{"S":"a".repeat(2049)},"sk":{"S":"s"}});
    let big_range = json!({"pk":{"S":"h"},"sk":{"S":"b".repeat(1025)}});
    let hash_message = "One or more parameter values were invalid: Size of hashkey has exceeded \
                        the maximum size limit of2048 bytes";
    let range_message = "One or more parameter values were invalid: Aggregated size of all range \
                         keys has exceeded the size limit of 1024 bytes";
    for (operation, request, message) in [
        (
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":[big_hash]}}}),
            hash_message,
        ),
        (
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":[big_range]}}}),
            range_message,
        ),
        (
            "DeleteItem",
            json!({"TableName":table,"Key":big_hash}),
            hash_message,
        ),
        (
            "UpdateItem",
            json!({"TableName":table,"Key":big_range,"UpdateExpression":"SET x = :v","ExpressionAttributeValues":{":v":{"S":"1"}}}),
            range_message,
        ),
    ] {
        assert_validation(&call(&store, operation, request).await, message);
    }
    use base64::Engine as _;
    let encode = |length| base64::engine::general_purpose::STANDARD.encode(vec![b'a'; length]);
    assert_validation(
        &call(
            &store,
            "GetItem",
            json!({"TableName":binary_table,"Key":{"pk":{"B":encode(2049)}}}),
        )
        .await,
        hash_message,
    );
    assert_eq!(scan_count(&store, &table).await, 1);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET x = :v","ExpressionAttributeValues":{":v":{"S":"1"}}})).await);
    item["x"] = json!({"S":"1"});
    assert_eq!(get(&store, &table, key.clone()).await, Some(item));
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    assert_eq!(get(&store, &table, key).await, None);
    let binary_key = json!({"pk":{"B":encode(2048)}});
    assert_eq!(get(&store, &binary_table, binary_key.clone()).await, None);
    let mut binary_item = binary_key.clone();
    binary_item["v"] = json!({"S":"b"});
    assert_ok(put(&store, &binary_table, binary_item.clone()).await);
    assert_eq!(
        get(&store, &binary_table, binary_key).await,
        Some(binary_item)
    );
    assert_error(
        &call(
            &store,
            "GetItem",
            json!({"TableName":unique_table_name().as_ref(),"Key":{"pk":{"S":"a".repeat(2049)}}}),
        )
        .await,
        "ResourceNotFoundException",
        "Requested resource not found",
    );
    store.finish().await;
}

/// check_transact_write_items_update_table_name_over_1024_rejected.py.
#[tokio::test]
async fn given_transaction_update_when_table_name_exceeds_1024_then_original_counter_survives_and_real_name_increments_once()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"acct"}});
    assert_ok(put(&store, &table, json!({"pk":{"S":"acct"},"tally":{"N":"7"}})).await);
    let request = |name: &str| json!({"TransactItems":[{"Update":{"TableName":name,"Key":key,"UpdateExpression":"SET tally = tally + :one","ExpressionAttributeValues":{":one":{"N":"1"}}}}]});
    assert_validation(
        &call(&store, "TransactWriteItems", request(&"q".repeat(1025))).await,
        "1 validation error detected: Value at 'TransactItems.0.member.Update.TableName' failed \
         to satisfy constraint: Member must have length less than or equal to 1024",
    );
    assert_eq!(
        get(&store, &table, key.clone()).await.unwrap()["tally"],
        json!({"N":"7"})
    );
    assert_ok(call(&store, "TransactWriteItems", request(&table)).await);
    assert_eq!(
        get(&store, &table, key).await.unwrap()["tally"],
        json!({"N":"8"})
    );
    store.finish().await;
}

/// check_table_name_charset_and_length_validated_before_existence_rejected.py,
/// check_table_name_validation_precedes_existence_on_data_plane.py,
/// check_error_query_without_key_condition.py,
/// check_error_resource_not_found.py.
#[tokio::test]
async fn given_table_names_when_data_operations_run_then_invalid_names_precede_lookup_and_legal_absent_names_reach_not_found()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"ctl"}});
    assert_ok(put(&store, &table, key.clone()).await);
    assert_eq!(get(&store, &table, key.clone()).await, Some(key.clone()));
    let query=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"ctl"}},"ConsistentRead":true})).await);
    assert_eq!(query["Count"], 1);
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    assert_eq!(get(&store, &table, key).await, None);
    let query=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :pk","ExpressionAttributeValues":{":pk":{"S":"x"}}})).await);
    assert_eq!(query["Items"], json!([]));
    assert_validation(&call(&store,"Query",json!({"TableName":table,"FilterExpression":"pk = :pk","ExpressionAttributeValues":{":pk":{"S":"x"}}})).await,"Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.");
    let described = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(described["Table"]["TableName"], table);
    let pattern = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
    let illegal = [
        (
            "ab".to_owned(),
            "Member must have length greater than or equal to 3",
        ),
        ("a/b".to_owned(), pattern),
        ("a b".to_owned(), pattern),
        ("a:b".to_owned(), pattern),
        ("bad/name".to_owned(), pattern),
        ("bad name".to_owned(), pattern),
        ("bad:name".to_owned(), pattern),
        (
            "a".repeat(256),
            "Member must have length less than or equal to 255",
        ),
    ];
    let absent = [
        "abc".to_owned(),
        "z".repeat(255),
        format!("{}.ghost_Absent-123", unique_table_name().as_ref()),
    ];
    for (name, constraint) in illegal
        .iter()
        .map(|(name, constraint)| (name, Some(*constraint)))
        .chain(absent.iter().map(|name| (name, None)))
    {
        for operation in ["GetItem", "PutItem", "Query", "DeleteItem"] {
            let request = match operation {
                "PutItem" => json!({"TableName":name,"Item":{"pk":{"S":"x"}}}),
                "Query" => {
                    json!({"TableName":name,"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"x"}}})
                }
                _ => json!({"TableName":name,"Key":{"pk":{"S":"x"}}}),
            };
            let reply = call(&store, operation, request).await;
            if let Some(constraint) = constraint {
                assert_validation(
                    &reply,
                    &format!(
                        "1 validation error detected: Value '{name}' at 'tableName' failed to \
                         satisfy constraint: {constraint}"
                    ),
                );
            } else {
                assert_error(
                    &reply,
                    "ResourceNotFoundException",
                    "Requested resource not found",
                );
            }
        }
    }
    let listed = assert_ok(call(&store, "ListTables", json!({})).await);
    for name in illegal.iter().map(|(name, _)| name).chain(absent.iter()) {
        assert!(
            !listed["TableNames"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry == name)
        );
    }
    for name in absent {
        assert_error(
            &call(&store, "DescribeTable", json!({"TableName":name})).await,
            "ResourceNotFoundException",
            &format!("Requested resource not found: Table: {name} not found"),
        );
    }
    store.finish().await;
}

/// check_projection_update_and_query_filter_expressions_accepted_at_4096_bytes.
/// py.
#[tokio::test]
async fn given_expressions_at_4096_bytes_when_projection_update_and_filter_run_then_each_changes_or_returns_the_exact_data()
 {
    let store = TestStore::new().await;
    let table = pk_sk_table(&store).await;
    let projection_name = "a".repeat(4096 - "foo, ".len());
    let projection = format!("foo, {projection_name}");
    assert_eq!(projection.len(), 4096);
    let key = json!({"pk":{"S":"item"},"sk":{"S":"projection"}});
    let mut item = key.clone();
    item["foo"] = json!({"S":"kept"});
    item["bar"] = json!({"S":"dropped"});
    item[&projection_name] = json!({"S":"kept-too"});
    assert_ok(put(&store, &table, item).await);
    let body=assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":key,"ProjectionExpression":projection,"ConsistentRead":true})).await);
    let mut expected = json!({"foo":{"S":"kept"}});
    expected[&projection_name] = json!({"S":"kept-too"});
    assert_eq!(body["Item"], expected);
    let update_name = "a".repeat(4096 - "SET foo = :v, ".len() - " = :v2".len());
    let expression = format!("SET foo = :v, {update_name} = :v2");
    assert_eq!(expression.len(), 4096);
    let key = json!({"pk":{"S":"item"},"sk":{"S":"update"}});
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"item"},"sk":{"S":"update"},"foo":{"S":"before"}}),
        )
        .await,
    );
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":{":v":{"S":"after"},":v2":{"S":"added"}}})).await);
    let mut expected = key.clone();
    expected["foo"] = json!({"S":"after"});
    expected[&update_name] = json!({"S":"added"});
    assert_eq!(get(&store, &table, key).await, Some(expected));
    let matching = json!({"pk":{"S":"query"},"sk":{"S":"k1"},"flag":{"S":"match"}});
    assert_ok(put(&store, &table, matching.clone()).await);
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"query"},"sk":{"S":"k2"},"flag":{"S":"other"}}),
        )
        .await,
    );
    let filter = format!(
        "flag = :v AND attribute_not_exists({})",
        "a".repeat(4096 - "flag = :v AND attribute_not_exists()".len())
    );
    assert_eq!(filter.len(), 4096);
    let body=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :p","FilterExpression":filter,"ExpressionAttributeValues":{":p":{"S":"query"},":v":{"S":"match"}},"ConsistentRead":true})).await);
    assert_eq!(body["Count"], 1);
    assert_eq!(body["ScannedCount"], 2);
    assert_eq!(body["Items"], json!([matching]));
    store.finish().await;
}

async fn create_indexed_table(store: &TestStore, local_type: &str) -> String {
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gpk","AttributeType":"S"},{"AttributeName":"lsisk","AttributeType":local_type}],"GlobalSecondaryIndexes":[{"IndexName":"gsi1","KeySchema":[{"AttributeName":"gpk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],"LocalSecondaryIndexes":[{"IndexName":"lsi1","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"lsisk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}],"BillingMode":"PAY_PER_REQUEST"})).await);
    table
}

/// check_put_batch_write_update_index_key_empty_value_rejected.py,
/// check_update_item_multiple_simultaneous_key_violations_reports_one.py.
#[tokio::test]
async fn given_index_keys_when_empty_or_mistyped_values_compete_with_key_changes_then_error_precedence_and_full_item_state_match()
 {
    let store = TestStore::new().await;
    let table = create_indexed_table(&store, "B").await;
    let control = json!({"pk":{"S":"control"},"sk":{"S":"1"},"gpk":{"S":"g"},"lsisk":{"B":"bA=="}});
    assert_ok(put(&store, &table, control.clone()).await);
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"control"},"sk":{"S":"1"}})).await,
        Some(control)
    );
    for (attribute, empty, index, kind) in [("gpk", json!({"S":""}), "gsi1", "string")] {
        for operation in ["PutItem", "BatchWriteItem"] {
            let pk = format!("{operation}-{attribute}");
            let mut item = json!({"pk":{"S":pk},"sk":{"S":"1"}});
            item[attribute] = empty.clone();
            let request = if operation == "PutItem" {
                json!({"TableName":table,"Item":item})
            } else {
                json!({"RequestItems":{&table:[{"PutRequest":{"Item":item}}]}})
            };
            assert_validation(
                &call(&store, operation, request).await,
                &format!(
                    "One or more parameter values are not valid. A value specified for a \
                     secondary index key is not supported. The AttributeValue for a key attribute \
                     cannot contain an empty {kind} value. IndexName: {index}, IndexKey: \
                     {attribute}"
                ),
            );
            assert_eq!(
                get(&store, &table, json!({"pk":{"S":pk},"sk":{"S":"1"}})).await,
                None
            );
        }
        let key = json!({"pk":{"S":"upd"},"sk":{"S":"1"}});
        assert_ok(put(&store, &table, key.clone()).await);
        assert_validation(&call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":format!("SET {attribute} = :v"),"ExpressionAttributeValues":{":v":empty}})).await,&format!("One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty {kind} value."));
        assert_eq!(get(&store, &table, key.clone()).await, Some(key));
    }
    let table = create_indexed_table(&store, "S").await;
    let key = json!({"pk":{"S":"p1"},"sk":{"S":"orig-sk"}});
    assert_ok(put(&store,&table,json!({"pk":{"S":"p1"},"sk":{"S":"orig-sk"},"gpk":{"S":"g1"},"lsisk":{"S":"l1"},"note":{"S":"orig"}})).await);
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET note = :v","ExpressionAttributeValues":{":v":{"S":"updated"}}})).await);
    let baseline = get(&store, &table, key.clone()).await.unwrap();
    assert_eq!(baseline["note"], json!({"S":"updated"}));
    for (expression, values, message) in [
        (
            "SET sk = :newsk, gpk = :badgpk",
            json!({":newsk":{"S":"new-sk"},":badgpk":{"N":"9"}}),
            "One or more parameter values were invalid: Cannot update attribute sk. This \
             attribute is part of the key",
        ),
        (
            "SET gpk = :badgpk2, lsisk = :badlsisk",
            json!({":badgpk2":{"N":"1"},":badlsisk":{"N":"2"}}),
            "One or more parameter values were invalid: Type mismatch for Index Key gpk Expected: \
             S Actual: N IndexName: gsi1",
        ),
    ] {
        assert_validation(&call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":values})).await,message);
        assert_eq!(
            get(&store, &table, key.clone()).await,
            Some(baseline.clone())
        );
    }
    store.finish().await;
}

/// check_batch_write_item_full_batch_accepted.py.
#[tokio::test]
async fn given_local_secondary_index_when_full_batch_of_25_small_items_is_written_then_no_items_are_unprocessed_and_query_counts_25()
 {
    let store = TestStore::new().await;
    let table = create_indexed_table(&store, "S").await;
    let writes:Vec<_>=(0..25).map(|index|json!({"PutRequest":{"Item":{"pk":{"S":"collection-under-limit"},"sk":{"S":format!("sk-{index:03}")},"lsisk":{"S":format!("lsi-{index:03}")},"payload":{"S":"x".repeat(1024)}}}})).collect();
    let body = assert_ok(
        call(
            &store,
            "BatchWriteItem",
            json!({"RequestItems":{&table:writes}}),
        )
        .await,
    );
    assert!(
        body["UnprocessedItems"].is_null()
            || body["UnprocessedItems"].as_object().unwrap().is_empty()
    );
    let body=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"pk = :pk","ExpressionAttributeValues":{":pk":{"S":"collection-under-limit"}}})).await);
    assert_eq!(body["Count"], 25);
    store.finish().await;
}

/// check_update_table_gsi_update_index_name_off_pattern_rejected.py.
#[tokio::test]
async fn given_provisioned_index_when_update_names_bad_or_absent_index_then_named_error_preserves_capacity_and_schema()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"shelf","AttributeType":"S"}],"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1},"GlobalSecondaryIndexes":[{"IndexName":"by_shelf","KeySchema":[{"AttributeName":"shelf","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"},"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}]})).await);
    let before = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(before["Table"]["TableStatus"], "ACTIVE");
    let index = &before["Table"]["GlobalSecondaryIndexes"][0];
    assert_eq!(index["IndexName"], "by_shelf");
    assert_eq!(index["IndexStatus"], "ACTIVE");
    for name in ["by shelf", "by.shelf-2"] {
        let reply=call(&store,"UpdateTable",json!({"TableName":table,"GlobalSecondaryIndexUpdates":[{"Update":{"IndexName":name,"ProvisionedThroughput":{"ReadCapacityUnits":2,"WriteCapacityUnits":2}}}]})).await;
        if name == "by shelf" {
            assert_validation(
                &reply,
                "1 validation error detected: Value 'by shelf' at \
                 'globalSecondaryIndexUpdates.1.member.update.indexName' failed to satisfy \
                 constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            );
        } else {
            assert_error(
                &reply,
                "ResourceNotFoundException",
                &format!("Requested resource not found: Index {name} for table {table}"),
            );
        }
        let after = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
        assert_eq!(
            after["Table"]["TableStatus"],
            before["Table"]["TableStatus"]
        );
        assert_eq!(
            after["Table"]["GlobalSecondaryIndexes"],
            before["Table"]["GlobalSecondaryIndexes"]
        );
    }
    store.finish().await;
}

/// check_query_select_all_attributes_on_partial_projection_gsi_rejected.py.
#[tokio::test]
async fn given_partial_projection_indexes_when_query_selects_all_attributes_then_refused_and_projected_and_base_controls_return_exact_values()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gk","AttributeType":"S"}],"GlobalSecondaryIndexes":[{"IndexName":"keys-only-index","KeySchema":[{"AttributeName":"gk","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}},{"IndexName":"include-index","KeySchema":[{"AttributeName":"gk","KeyType":"HASH"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["inc"]}}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let item =
        json!({"pk":{"S":"P"},"sk":{"S":"S"},"gk":{"S":"G"},"inc":{"S":"i"},"body":{"S":"b"}});
    assert_ok(put(&store, &table, item.clone()).await);
    for index in ["keys-only-index", "include-index"] {
        let request = json!({"TableName":table,"IndexName":index,"Select":"ALL_ATTRIBUTES","KeyConditionExpression":"gk = :g","ExpressionAttributeValues":{":g":{"S":"G"}}});
        assert_validation(
            &call(&store, "Query", request.clone()).await,
            &format!(
                "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not \
                 supported for global secondary index {index} because its projection type is not \
                 ALL"
            ),
        );
        let mut request = request;
        request["Select"] = json!("ALL_PROJECTED_ATTRIBUTES");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let body = loop {
            let response = assert_ok(call(&store, "Query", request.clone()).await);
            if !response["Items"].as_array().unwrap().is_empty() {
                break response;
            }
            assert!(std::time::Instant::now() < deadline, "index remained empty");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        let mut expected = json!({"pk":{"S":"P"},"sk":{"S":"S"},"gk":{"S":"G"}});
        if index == "include-index" {
            expected["inc"] = json!({"S":"i"});
        }
        assert_eq!(body["Items"], json!([expected]));
    }
    let body=assert_ok(call(&store,"Query",json!({"TableName":table,"Select":"ALL_ATTRIBUTES","KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"P"}},"ConsistentRead":true})).await);
    assert_eq!(body["Items"], json!([item]));
    store.finish().await;
}

/// check_error_table_already_exists.py.
#[tokio::test]
async fn given_existing_table_when_duplicate_create_fails_then_identity_survives_until_delete_and_recreation_gets_new_identity()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    let request = json!({"TableName":table,"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"});
    assert_ok(call(&store, "CreateTable", request.clone()).await);
    let before = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    let identity = &before["Table"]["TableId"];
    assert!(identity.is_string());
    assert_error(
        &call(&store, "CreateTable", request.clone()).await,
        "ResourceInUseException",
        &format!("Table already exists: {table}"),
    );
    let after = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(after["Table"]["TableId"], *identity);
    assert_eq!(after["Table"]["TableStatus"], "ACTIVE");
    assert_ok(call(&store, "DeleteTable", json!({"TableName":table})).await);
    assert_error(
        &call(&store, "DescribeTable", json!({"TableName":table})).await,
        "ResourceNotFoundException",
        &format!("Requested resource not found: Table: {table} not found"),
    );
    assert_ok(call(&store, "CreateTable", request).await);
    let recreated = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await);
    assert_eq!(recreated["Table"]["TableStatus"], "ACTIVE");
    assert_ne!(recreated["Table"]["TableId"], *identity);
    store.finish().await;
}

/// check_delete_item_expected_and_conditionexpression_mutually_exclusive_rejected.py.
#[tokio::test]
async fn given_present_item_when_delete_mixes_condition_forms_then_item_remains_and_expression_alone_deletes()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let key = json!({"pk":{"S":"x"}});
    assert_ok(put(&store, &table, key.clone()).await);
    assert_validation(&call(&store,"DeleteItem",json!({"TableName":table,"Key":key,"Expected":{"pk":{"Exists":true}},"ConditionExpression":"attribute_exists(pk)"})).await,"1 validation error detected: Can not use both expression and non-expression parameters in the same request: Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}");
    assert_eq!(get(&store, &table, key.clone()).await, Some(key.clone()));
    assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":key,"ConditionExpression":"attribute_exists(pk)"}),
        )
        .await,
    );
    assert_eq!(get(&store, &table, key).await, None);
    store.finish().await;
}

/// check_ddb_update_remove_of_partition_key_rejected_validationexception.py.
#[tokio::test]
async fn given_instance_record_when_remove_includes_id_then_no_attribute_changes_and_same_remove_without_id_succeeds()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"BillingMode":"PAY_PER_REQUEST"})).await);
    let key = json!({"id":{"S":"PROD-EC2-063"}});
    let before = json!({"id":{"S":"PROD-EC2-063"},"name":{"S":"search-indexer"},"environment":{"S":"production"},"created_by":{"S":"platform"},"ec2_instance_id":{"S":"i-0ddd4"},"ec2_instance_type":{"S":"r5.large"}});
    assert_ok(put(&store, &table, before.clone()).await);
    assert_eq!(get(&store, &table, key.clone()).await, Some(before.clone()));
    assert_validation(&call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE ec2_instance_id, ec2_instance_type, id"})).await,"One or more parameter values were invalid: Cannot update attribute id. This attribute is part of the key");
    assert_eq!(get(&store, &table, key.clone()).await, Some(before));
    let expected = json!({"id":{"S":"PROD-EC2-063"},"name":{"S":"search-indexer"},"environment":{"S":"production"},"created_by":{"S":"platform"}});
    let response=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE ec2_instance_id, ec2_instance_type","ReturnValues":"ALL_NEW"})).await);
    assert_eq!(response["Attributes"], expected);
    assert_eq!(get(&store, &table, key).await, Some(expected));
    store.finish().await;
}
