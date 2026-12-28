//! Public operation controls for the pinned AWS representation scripts.

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::json;

use crate::{
    aws_behavioral_item_a_tests::{assert_ok, assert_validation, call, get, pk_table, put},
    test_support::TestStore,
};

/// check_put_get_binary_blob_round_trip.py;
/// check_put_get_unicode_string_round_trip.py;
/// check_put_get_numeric_high_precision_round_trip.py.
#[tokio::test]
async fn given_binary_unicode_and_precise_number_when_put_and_get_then_original_values_survive() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let bytes: Vec<u8> = (0..=255).collect();
    let item = json!({"pk":{"S":"control"}, "blob":{"B":STANDARD.encode(&bytes)},
        "emoji":{"S":"😀🎉🚀 rocket party"}, "cjk":{"S":"日本語漢字テスト"},
        "rtl":{"S":"مرحبا بالعالم"}, "mixed":{"S":"Héllo Wörld Ünïcode ⚡ test"},
        "precise":{"N":format!("0.{}12345678901234567890123456789012345678", "0".repeat(20))}});
    assert_ok(put(&store, &table, item.clone()).await);
    let stored = get(&store, &table, json!({"pk":{"S":"control"}}))
        .await
        .unwrap();
    assert_eq!(stored, item);
    assert_eq!(
        STANDARD
            .decode(stored["blob"]["B"].as_str().unwrap())
            .unwrap(),
        bytes
    );
    store.finish().await;
}

/// check_attribute_value_union_requires_exactly_one_member.py;
/// check_attribute_value_union_requires_exactly_one_member_rejected.py.
#[tokio::test]
async fn given_invalid_attribute_unions_when_put_then_exact_error_and_only_control_remains() {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let control = json!({"pk":{"S":"control"}, "flat":{"S":"x"},
        "nested":{"M":{"inner":{"S":"x"}}}, "listed":{"L":[{"S":"x"},{"N":"1"}]}});
    assert_ok(put(&store, &table, control.clone()).await);
    for (index, value, message) in [
        (
            0,
            json!({}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
        (
            1,
            json!({"S":"x","N":"1"}),
            "Supplied AttributeValue has more than one datatypes set, must contain exactly one of \
             the supported datatypes",
        ),
        (
            2,
            json!({"M":{"inner":{}}}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
        (
            3,
            json!({"L":[{}]}),
            "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes",
        ),
        (
            4,
            json!({"M":{"inner":{"S":"x","BOOL":true}}}),
            "Supplied AttributeValue has more than one datatypes set, must contain exactly one of \
             the supported datatypes",
        ),
        (
            5,
            json!({"L":[{"S":"x","N":"1"}]}),
            "Supplied AttributeValue has more than one datatypes set, must contain exactly one of \
             the supported datatypes",
        ),
    ] {
        let key = format!("bad-{index}");
        assert_validation(
            &put(&store, &table, json!({"pk":{"S":key},"a":value})).await,
            message,
        );
        assert_eq!(get(&store, &table, json!({"pk":{"S":key}})).await, None);
    }
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"control"}})).await,
        Some(control)
    );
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

/// check_put_item_list_holding_string_set_sole_empty_string_member_round_trips.
/// py;
/// check_put_item_list_holding_string_set_two_empty_string_members_rejected_as_duplicate.py;
/// check_put_item_nested_set_in_list_or_map_empty_rejected_empty_string_member_round_trips.py.
#[tokio::test]
async fn given_nested_sets_when_empty_or_duplicate_then_refused_and_single_empty_string_member_round_trips()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    for (index, value) in [
        json!({"L":[{"SS":[""]}]}),
        json!({"L":[{"SS":["","x"]}]}),
        json!({"M":{"inner":{"SS":["","x"]}}}),
    ]
    .into_iter()
    .enumerate()
    {
        let key = format!("ok-{index}");
        let item = json!({"pk":{"S":key},"attr":value});
        assert_ok(put(&store, &table, item.clone()).await);
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":key}})).await,
            Some(item)
        );
    }
    for (kind, message) in [
        (
            "SS",
            "1 validation error detected: One or more parameter values were invalid: An string \
             set  may not be empty",
        ),
        (
            "NS",
            "1 validation error detected: One or more parameter values were invalid: An number \
             set  may not be empty",
        ),
        (
            "BS",
            "1 validation error detected: One or more parameter values were invalid: Binary sets \
             should not be empty",
        ),
    ] {
        for nested in [json!({"L":[{kind:[]}]}), json!({"M":{"inner":{kind:[]}}})] {
            assert_validation(
                &put(&store, &table, json!({"pk":{"S":"bad"},"attr":nested})).await,
                message,
            );
            assert_eq!(get(&store, &table, json!({"pk":{"S":"bad"}})).await, None);
        }
    }
    assert_validation(
        &put(
            &store,
            &table,
            json!({"pk":{"S":"dup"},"attr":{"L":[{"SS":["",""]}]}}),
        )
        .await,
        "1 validation error detected: One or more parameter values were invalid: Input collection \
         [\"\", \"\"] contains duplicates.",
    );
    assert_eq!(get(&store, &table, json!({"pk":{"S":"dup"}})).await, None);
    store.finish().await;
}

/// check_scan_filter_attribute_type_matches_collection_and_set_types.py.
#[tokio::test]
async fn given_original_collection_scalar_and_absent_values_when_type_filtered_then_only_matching_collection_survives()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    for (key, value) in [
        ("item-bs", json!({"BS":["AQ==","AgM="]})),
        ("item-l", json!({"L":[{"S":"x"},{"N":"1"}]})),
        ("item-ns", json!({"NS":["1","2","3"]})),
        ("item-ss", json!({"SS":["a","b"]})),
        ("item-s", json!({"S":"hello"})),
        ("item-n", json!({"N":"5"})),
        ("item-bool", json!({"BOOL":true})),
    ] {
        assert_ok(put(&store, &table, json!({"pk":{"S":key},"val":value})).await);
    }
    assert_ok(put(&store, &table, json!({"pk":{"S":"item-missing"}})).await);
    let mut union = std::collections::BTreeSet::new();
    for (code, key) in [
        ("BS", "item-bs"),
        ("L", "item-l"),
        ("NS", "item-ns"),
        ("SS", "item-ss"),
    ] {
        let page=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"attribute_type(val, :t)","ExpressionAttributeValues":{":t":{"S":code}}})).await);
        assert_eq!(page["ScannedCount"], 8);
        assert_eq!(page["Count"], 1);
        let items = page["Items"].as_array().unwrap();
        assert_eq!(items[0]["pk"], json!({"S":key}));
        union.insert(key);
    }
    assert_eq!(
        union,
        std::collections::BTreeSet::from(["item-bs", "item-l", "item-ns", "item-ss"])
    );
    store.finish().await;
}

/// check_number_precision_limited_to_38_digits.py;
/// check_put_item_key_type_mismatch_rejected.py.
#[tokio::test]
async fn given_numbers_at_and_above_precision_limit_when_written_conditioned_or_used_as_keys_then_exact_rejection_preserves_controls()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let at_limit = "9".repeat(38);
    let over = "9".repeat(39);
    let fractional = format!("1.{}", "7".repeat(37));
    let message = "1 validation error detected: Attempting to store more than 38 significant \
                   digits in a Number";
    for (key, number) in [("at-limit", at_limit.clone()), ("fractional", fractional)] {
        let item = json!({"pk":{"S":key},"n":{"N":number}});
        assert_ok(put(&store, &table, item.clone()).await);
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":key}})).await,
            Some(item)
        );
    }
    for (key, value) in [
        ("over", json!({"N":over})),
        ("in-set", json!({"NS":["1",over]})),
    ] {
        assert_validation(
            &put(&store, &table, json!({"pk":{"S":key},"n":value})).await,
            message,
        );
        assert_eq!(get(&store, &table, json!({"pk":{"S":key}})).await, None);
    }
    let control = json!({"pk":{"S":"cond-base"},"n":{"N":"1"}});
    assert_ok(put(&store, &table, control.clone()).await);
    assert_validation(&call(&store,"PutItem",json!({"TableName":table,"Item":{"pk":{"S":"cond-base"},"n":{"N":"2"}},"ConditionExpression":"n <> :v","ExpressionAttributeValues":{":v":{"N":over}}})).await,message);
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"cond-base"}})).await,
        Some(control)
    );
    let key_table = crate::test_support::unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":key_table,"BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"N"}]})).await);
    assert_validation(
        &put(&store, &key_table, json!({"pk":{"S":"k"},"sk":{"N":over}})).await,
        message,
    );
    assert_validation(
        &call(
            &store,
            "GetItem",
            json!({"TableName":key_table,"Key":{"pk":{"S":"k"},"sk":{"N":over}}}),
        )
        .await,
        "Attempting to store more than 38 significant digits in a Number",
    );
    let item = json!({"pk":{"S":"k"},"sk":{"N":at_limit}});
    assert_ok(put(&store, &key_table, item.clone()).await);
    assert_eq!(get(&store, &key_table, item.clone()).await, Some(item));
    let mismatch_table = pk_table(&store).await;
    assert_validation(
        &put(
            &store,
            &mismatch_table,
            json!({"pk":{"N":"123"},"note":{"S":"bad"}}),
        )
        .await,
        "One or more parameter values were invalid: Type mismatch for key pk expected: S actual: N",
    );
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":mismatch_table,"ConsistentRead":true})
            )
            .await
        )["Count"],
        0
    );
    let good = json!({"pk":{"S":"good"},"note":{"S":"good"}});
    assert_ok(put(&store, &mismatch_table, good.clone()).await);
    assert_eq!(
        get(&store, &mismatch_table, json!({"pk":{"S":"good"}})).await,
        Some(good)
    );
    store.finish().await;
}

/// check_delete_item_key_duplicate_set_member_byte_order_rejected.py;
/// check_put_item_two_empty_members_in_ss_and_bs_rejected_as_duplicate_collections.py.
#[tokio::test]
async fn given_duplicate_binary_or_number_sets_when_put_or_delete_then_exact_messages_and_original_control_remain()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    let control = json!({"pk":{"S":"control"},"note":{"S":"kept"}});
    assert_ok(put(&store, &table, control.clone()).await);
    assert_ok(
        put(
            &store,
            &table,
            json!({"pk":{"S":"victim"},"note":{"S":"to-delete"}}),
        )
        .await,
    );
    assert_ok(
        call(
            &store,
            "DeleteItem",
            json!({"TableName":table,"Key":{"pk":{"S":"victim"}}}),
        )
        .await,
    );
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"victim"}})).await,
        None
    );
    for (key, message) in [
        (
            json!({"BS":["eg==","AQ==","AQ=="]}),
            "1 validation error detected: One or more parameter values were invalid: Input \
             collection [\"AQ==\",\"eg==\",\"AQ==\"]of type BS contains duplicates.",
        ),
        (
            json!({"NS":["50","3","7","3"]}),
            "1 validation error detected: One or more parameter values were invalid: Input \
             collection contains duplicates.",
        ),
    ] {
        assert_validation(
            &call(
                &store,
                "DeleteItem",
                json!({"TableName":table,"Key":{"pk":key}}),
            )
            .await,
            message,
        );
    }
    assert_eq!(
        get(&store, &table, json!({"pk":{"S":"control"}})).await,
        Some(control)
    );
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
    for (key, value) in [
        ("ok-ss", json!({"SS":["","a"]})),
        ("ok-bs", json!({"BS":["","YQ=="]})),
    ] {
        let item = json!({"pk":{"S":key},"s":value});
        assert_ok(put(&store, &table, item.clone()).await);
        assert_eq!(
            get(&store, &table, json!({"pk":{"S":key}})).await,
            Some(item)
        );
    }
    for (key, value, message) in [
        (
            "ss-two-empty",
            json!({"SS":["",""]}),
            "1 validation error detected: One or more parameter values were invalid: Input \
             collection [\"\", \"\"] contains duplicates.",
        ),
        (
            "bs-two-empty",
            json!({"BS":["",""]}),
            "1 validation error detected: One or more parameter values were invalid: Input \
             collection [\"\",\"\"]of type BS contains duplicates.",
        ),
    ] {
        assert_validation(
            &put(&store, &table, json!({"pk":{"S":key},"s":value})).await,
            message,
        );
        assert_eq!(get(&store, &table, json!({"pk":{"S":key}})).await, None);
    }
    store.finish().await;
}

/// check_scan_filter_list_index_paths_under_or_and_attribute_type_on_nested_paths.py.
#[tokio::test]
async fn given_original_nested_lists_and_maps_when_scan_uses_index_paths_or_type_functions_then_exact_rows_match()
 {
    let store = TestStore::new().await;
    let table = crate::test_support::unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}]})).await);
    let items = [
        json!({"id":{"S":"i1"},"tags":{"L":[{"S":"x"},{"S":"y"}]},"meta":{"M":{"created":{"S":"2024"}}}}),
        json!({"id":{"S":"i2"},"tags":{"L":[{"S":"y"},{"S":"x"}]},"meta":{"M":{"created":{"N":"5"}}}}),
        json!({"id":{"S":"i3"},"tags":{"L":[{"S":"z"}]},"meta":{"M":{"created":{"BOOL":true}}}}),
        json!({"id":{"S":"i4"},"tags":{"L":[]},"meta":{"M":{"created":{"S":"2024"}}}}),
        json!({"id":{"S":"i5"},"tags":{"L":[{"S":"y"}]},"meta":{"M":{"other":{"S":"1"}}}}),
    ];
    let writes: Vec<_> = items
        .iter()
        .map(|item| json!({"PutRequest":{"Item":item}}))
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
    let baseline = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(
        crate::aws_behavioral_sparse_status_tests::ids(baseline["Items"].as_array().unwrap()),
        vec!["i1", "i2", "i3", "i4", "i5"]
    );
    for (expression, values, want) in [
        (
            "tags[0] = :x OR tags[1] = :x",
            json!({":x":{"S":"x"}}),
            vec!["i1", "i2"],
        ),
        (
            "attribute_type(meta.created, :t)",
            json!({":t":{"S":"S"}}),
            vec!["i1", "i4"],
        ),
        (
            "attribute_type(meta.created, :t)",
            json!({":t":{"S":"N"}}),
            vec!["i2"],
        ),
        (
            "attribute_type(meta.created, :t)",
            json!({":t":{"S":"BOOL"}}),
            vec!["i3"],
        ),
        (
            "attribute_type(tags[0], :t)",
            json!({":t":{"S":"S"}}),
            vec!["i1", "i2", "i3", "i5"],
        ),
    ] {
        let page=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":expression,"ExpressionAttributeValues":values})).await);
        assert_eq!(
            crate::aws_behavioral_sparse_status_tests::ids(page["Items"].as_array().unwrap()),
            want
        );
        assert_eq!(page["ScannedCount"], 5);
    }
    assert_eq!(
        get(&store, &table, json!({"id":{"S":"i3"}})).await,
        Some(items[2].clone())
    );
    store.finish().await;
}

/// check_put_item_replacing_an_item_streams_the_dropped_attributes_only_in_the_old_image.py;
/// check_update_item_on_an_absent_key_streams_an_insert_then_a_modify.py.
#[tokio::test]
async fn given_original_replacement_and_update_items_when_written_then_public_stream_images_preserve_each_transition()
 {
    let store = TestStore::new().await;
    for view in ["NEW_AND_OLD_IMAGES", "NEW_IMAGE"] {
        let table = crate::test_support::unique_table_name().as_ref().to_owned();
        let created=assert_ok(call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"StreamSpecification":{"StreamEnabled":true,"StreamViewType":view}})).await);
        let arn = created["TableDescription"]["LatestStreamArn"]
            .as_str()
            .unwrap();
        let (key, images) = if view == "NEW_AND_OLD_IMAGES" {
            let key = json!({"id":{"S":"reg-req-replace-001"}});
            let first = json!({"id":key["id"],"state":{"S":"BUFFER"},"owner":{"S":"Flint"},"buffer_expires_at":{"N":"1700000300"}});
            let second = json!({"id":key["id"],"state":{"S":"IN_PROGRESS"}});
            let third = json!({"id":key["id"],"note":{"S":"requeued"}});
            assert_ok(put(&store, &table, first.clone()).await);
            assert_ok(put(&store, &table, second.clone()).await);
            assert_eq!(get(&store, &table, key.clone()).await, Some(second.clone()));
            assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE #s SET note = :n","ExpressionAttributeNames":{"#s":"state"},"ExpressionAttributeValues":{":n":{"S":"requeued"}}})).await);
            assert_eq!(get(&store, &table, key.clone()).await, Some(third.clone()));
            (key, vec![first, second, third])
        } else {
            let key = json!({"id":{"S":"bat-req-upsert-001"}});
            let mut request = json!({"TableName":table,"Key":key,"UpdateExpression":"SET #s = :s ADD attempts :one","ExpressionAttributeNames":{"#s":"state"},"ExpressionAttributeValues":{":s":{"S":"BUFFER"},":one":{"N":"1"}},"ReturnValues":"ALL_OLD"});
            let first_reply = assert_ok(call(&store, "UpdateItem", request.clone()).await);
            assert!(first_reply.get("Attributes").is_none());
            request["ExpressionAttributeValues"][":s"] = json!({"S":"IN_PROGRESS"});
            request.as_object_mut().unwrap().remove("ReturnValues");
            assert_ok(call(&store, "UpdateItem", request).await);
            let first = json!({"id":key["id"],"state":{"S":"BUFFER"},"attempts":{"N":"1"}});
            let second = json!({"id":key["id"],"state":{"S":"IN_PROGRESS"},"attempts":{"N":"2"}});
            assert_eq!(get(&store, &table, key.clone()).await, Some(second.clone()));
            (key, vec![first, second])
        };
        store.wait_until_changes_are_readable().await;
        let records = crate::table_history_retention_tests::read_standard(&store, arn)
            .await
            .unwrap();
        assert_eq!(records.len(), images.len());
        for (index, record) in records.iter().enumerate() {
            let record = serde_json::to_value(record).unwrap();
            assert_eq!(
                record["eventName"],
                if index == 0 { "INSERT" } else { "MODIFY" }
            );
            assert_eq!(record["dynamodb"]["Keys"], key);
            assert_eq!(record["dynamodb"]["NewImage"], images[index]);
            if index == 0 || view == "NEW_IMAGE" {
                assert!(record["dynamodb"].get("OldImage").is_none());
            } else {
                assert_eq!(record["dynamodb"]["OldImage"], images[index - 1]);
            }
        }
    }
    store.finish().await;
}

/// check_update_item_add_decimal_arithmetic_precision.py;
/// check_update_item_set_decimal_arithmetic_updated_old_new.py.
#[tokio::test]
async fn given_original_decimal_balances_when_added_or_set_arithmetically_then_exact_results_and_selected_images_survive()
 {
    let store = TestStore::new().await;
    let table = pk_table(&store).await;
    for (key, initial, steps) in [
        (
            "dec-add-frac",
            "100.53".to_owned(),
            vec![
                ("ADD bal :v", "25.34", "ALL_NEW", "125.87", "125.87"),
                ("ADD bal :v", "-50.12", "ALL_NEW", "75.75", "75.75"),
            ],
        ),
        (
            "dec-add-38digits",
            format!("{}0", "1".repeat(37)),
            vec![(
                "ADD bal :v",
                "1",
                "ALL_NEW",
                "11111111111111111111111111111111111111",
                "11111111111111111111111111111111111111",
            )],
        ),
        (
            "dec-set-arith",
            "12.53".to_owned(),
            vec![
                (
                    "SET bal = bal + :v",
                    "3.33",
                    "UPDATED_NEW",
                    "15.86",
                    "15.86",
                ),
                (
                    "SET bal = bal - :v",
                    "1.08",
                    "UPDATED_OLD",
                    "15.86",
                    "14.78",
                ),
            ],
        ),
    ] {
        let key = json!({"pk":{"S":key}});
        assert_ok(put(&store, &table, json!({"pk":key["pk"],"bal":{"N":initial}})).await);
        for (expression, operand, return_values, returned, stored) in steps {
            let response=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":expression,"ExpressionAttributeValues":{":v":{"N":operand}},"ReturnValues":return_values})).await);
            let expected = if return_values == "ALL_NEW" {
                json!({"pk":key["pk"],"bal":{"N":returned}})
            } else {
                json!({"bal":{"N":returned}})
            };
            assert_eq!(response["Attributes"], expected);
            assert_eq!(
                get(&store, &table, key.clone()).await,
                Some(json!({"pk":key["pk"],"bal":{"N":stored}}))
            );
        }
    }
    store.finish().await;
}
