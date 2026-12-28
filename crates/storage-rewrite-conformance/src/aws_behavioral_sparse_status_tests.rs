//! Original six-item status estate from check_ddb_sfa_* source scripts.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{assert_ok, call, get, put},
    test_support::{TestStore, unique_table_name},
};

pub(super) fn seed_items() -> Vec<Value> {
    serde_json::from_str(include_str!("../fixtures/aws_sparse_status_items.json")).unwrap()
}

async fn seed(store: &TestStore, table: &str, items: Vec<Value>) {
    let requests: Vec<Value> = items
        .into_iter()
        .map(|item| json!({"PutRequest":{"Item":item}}))
        .collect();
    assert_eq!(
        assert_ok(
            call(
                store,
                "BatchWriteItem",
                json!({"RequestItems":{table:requests}})
            )
            .await
        )["UnprocessedItems"],
        json!({})
    );
}

pub(super) async fn table(store: &TestStore, items: Vec<Value>) -> String {
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"N"}]})).await);
    seed(store, &table, items).await;
    table
}

pub(super) fn ids(items: &[Value]) -> Vec<String> {
    let mut ids: Vec<String> = items
        .iter()
        .map(|i| i["id"]["S"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    ids
}

pub(super) async fn scan(
    store: &TestStore,
    table: &str,
    options: Value,
) -> (Vec<Value>, u64, u64, usize) {
    let mut request = json!({"TableName":table,"ConsistentRead":true});
    request
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    let (mut items, mut count, mut scanned, mut pages) = (Vec::new(), 0, 0, 0);
    loop {
        let page = assert_ok(call(store, "Scan", request.clone()).await);
        let read = page["ScannedCount"].as_u64().unwrap();
        let returned = page["Count"].as_u64().unwrap();
        assert!(returned <= read);
        if let Some(limit) = request.get("Limit") {
            assert!(read <= limit.as_u64().unwrap());
        }
        items.extend(page["Items"].as_array().unwrap().iter().cloned());
        count += returned;
        scanned += read;
        pages += 1;
        if let Some(key) = page.get("LastEvaluatedKey") {
            request["ExclusiveStartKey"] = key.clone();
        } else {
            break;
        }
    }
    (items, count, scanned, pages)
}

fn filter(expression: &str) -> Value {
    json!({"FilterExpression":expression,"ExpressionAttributeNames":{"#a":"status"}})
}

/// check_ddb_sfa_attribute_exists_name_is_case_sensitive.py;
/// check_ddb_sfa_attribute_exists_on_the_key_attributes_matches_every_item.py;
/// check_ddb_sfa_attribute_exists_scan_returns_only_items_carrying_the_attribute.py;
/// check_ddb_sfa_attribute_not_exists_scan_is_the_exact_complement.py;
/// check_ddb_sfa_filter_on_an_unprojected_attribute_still_narrows_the_scan.py;
/// check_ddb_sfa_limit_bounds_the_items_examined_before_the_attribute_filter.
/// py; check_ddb_sfa_reseeding_the_six_items_is_idempotent_under_the_filter.py;
/// check_ddb_sfa_sparse_items_omit_the_attribute_on_read.py;
/// check_ddb_sfa_seeded_table_declares_only_its_key_attributes.py.
#[tokio::test]
async fn given_six_original_sparse_items_when_filtered_projected_paged_or_reseeded_then_exact_items_and_counts_survive()
 {
    let store = TestStore::new().await;
    let table = table(&store, seed_items()).await;
    let seeds = seed_items();
    let all = ids(&seeds);
    let with = ids(&seeds
        .iter()
        .filter(|i| i.get("status").is_some())
        .cloned()
        .collect::<Vec<_>>());
    let without = ids(&seeds
        .iter()
        .filter(|i| i.get("status").is_none())
        .cloned()
        .collect::<Vec<_>>());
    for _ in 0..2 {
        let (items, count, scanned, _) = scan(&store, &table, json!({})).await;
        assert_eq!((count, scanned), (6, 6));
        assert_eq!(ids(&items), all);
        for item in items {
            assert!(seeds.contains(&item));
        }
        seed(&store, &table, seed_items()).await;
    }
    for item in &seeds {
        assert_eq!(
            get(
                &store,
                &table,
                json!({"id":item["id"],"timestamp":item["timestamp"]})
            )
            .await,
            Some(item.clone())
        );
    }
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    assert_eq!(
        desc["KeySchema"],
        json!([{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}])
    );
    let mut definitions = desc["AttributeDefinitions"].as_array().unwrap().clone();
    definitions.sort_by_key(|d| d["AttributeName"].as_str().unwrap().to_owned());
    assert_eq!(definitions,json!([{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"N"}]).as_array().unwrap().clone());
    assert_eq!(desc["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST");
    for name in [
        "GlobalSecondaryIndexes",
        "LocalSecondaryIndexes",
        "StreamSpecification",
    ] {
        assert!(desc.get(name).is_none());
    }
    let sparse = &seeds[3];
    let projected=assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":{"id":sparse["id"],"timestamp":sparse["timestamp"]},"ProjectionExpression":"id, #a","ExpressionAttributeNames":{"#a":"status"},"ConsistentRead":true})).await);
    assert_eq!(projected["Item"], json!({"id":sparse["id"]}));
    for (expression, want) in [
        ("attribute_exists(#a)", &with),
        ("attribute_not_exists(#a)", &without),
        ("NOT attribute_exists(#a)", &without),
    ] {
        let (items, count, scanned, _) = scan(&store, &table, filter(expression)).await;
        assert_eq!(ids(&items), *want);
        assert_eq!(count, want.len() as u64);
        assert_eq!(scanned, 6);
        for item in &items {
            assert!(seeds.contains(item));
        }
    }
    for spelling in ["Status", "STATUS"] {
        let (items,count,scanned,_)=scan(&store,&table,json!({"FilterExpression":"attribute_exists(#a)","ExpressionAttributeNames":{"#a":spelling}})).await;
        assert!(items.is_empty());
        assert_eq!((count, scanned), (0, 6));
    }
    for (expression, names) in [
        ("attribute_exists(id)", json!({})),
        ("attribute_exists(#t)", json!({"#t":"timestamp"})),
        ("attribute_not_exists(id)", json!({})),
    ] {
        let mut options = json!({"FilterExpression":expression});
        if names != json!({}) {
            options["ExpressionAttributeNames"] = names;
        }
        let (items, _, scanned, _) = scan(&store, &table, options).await;
        assert_eq!(scanned, 6);
        assert_eq!(
            ids(&items),
            if expression.starts_with("attribute_not") {
                vec![]
            } else {
                all.clone()
            }
        );
    }
    let mut options = filter("attribute_exists(#a)");
    options["ProjectionExpression"] = json!("id");
    let (items, _, _, _) = scan(&store, &table, options).await;
    assert_eq!(ids(&items), with);
    assert!(items.iter().all(|i| i.as_object().unwrap().len() == 1));
    let mut options = filter("attribute_exists(#a)");
    options["Limit"] = json!(2);
    let (items, count, scanned, pages) = scan(&store, &table, options).await;
    assert_eq!(ids(&items), with);
    assert_eq!((count, scanned), (3, 6));
    assert!(pages >= 3);
    store.finish().await;
}

/// check_ddb_sfa_contains_on_status_also_matches_inactive_unlike_equality.py;
/// check_ddb_sfa_ordered_comparisons_on_a_missing_attribute_are_false_unlike_not_equal.py.
#[tokio::test]
async fn given_sparse_status_values_when_compared_or_searched_then_missing_values_follow_each_operator()
 {
    let store = TestStore::new().await;
    let table = table(&store, seed_items()).await;
    for (expression, value, want) in [
        ("#a = :v", "active", vec!["user-001", "user-003"]),
        (
            "contains(#a, :v)",
            "active",
            vec!["user-001", "user-002", "user-003"],
        ),
        ("begins_with(#a, :v)", "activ", vec!["user-001", "user-003"]),
        ("#a = :v", "activ", vec![]),
        ("#a < :v OR #a > :v", "active", vec!["user-002"]),
        (
            "#a <> :v",
            "active",
            vec!["user-002", "website-001", "website-002", "website-003"],
        ),
        (
            "NOT (#a < :v OR #a > :v)",
            "active",
            vec![
                "user-001",
                "user-003",
                "website-001",
                "website-002",
                "website-003",
            ],
        ),
    ] {
        let mut options = filter(expression);
        options["ExpressionAttributeValues"] = json!({":v":{"S":value}});
        let (items, _, scanned, _) = scan(&store, &table, options).await;
        assert_eq!(ids(&items), want, "{expression}");
        assert_eq!(scanned, 6);
    }
    store.finish().await;
}

/// check_ddb_sfa_attribute_type_splits_the_attribute_exists_set_by_type.py;
/// check_ddb_sfa_empty_string_attribute_satisfies_attribute_exists.py;
/// check_ddb_sfa_null_typed_attribute_satisfies_attribute_exists.py.
#[tokio::test]
async fn given_null_empty_string_or_number_status_when_filtered_then_presence_and_type_are_distinct()
 {
    let store = TestStore::new().await;
    for (id, stamp, status, type_name) in [
        ("user-004", "1700000006", json!({"NULL":true}), "NULL"),
        ("user-005", "1700000007", json!({"S":""}), "S"),
        ("user-006", "1700000008", json!({"N":"1"}), "N"),
    ] {
        let table = table(&store, seed_items()).await;
        let extra = json!({"id":{"S":id},"timestamp":{"N":stamp},"status":status});
        assert_ok(put(&store, &table, extra.clone()).await);
        assert_eq!(
            get(
                &store,
                &table,
                json!({"id":{"S":id},"timestamp":{"N":stamp}})
            )
            .await,
            Some(extra)
        );
        let (have, _, scanned, _) = scan(&store, &table, filter("attribute_exists(#a)")).await;
        let mut want = vec!["user-001", "user-002", "user-003", id];
        want.sort();
        assert_eq!(ids(&have), want);
        assert_eq!(scanned, 7);
        let mut typed = filter("attribute_type(#a, :t)");
        typed["ExpressionAttributeValues"] = json!({":t":{"S":type_name}});
        let (items, _, _, _) = scan(&store, &table, typed).await;
        assert_eq!(
            ids(&items),
            if type_name == "S" {
                want.clone()
            } else {
                vec![id]
            }
        );
        let mut exact = filter(if type_name == "S" {
            "size(#a) = :v"
        } else {
            "#a = :v"
        });
        exact["ExpressionAttributeValues"] =
            json!({":v":if type_name=="S" {json!({"N":"0"})} else {status}});
        assert_eq!(ids(&scan(&store, &table, exact).await.0), vec![id]);
        assert_eq!(
            ids(&scan(&store, &table, filter("attribute_not_exists(#a)"))
                .await
                .0),
            vec!["website-001", "website-002", "website-003"]
        );
    }
    store.finish().await;
}

pub(super) fn status_items() -> Vec<Value> {
    serde_json::from_str(include_str!("../fixtures/aws_status_scan_items.json")).unwrap()
}

/// check_ddb_ss_and_binds_tighter_than_or_in_filter_expressions.py;
/// check_ddb_ss_not_binds_tighter_than_and_in_filter_expressions.py;
/// check_ddb_ss_score_equality_filter_matches_every_spelling_of_the_number.py;
/// check_ddb_ss_size_function_filters_on_string_length.py;
/// check_ddb_ss_string_filter_comparisons_order_by_bytes_with_prefix_first.py;
/// check_ddb_ss_string_functions_are_case_sensitive.py.
#[tokio::test]
async fn given_original_five_status_items_when_filtered_then_precedence_numeric_values_and_string_boundaries_match()
 {
    let store = TestStore::new().await;
    let table = table(&store, status_items()).await;
    let mut cases = vec![
        (
            json!({"FilterExpression":"#s = :su OR #s = :p AND score > :n","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":su":{"S":"suspended"},":p":{"S":"pending"},":n":{"N":"80"}}}),
            vec!["user-004"],
        ),
        (
            json!({"FilterExpression":"(#s = :su OR #s = :p) AND score > :n","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":su":{"S":"suspended"},":p":{"S":"pending"},":n":{"N":"80"}}}),
            vec![],
        ),
        (
            json!({"FilterExpression":"#s = :a AND #c = :pr","ExpressionAttributeNames":{"#s":"status","#c":"category"},"ExpressionAttributeValues":{":a":{"S":"active"},":pr":{"S":"premium"}}}),
            vec!["user-001", "user-005"],
        ),
        (
            json!({"FilterExpression":"score IN (:x, :y)","ExpressionAttributeValues":{":x":{"N":"92.00"},":y":{"N":"4.5e1"}}}),
            vec!["user-004", "user-005"],
        ),
        (
            json!({"FilterExpression":"score = :v","ExpressionAttributeValues":{":v":{"N":"9.5"}}}),
            vec![],
        ),
    ];
    for expression in [
        "NOT #s = :a AND #c = :b",
        "#c = :b AND NOT #s = :a",
        "NOT (#s = :a AND #c = :b)",
    ] {
        cases.push((json!({"FilterExpression":expression,"ExpressionAttributeNames":{"#s":"status","#c":"category"},"ExpressionAttributeValues":{":a":{"S":"active"},":b":{"S":"basic"}}}),if expression=="NOT (#s = :a AND #c = :b)" {vec!["user-001","user-002","user-003","user-004","user-005"]} else {vec!["user-002","user-004"]}));
    }
    for spelling in ["95", "95.0", "095", "9.5E1", "95.000"] {
        cases.push((json!({"FilterExpression":"score = :v","ExpressionAttributeValues":{":v":{"N":spelling}}}),vec!["user-001"]));
    }
    for (operator, length, want) in [
        (">", 10, vec!["user-004", "user-005"]),
        ("=", 8, vec!["user-001"]),
    ] {
        cases.push((json!({"FilterExpression":format!("size(#n) {operator} :l"),"ExpressionAttributeNames":{"#n":"name"},"ExpressionAttributeValues":{":l":{"N":length.to_string()}}}),want));
    }
    for (expression, attribute, values, want) in [
        (
            "#x BETWEEN :lo AND :hi",
            "name",
            json!({":lo":{"S":"A"},":hi":{"S":"C"}}),
            vec!["user-003", "user-004"],
        ),
        (
            "#x < :lo",
            "name",
            json!({":lo":{"S":"a"}}),
            vec!["user-001", "user-002", "user-003", "user-004", "user-005"],
        ),
        ("#x >= :lo", "name", json!({":lo":{"S":"j"}}), vec![]),
        (
            "#x >= :lo",
            "email",
            json!({":lo":{"S":"j"}}),
            vec!["user-001", "user-002"],
        ),
        (
            "#x > :lo",
            "status",
            json!({":lo":{"S":"inactive"}}),
            vec!["user-003", "user-004"],
        ),
    ] {
        cases.push((json!({"FilterExpression":expression,"ExpressionAttributeNames":{"#x":attribute},"ExpressionAttributeValues":values}),want));
    }
    for (expression, attribute, value, want) in [
        (
            "begins_with(#a, :v)",
            "name",
            "J",
            vec!["user-001", "user-002"],
        ),
        ("begins_with(#a, :v)", "name", "j", vec![]),
        (
            "begins_with(#a, :v)",
            "email",
            "j",
            vec!["user-001", "user-002"],
        ),
        (
            "contains(#a, :v)",
            "name",
            "o",
            vec!["user-001", "user-003", "user-004"],
        ),
    ] {
        cases.push((json!({"FilterExpression":expression,"ExpressionAttributeNames":{"#a":attribute},"ExpressionAttributeValues":{":v":{"S":value}}}),want));
    }
    for (options, want) in cases {
        let (items, count, scanned, _) = scan(&store, &table, options.clone()).await;
        assert_eq!(ids(&items), want, "{options}");
        assert_eq!((count, scanned), (want.len() as u64, 5));
    }
    let key = json!({"id":{"S":"user-003"},"timestamp":{"N":"1700000002"}});
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"SET score = :v","ExpressionAttributeValues":{":v":{"N":"78.000"}}})).await);
    assert_eq!(
        get(&store, &table, key).await.unwrap()["score"],
        json!({"N":"78"})
    );
    store.finish().await;
}

/// check_ddb_ss_get_item_normalises_a_numeric_sort_key.py;
/// check_ddb_ss_batch_get_item_resolves_a_respelled_numeric_sort_key.py;
/// check_ddb_ss_filtered_scan_stops_at_the_unfiltered_scan_position.py;
/// check_ddb_ss_select_count_scan_resumes_from_an_item_scan_page_token.py.
#[tokio::test]
async fn given_original_five_items_when_keys_are_respelled_or_page_filters_change_then_items_and_scan_position_survive()
 {
    let store = TestStore::new().await;
    let seeds = status_items();
    let table = table(&store, seeds.clone()).await;
    assert_eq!(
        get(
            &store,
            &table,
            json!({"id":{"S":"user-001"},"timestamp":{"N":"1700000000.0"}})
        )
        .await,
        Some(seeds[0].clone())
    );
    let mut keys: Vec<Value> = seeds
        .iter()
        .map(|i| json!({"id":i["id"],"timestamp":i["timestamp"]}))
        .collect();
    keys[2]["timestamp"] = json!({"N":"1700000002.0"});
    let batch = assert_ok(
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":keys,"ConsistentRead":true}}}),
        )
        .await,
    );
    assert_eq!(batch["UnprocessedKeys"], json!({}));
    let returned = batch["Responses"][&table].as_array().unwrap();
    assert_eq!(ids(returned), ids(&seeds));
    for item in returned {
        assert!(seeds.contains(item));
    }
    let first = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true,"Limit":2}),
        )
        .await,
    );
    assert_eq!(
        (first["Count"].as_u64(), first["ScannedCount"].as_u64()),
        (Some(2), Some(2))
    );
    let items = first["Items"].as_array().unwrap();
    let last = items.last().unwrap();
    let token = &first["LastEvaluatedKey"];
    assert_eq!(
        *token,
        json!({"id":last["id"],"timestamp":last["timestamp"]})
    );
    let dropped = &last["status"];
    let options = json!({"FilterExpression":"#s <> :x","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":x":dropped}});
    let mut filtered_request = json!({"TableName":table,"ConsistentRead":true,"Limit":2});
    filtered_request
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    let filtered = assert_ok(call(&store, "Scan", filtered_request).await);
    assert_eq!(filtered["LastEvaluatedKey"], *token);
    assert_eq!(filtered["ScannedCount"], 2);
    assert_eq!(
        filtered["Items"],
        json!(
            items
                .iter()
                .filter(|i| i["status"] != *dropped)
                .collect::<Vec<_>>()
        )
    );
    let (rest, count, scanned, _) = scan(&store, &table, json!({"ExclusiveStartKey":token})).await;
    assert_eq!((count, scanned), (3, 3));
    let mut together = items.clone();
    together.extend(rest.clone());
    assert_eq!(ids(&together), ids(&seeds));
    let mut tail_options = options;
    tail_options["ExclusiveStartKey"] = token.clone();
    assert_eq!(
        ids(&scan(&store, &table, tail_options).await.0),
        ids(&rest
            .iter()
            .filter(|i| i["status"] != *dropped)
            .cloned()
            .collect::<Vec<_>>())
    );
    let counted=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT","ExclusiveStartKey":token})).await);
    assert_eq!(counted["Count"], 3);
    assert_eq!(counted["ScannedCount"], 3);
    assert!(counted.get("Items").is_none());
    assert!(counted.get("LastEvaluatedKey").is_none());
    let active = rest
        .iter()
        .filter(|i| i["status"] == json!({"S":"active"}))
        .count();
    let counted=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT","ExclusiveStartKey":token,"FilterExpression":"#s = :a","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":a":{"S":"active"}}})).await);
    assert_eq!(counted["Count"], active);
    assert_eq!(counted["ScannedCount"], 3);
    store.finish().await;
}

/// check_ddb_sfa_remove_on_an_absent_key_is_a_no_op_unlike_set.py.
#[tokio::test]
async fn given_original_sparse_estate_when_removing_absent_attribute_or_setting_new_status_then_only_set_creates_an_item()
 {
    let store = TestStore::new().await;
    let table = table(&store, seed_items()).await;
    let ghost = json!({"id":{"S":"user-004"},"timestamp":{"N":"1700000006"}});
    let written = json!({"id":{"S":"user-005"},"timestamp":{"N":"1700000007"}});
    for key in [&ghost, &written] {
        assert_eq!(get(&store, &table, key.clone()).await, None);
    }
    let removed=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":ghost,"UpdateExpression":"REMOVE #a","ExpressionAttributeNames":{"#a":"status"},"ReturnValues":"ALL_NEW"})).await);
    assert!(removed.get("Attributes").is_none());
    assert_eq!(get(&store, &table, ghost).await, None);
    let want = json!({"id":written["id"],"timestamp":written["timestamp"],"status":{"S":"ghost"}});
    let created=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":written,"UpdateExpression":"SET #a = :v","ConditionExpression":"attribute_not_exists(#k)","ExpressionAttributeNames":{"#a":"status","#k":"id"},"ExpressionAttributeValues":{":v":{"S":"ghost"}},"ReturnValues":"ALL_NEW"})).await);
    assert_eq!(created["Attributes"], want);
    assert_eq!(get(&store, &table, written).await, Some(want));
    let (have, _, scanned, _) = scan(&store, &table, filter("attribute_exists(#a)")).await;
    assert_eq!(
        ids(&have),
        vec!["user-001", "user-002", "user-003", "user-005"]
    );
    assert_eq!(scanned, 7);
    let (lack, _, scanned, _) = scan(&store, &table, filter("attribute_not_exists(#a)")).await;
    assert_eq!(
        ids(&lack),
        vec!["website-001", "website-002", "website-003"]
    );
    assert_eq!(scanned, 7);
    store.finish().await;
}

/// check_ddb_ss_aliased_dotted_attribute_name_projects_the_top_level_attribute.
/// py; check_ddb_ss_dotted_attribute_name_differs_from_the_nested_path.py.
#[tokio::test]
async fn given_original_five_items_when_dotted_attribute_or_nested_path_is_used_then_each_resolves_its_own_stored_value()
 {
    let store = TestStore::new().await;
    let seeds = status_items();
    let table = table(&store, seeds.clone()).await;
    for (index, name, value) in [
        (1, "tier.previous", json!({"S":"gold"})),
        (3, "tier", json!({"M":{"previous":{"S":"silver"}}})),
    ] {
        let item = &seeds[index];
        assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":{"id":item["id"],"timestamp":item["timestamp"]},"UpdateExpression":"SET #a = :v","ExpressionAttributeNames":{"#a":name},"ExpressionAttributeValues":{":v":value}})).await);
    }
    let stored = get(
        &store,
        &table,
        json!({"id":seeds[1]["id"],"timestamp":seeds[1]["timestamp"]}),
    )
    .await
    .unwrap();
    assert_eq!(stored["tier.previous"], json!({"S":"gold"}));
    assert!(stored.get("tier").is_none());
    for (expression, names, index, expected) in [
        (
            "id, #tp",
            json!({"#tp":"tier.previous"}),
            1,
            json!({"tier.previous":{"S":"gold"}}),
        ),
        (
            "id, #t.#p",
            json!({"#t":"tier","#p":"previous"}),
            3,
            json!({"tier":{"M":{"previous":{"S":"silver"}}}}),
        ),
    ] {
        let (items, count, _, _) = scan(
            &store,
            &table,
            json!({"ProjectionExpression":expression,"ExpressionAttributeNames":names}),
        )
        .await;
        assert_eq!(count, 5);
        for mut item in items {
            let id = item.as_object_mut().unwrap().remove("id").unwrap();
            assert_eq!(
                item,
                if id == seeds[index]["id"] {
                    expected.clone()
                } else {
                    json!({})
                }
            );
        }
    }
    let mut augmented = seeds.clone();
    for item in &mut augmented {
        if item["status"] == json!({"S":"active"}) {
            item["contact.email"] = item["email"].clone();
        }
        if item["status"] == json!({"S":"inactive"}) {
            item["contact"] = json!({"M":{"email":item["email"]}});
        }
    }
    seed(&store, &table, augmented.clone()).await;
    for (expression, names, values, want) in [
        (
            "attribute_exists(#d)",
            json!({"#d":"contact.email"}),
            json!({}),
            vec!["user-001", "user-005"],
        ),
        (
            "attribute_exists(#c.#e)",
            json!({"#c":"contact","#e":"email"}),
            json!({}),
            vec!["user-002"],
        ),
        (
            "attribute_type(#d, :t)",
            json!({"#d":"contact.email"}),
            json!({":t":{"S":"S"}}),
            vec!["user-001", "user-005"],
        ),
        (
            "attribute_type(#c, :t)",
            json!({"#c":"contact"}),
            json!({":t":{"S":"M"}}),
            vec!["user-002"],
        ),
    ] {
        let mut options = json!({"FilterExpression":expression,"ExpressionAttributeNames":names});
        if values != json!({}) {
            options["ExpressionAttributeValues"] = values;
        }
        assert_eq!(ids(&scan(&store, &table, options).await.0), want);
    }
    for (index, expression, names, want) in [
        (
            0,
            "#d",
            json!({"#d":"contact.email"}),
            json!({"contact.email":augmented[0]["email"]}),
        ),
        (
            1,
            "#c.#e",
            json!({"#c":"contact","#e":"email"}),
            json!({"contact":{"M":{"email":augmented[1]["email"]}}}),
        ),
    ] {
        let item = &augmented[index];
        let page=assert_ok(call(&store,"GetItem",json!({"TableName":table,"Key":{"id":item["id"],"timestamp":item["timestamp"]},"ConsistentRead":true,"ProjectionExpression":expression,"ExpressionAttributeNames":names})).await);
        assert_eq!(page["Item"], want);
    }
    store.finish().await;
}

#[tokio::test]
async fn given_absent_keys_with_stream_and_key_index_when_remove_only_runs_alone_or_transacted_then_no_item_index_entry_or_history_is_created()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    assert_ok(call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"id","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],"AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"N"}],"GlobalSecondaryIndexes":[{"IndexName":"ById","KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}],"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}})).await);
    let key = json!({"id":{"S":"ghost"},"timestamp":{"N":"1"}});
    let removed=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"REMOVE #a","ConditionExpression":"attribute_not_exists(id)","ExpressionAttributeNames":{"#a":"status"},"ReturnValues":"ALL_NEW"})).await);
    assert!(removed.get("Attributes").is_none());
    assert_eq!(get(&store, &table, key.clone()).await, None);
    let deleted=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":key,"UpdateExpression":"DELETE #a :v","ExpressionAttributeNames":{"#a":"status"},"ExpressionAttributeValues":{":v":{"SS":["z"]}},"ReturnValues":"ALL_NEW"})).await);
    assert!(deleted.get("Attributes").is_none());
    assert_eq!(get(&store, &table, key.clone()).await, None);
    let table_name = storage_types::TableName::new(&table);
    assert!(
        crate::image_retention_tests::table_records(&store, &table_name)
            .await
            .unwrap()
            .is_empty()
    );
    let control = json!({"id":{"S":"control"},"timestamp":{"N":"2"},"status":{"S":"kept"}});
    let other = json!({"id":{"S":"transaction-ghost"},"timestamp":{"N":"3"}});
    assert_ok(call(&store,"TransactWriteItems",json!({"TransactItems":[{"Update":{"TableName":table,"Key":other,"UpdateExpression":"REMOVE #a","ConditionExpression":"attribute_not_exists(id)","ExpressionAttributeNames":{"#a":"status"}}},{"Update":{"TableName":table,"Key":{"id":{"S":"transaction-delete-ghost"},"timestamp":{"N":"5"}},"UpdateExpression":"DELETE #a :v","ExpressionAttributeNames":{"#a":"status"},"ExpressionAttributeValues":{":v":{"SS":["z"]}}}},{"Put":{"TableName":table,"Item":control}}]})).await);
    assert_eq!(get(&store, &table, other).await, None);
    assert_eq!(
        get(
            &store,
            &table,
            json!({"id":control["id"],"timestamp":control["timestamp"]})
        )
        .await,
        Some(control.clone())
    );
    let indexed = crate::aws_behavioral_index_estate_tests::index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"ById"}),
        1,
    )
    .await;
    assert_eq!(indexed["Items"], json!([control]));
    store.wait_until_changes_are_readable().await;
    let history = crate::image_retention_tests::table_records(&store, &table_name)
        .await
        .unwrap();
    assert_eq!(history.len(), 1);
    // Empty update requests still create key-only rows, and REMOVE on an
    // existing row returns its unchanged ALL_NEW image.
    let no_actions = json!({"id":{"S":"no-actions"},"timestamp":{"N":"4"}});
    assert_ok(
        call(
            &store,
            "UpdateItem",
            json!({"TableName":table,"Key":no_actions}),
        )
        .await,
    );
    assert_eq!(
        get(&store, &table, no_actions.clone()).await,
        Some(no_actions)
    );
    let removed=assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":{"id":control["id"],"timestamp":control["timestamp"]},"UpdateExpression":"REMOVE absentAttribute","ReturnValues":"ALL_NEW"})).await);
    assert_eq!(removed["Attributes"], control);
    store.finish().await;
}

/// check_ddb_ss_in_operator_in_a_key_condition_rejected.py.
#[tokio::test]
async fn given_original_five_items_when_in_is_used_in_filter_or_key_condition_then_filter_selects_targets_and_query_refuses()
 {
    let store = TestStore::new().await;
    let table = table(&store, status_items()).await;
    let values = json!({":a":{"S":"user-002"},":b":{"S":"user-004"}});
    let (items, _, _, _) = scan(
        &store,
        &table,
        json!({"FilterExpression":"id IN (:a, :b)","ExpressionAttributeValues":values}),
    )
    .await;
    assert_eq!(ids(&items), vec!["user-002", "user-004"]);
    crate::aws_behavioral_item_a_tests::assert_validation(&call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"id IN (:a, :b)","ExpressionAttributeValues":values})).await,"Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression");
    let mut queried = Vec::new();
    for id in ["user-002", "user-004"] {
        let page=assert_ok(call(&store,"Query",json!({"TableName":table,"ConsistentRead":true,"KeyConditionExpression":"id = :a","ExpressionAttributeValues":{":a":{"S":id}}})).await);
        queried.extend(page["Items"].as_array().unwrap().iter().cloned());
    }
    assert_eq!(ids(&queried), vec!["user-002", "user-004"]);
    store.finish().await;
}

/// Supported expression/data controls from
/// check_ddb_ss_legacy_scan_filter_matches_filter_expression.py,
/// check_scan_filter_legacy_in_with_a_large_operand_list.py and
/// check_ddb_ss_cli_scan_pages_merge_into_the_solve_answer.py; legacy maps and
/// external CLI remain excluded.
#[tokio::test]
async fn given_original_five_status_items_when_modern_count_projection_and_paging_run_then_independent_controls_retain_exact_rows()
 {
    let store = TestStore::new().await;
    let seeds = status_items();
    let table = table(&store, seeds.clone()).await;
    let (items,count,scanned,_)=scan(&store,&table,json!({"FilterExpression":"#s IN (:a, :b)","ProjectionExpression":"id, #s","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":a":{"S":"inactive"},":b":{"S":"suspended"}}})).await;
    assert_eq!(ids(&items), vec!["user-002", "user-004"]);
    assert_eq!((count, scanned), (2, 5));
    assert!(items.iter().all(|i| i.as_object().unwrap().len() == 2));
    let page=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT","FilterExpression":"#s = :v","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":v":{"S":"active"}}})).await);
    assert_eq!(page["Count"], 2);
    assert_eq!(page["ScannedCount"], 5);
    let mut request = json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT","Limit":2});
    let mut counts = Vec::new();
    let mut scanned = 0;
    loop {
        let page = assert_ok(call(&store, "Scan", request.clone()).await);
        counts.push(page["Count"].as_u64().unwrap());
        scanned += page["ScannedCount"].as_u64().unwrap();
        assert!(page.get("Items").is_none());
        if let Some(key) = page.get("LastEvaluatedKey") {
            request["ExclusiveStartKey"] = key.clone();
            assert!(counts.len() <= 5);
        } else {
            break;
        }
    }
    assert_eq!(counts, vec![2, 2, 1]);
    assert_eq!(scanned, 5);
    let (projected, count, _, _) = scan(
        &store,
        &table,
        json!({"ProjectionExpression":"#s","ExpressionAttributeNames":{"#s":"status"}}),
    )
    .await;
    assert_eq!(count, 5);
    let mut statuses: Vec<String> = projected
        .iter()
        .map(|i| i["status"]["S"].as_str().unwrap().to_owned())
        .collect();
    statuses.sort();
    assert_eq!(
        statuses,
        vec!["active", "active", "inactive", "pending", "suspended"]
    );
    store.finish().await;
}

/// Supported expression controls from
/// check_ddb_sfa_legacy_scan_filter_not_null_and_null_match_the_expression_functions.
/// py.
#[tokio::test]
async fn given_original_sparse_binary_and_string_status_values_when_modern_filters_run_then_exact_matches_preserve_omitted_attributes()
 {
    let store = TestStore::new().await;
    let mut seeds = seed_items();
    for (index, binary) in ["AQ==", "Ag==", "Aw=="].into_iter().enumerate() {
        seeds[index]["token"] = json!({"B":binary});
    }
    let table = table(&store, seeds).await;
    for (expression, names, values, want) in [
        (
            "attribute_exists(#a)",
            json!({"#a":"status"}),
            json!({}),
            vec!["user-001", "user-002", "user-003"],
        ),
        (
            "attribute_not_exists(#a)",
            json!({"#a":"status"}),
            json!({}),
            vec!["website-001", "website-002", "website-003"],
        ),
        (
            "NOT (#a = :v)",
            json!({"#a":"status"}),
            json!({":v":{"S":"active"}}),
            vec!["user-002", "website-001", "website-002", "website-003"],
        ),
        (
            "attribute_exists(#a) AND NOT contains(#a, :v)",
            json!({"#a":"status"}),
            json!({":v":{"S":"in"}}),
            vec!["user-001", "user-003"],
        ),
        (
            "#t = :v",
            json!({"#t":"token"}),
            json!({":v":{"B":"Ag=="}}),
            vec!["user-002"],
        ),
        (
            "#t > :v",
            json!({"#t":"token"}),
            json!({":v":{"B":"AQ=="}}),
            vec!["user-002", "user-003"],
        ),
    ] {
        let mut options = json!({"FilterExpression":expression,"ExpressionAttributeNames":names});
        if values != json!({}) {
            options["ExpressionAttributeValues"] = values;
        }
        let (items, _, scanned, _) = scan(&store, &table, options).await;
        assert_eq!(ids(&items), want);
        assert_eq!(scanned, 6);
    }
    store.finish().await;
}
