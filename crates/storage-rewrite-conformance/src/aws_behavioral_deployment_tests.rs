//! Native controls from CloudFormation deployment workflows. Provisioning stays
//! outside this proof.
use serde_json::{Value, json};

use crate::{
    aws_behavioral_index_estate_tests::{create_estate, index_page, task_estate, workflow_estate},
    aws_behavioral_item_a_tests::{assert_ok, call, get, put},
    test_support::{TestStore, unique_table_name},
};

async fn describe(store: &TestStore, table: &str) -> Value {
    assert_ok(call(store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone()
}

async fn clear(store: &TestStore, table: &str, items: &[Value], keys: &[&str]) {
    for item in items {
        let key: serde_json::Map<String, Value> = keys
            .iter()
            .map(|name| ((*name).to_owned(), item[*name].clone()))
            .collect();
        assert_ok(call(store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    }
    let page = assert_ok(
        call(
            store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(page["Count"], 0);
    assert_eq!(page["Items"], json!([]));
}

/// check_deploy_cfn_table_duplicate_name_create_rejected.py;
/// check_deploy_cfn_table_put_get_roundtrip.py.
#[tokio::test]
async fn given_native_tables_when_duplicate_create_is_rejected_then_identity_survives_and_fresh_compound_table_roundtrips()
 {
    let store = TestStore::new().await;
    let table = unique_table_name().as_ref().to_owned();
    let create = json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]});
    assert_ok(call(&store, "CreateTable", create.clone()).await);
    let before = describe(&store, &table).await;
    assert_eq!(before["KeySchema"], create["KeySchema"]);
    let rejected=call(&store,"CreateTable",json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"otherpk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"otherpk","KeyType":"HASH"}]})).await;
    assert_eq!(
        rejected,
        (
            400,
            json!({"__type":"com.amazonaws.dynamodb.v20120810#ResourceInUseException","message":format!("Table already exists: {table}")})
        )
    );
    let after = describe(&store, &table).await;
    assert_eq!(after["KeySchema"], before["KeySchema"]);
    assert_eq!(after["TableId"], before["TableId"]);
    let fresh = unique_table_name().as_ref().to_owned();
    let mut control = create;
    control["TableName"] = json!(fresh);
    assert_ok(call(&store, "CreateTable", control).await);
    assert_eq!(describe(&store, &fresh).await["TableStatus"], "ACTIVE");
    let estate = json!({"create":{"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}]},"items":[]});
    let compound = create_estate(&store, &estate).await;
    let desc = describe(&store, &compound).await;
    assert_eq!(desc["TableStatus"], "ACTIVE");
    assert_eq!(desc["KeySchema"], estate["create"]["KeySchema"]);
    let item = json!({"pk":{"S":"customer#42"},"sk":{"S":"order#7"},"total":{"N":"129.50"},"items":{"SS":["widget","gadget"]}});
    assert_ok(put(&store, &compound, item).await);
    let read = get(
        &store,
        &compound,
        json!({"pk":{"S":"customer#42"},"sk":{"S":"order#7"}}),
    )
    .await
    .unwrap();
    assert_eq!(read["pk"], json!({"S":"customer#42"}));
    assert_eq!(read["sk"], json!({"S":"order#7"}));
    assert_eq!(
        read["total"]["N"].as_str().unwrap().parse::<f64>().unwrap(),
        129.5
    );
    let mut values = read["items"]["SS"].as_array().unwrap().clone();
    values.sort_by_key(|v| v.as_str().unwrap().to_owned());
    assert_eq!(
        values,
        json!(["gadget", "widget"]).as_array().unwrap().clone()
    );
    store.finish().await;
}

/// check_deploy_cfn_gsi_queryable_after_deploy.py.
#[tokio::test]
async fn given_include_index_when_three_items_are_written_then_query_returns_only_two_matching_projected_items()
 {
    let store = TestStore::new().await;
    let estate = json!({"create":{"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},{"AttributeName":"gsipk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"GlobalSecondaryIndexes":[{"IndexName":"gsi1","KeySchema":[{"AttributeName":"gsipk","KeyType":"HASH"}],"Projection":{"ProjectionType":"INCLUDE","NonKeyAttributes":["extra"]}}]},"items":[]});
    let table = create_estate(&store, &estate).await;
    let desc = describe(&store, &table).await;
    let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
    assert_eq!(indexes.len(), 1);
    assert_eq!(indexes[0]["IndexName"], "gsi1");
    assert_eq!(indexes[0]["IndexStatus"], "ACTIVE");
    for (n, group) in [(1, "group-a"), (2, "group-a"), (3, "group-b")] {
        assert_ok(put(&store,&table,json!({"pk":{"S":format!("p{n}")},"sk":{"S":format!("s{n}")},"gsipk":{"S":group},"extra":{"S":format!("projected-{n}")},"notprojected":{"S":format!("hidden-{n}")}})).await);
    }
    let page=index_page(&store,"Query",json!({"TableName":table,"IndexName":"gsi1","KeyConditionExpression":"gsipk = :v","ExpressionAttributeValues":{":v":{"S":"group-a"}}}),2).await;
    let mut pks = Vec::new();
    for item in page["Items"].as_array().unwrap() {
        pks.push(item["pk"]["S"].as_str().unwrap());
        let mut names: Vec<_> = item
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        names.sort();
        assert_eq!(names, vec!["extra", "gsipk", "pk", "sk"]);
        assert!(item.get("notprojected").is_none());
    }
    pks.sort();
    assert_eq!(pks, vec!["p1", "p2"]);
    assert_ok(call(&store, "DeleteTable", json!({"TableName":table})).await);
    let missing = call(&store, "DescribeTable", json!({"TableName":table})).await;
    assert_eq!(
        missing,
        (
            400,
            json!({"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","message":format!("Requested resource not found: Table: {table} not found")})
        )
    );
    store.finish().await;
}

/// check_e2e_ddb_gsi_scan_and_fetch_record_lifecycle.py;
/// check_e2e_ddb_wf_query_workflow_status_analysis_lifecycle.py.
#[tokio::test]
async fn given_original_task_and_workflow_estates_when_counted_queried_and_cleared_then_base_and_indexes_are_empty()
 {
    let store = TestStore::new().await;
    for estate in [task_estate(), workflow_estate()] {
        let mut empty = estate.clone();
        empty["items"] = json!([]);
        let table = create_estate(&store, &empty).await;
        assert_eq!(
            assert_ok(
                call(
                    &store,
                    "Scan",
                    json!({"TableName":table,"Select":"COUNT","ConsistentRead":true})
                )
                .await
            )["Count"],
            0
        );
        let items = estate["items"].as_array().unwrap();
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
        let count = assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"Select":"COUNT","ConsistentRead":true}),
            )
            .await,
        );
        assert_eq!(count["Count"], items.len());
        assert_eq!(count["ScannedCount"], items.len());
        assert!(count.get("Items").is_none());
        let keys = if items.len() == 20 {
            vec!["ContentId", "TaskId"]
        } else {
            vec!["id", "timestamp"]
        };
        for item in items {
            let key: serde_json::Map<String, Value> = keys
                .iter()
                .map(|name| ((*name).to_owned(), item[*name].clone()))
                .collect();
            assert_eq!(get(&store, &table, json!(key)).await, Some(item.clone()));
        }
        for index in estate["create"]["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
        {
            index_page(
                &store,
                "Scan",
                json!({"TableName":table,"IndexName":index["IndexName"],"Select":"COUNT"}),
                items.len(),
            )
            .await;
        }
        if items.len() == 20 {
            let target = &items[11];
            let queried=assert_ok(call(&store,"Query",json!({"TableName":table,"KeyConditionExpression":"ContentId = :cid","ExpressionAttributeValues":{":cid":target["ContentId"]}})).await);
            assert_eq!(queried["Items"], json!([target]));
            assert_eq!(queried["ScannedCount"], 1);
        }
        if items.len() == 3 {
            let completed=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"#s = :s","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":s":{"S":"completed"}},"Select":"COUNT"})).await);
            assert_eq!(completed["Count"], 2);
            assert_eq!(completed["ScannedCount"], 3);
            assert!(completed.get("Items").is_none());
            let projected=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"id,workflowId,#s","ExpressionAttributeNames":{"#s":"status"}})).await);
            assert_eq!(projected["ScannedCount"], 3);
            let mut groups = std::collections::BTreeMap::new();
            let mut actual = Vec::new();
            for item in projected["Items"].as_array().unwrap() {
                let mut names: Vec<_> = item
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(String::as_str)
                    .collect();
                names.sort();
                assert_eq!(names, vec!["id", "status", "workflowId"]);
                *groups
                    .entry(item["workflowId"]["S"].as_str().unwrap())
                    .or_insert(0) += 1;
                actual.push(serde_json::to_string(item).unwrap());
            }
            assert_eq!(
                groups,
                std::collections::BTreeMap::from([("wf-alpha", 2), ("wf-beta", 1)])
            );
            let mut expected: Vec<_> = items
                .iter()
                .map(|i| {
                    serde_json::to_string(
                        &json!({"id":i["id"],"status":i["status"],"workflowId":i["workflowId"]}),
                    )
                    .unwrap()
                })
                .collect();
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected);
        }
        clear(&store, &table, items, &keys).await;
        for index in estate["create"]["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
        {
            index_page(
                &store,
                "Scan",
                json!({"TableName":table,"IndexName":index["IndexName"],"Select":"COUNT"}),
                0,
            )
            .await;
        }
    }
    store.finish().await;
}

/// check_e2e_ddb_frc_query_filtered_records_count_lifecycle.py;
/// check_e2e_ddb_sfa_scan_filter_by_attribute_lifecycle.py;
/// check_e2e_ddb_ss_scan_dynamodb_table_by_status_lifecycle.py.
#[tokio::test]
async fn given_original_filter_and_status_seeds_when_scanned_then_exact_counts_and_projections_survive_cleanup()
 {
    let store = TestStore::new().await;
    let frc = json!([{"id":{"S":"item1"},"tag":{"S":""},"ResolvedAt":{"N":"1640995200"}},{"id":{"S":"item2"},"tag":{"S":""},"ResolvedAt":{"N":"1672531200"}},{"id":{"S":"item3"},"tag":{"S":"active"},"ResolvedAt":{"N":"0"}}]);
    let sparse = json!(crate::aws_behavioral_sparse_status_tests::seed_items());
    let statuses: Value =
        serde_json::from_str(include_str!("../fixtures/aws_status_lifecycle_items.json")).unwrap();
    for (kind, seeds) in [("frc", frc), ("sparse", sparse), ("statuses", statuses)] {
        let mut create = json!({"BillingMode":"PAY_PER_REQUEST","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]});
        if kind != "frc" {
            create["AttributeDefinitions"]
                .as_array_mut()
                .unwrap()
                .push(json!({"AttributeName":"timestamp","AttributeType":"N"}));
            create["KeySchema"]
                .as_array_mut()
                .unwrap()
                .push(json!({"AttributeName":"timestamp","KeyType":"RANGE"}));
        }
        let table = create_estate(&store, &json!({"create":create,"items":[]})).await;
        let desc = describe(&store, &table).await;
        assert_eq!(desc["KeySchema"], create["KeySchema"]);
        assert_eq!(desc["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST");
        assert_eq!(
            assert_ok(
                call(
                    &store,
                    "Scan",
                    json!({"TableName":table,"ConsistentRead":true})
                )
                .await
            )["Items"],
            json!([])
        );
        let items = seeds.as_array().unwrap();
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
        let keys = if kind == "frc" {
            vec!["id"]
        } else {
            vec!["id", "timestamp"]
        };
        for item in items {
            let key: serde_json::Map<String, Value> = keys
                .iter()
                .map(|name| ((*name).to_owned(), item[*name].clone()))
                .collect();
            assert_eq!(get(&store, &table, json!(key)).await, Some(item.clone()));
        }
        if kind == "frc" {
            for _ in 0..2 {
                let page=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT","FilterExpression":"tag = :empty_tag AND ResolvedAt > :zero","ExpressionAttributeValues":{":empty_tag":{"S":""},":zero":{"N":"0"}}})).await);
                assert_eq!(page["Count"], 2);
                assert_eq!(page["ScannedCount"], 3);
                assert!(page.get("Items").is_none());
            }
        } else if kind == "sparse" {
            let page=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"attribute_exists(#a)","ExpressionAttributeNames":{"#a":"status"}})).await);
            assert_eq!(page["Count"], 3);
            assert_eq!(page["ScannedCount"], 6);
            let returned = page["Items"].as_array().unwrap();
            assert_eq!(
                returned
                    .iter()
                    .filter(|i| i["status"] == json!({"S":"active"}))
                    .count(),
                2
            );
            assert_eq!(
                returned
                    .iter()
                    .filter(|i| i["status"] == json!({"S":"inactive"}))
                    .count(),
                1
            );
            let mut ids: Vec<_> = returned
                .iter()
                .map(|i| i["id"]["S"].as_str().unwrap())
                .collect();
            ids.sort();
            assert_eq!(ids, vec!["user-001", "user-002", "user-003"]);
        } else {
            let counted = assert_ok(
                call(
                    &store,
                    "Scan",
                    json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT"}),
                )
                .await,
            );
            assert_eq!(counted["Count"], 5);
            assert_eq!(counted["ScannedCount"], 5);
            assert!(counted.get("Items").is_none());
            let projected=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"#s","ExpressionAttributeNames":{"#s":"status"}})).await);
            assert_eq!(projected["ScannedCount"], 5);
            let mut values = std::collections::BTreeSet::new();
            for item in projected["Items"].as_array().unwrap() {
                assert_eq!(item.as_object().unwrap().len(), 1);
                values.insert(item["status"]["S"].as_str().unwrap());
            }
            assert_eq!(
                values,
                std::collections::BTreeSet::from(["active", "inactive", "pending", "suspended"])
            );
        }
        clear(&store, &table, items, &keys).await;
    }
    store.finish().await;
}

/// check_deploy_cfn_stream_arn_captures_writes.py.
#[tokio::test]
async fn given_native_stream_table_when_put_then_update_then_public_records_hold_exact_old_and_new_images()
 {
    let store = TestStore::new().await;
    let (table, arn) =
        crate::dynamodb_stream_history_tests::create_stream_table(&store, "NEW_AND_OLD_IMAGES")
            .await;
    let desc = describe(&store, table.as_ref()).await;
    assert_eq!(desc["LatestStreamArn"], arn);
    assert_eq!(
        desc["StreamSpecification"]["StreamViewType"],
        "NEW_AND_OLD_IMAGES"
    );
    let stream = store
        .operations
        .describe_stream(storage_types::DescribeStreamRequest {
            stream_arn: arn.clone(),
            limit: None,
            exclusive_start_shard_id: None,
            shard_filter: None,
        })
        .await
        .unwrap();
    let stream = serde_json::to_value(stream).unwrap();
    assert!(
        ["ENABLED", "ENABLING"].contains(
            &stream["StreamDescription"]["StreamStatus"]
                .as_str()
                .unwrap()
        )
    );
    assert!(
        !stream["StreamDescription"]["Shards"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_ok(
        put(
            &store,
            table.as_ref(),
            json!({"pk":{"S":"stream-item-1"},"val":{"S":"v1"}}),
        )
        .await,
    );
    assert_ok(call(&store,"UpdateItem",json!({"TableName":table,"Key":{"pk":{"S":"stream-item-1"}},"UpdateExpression":"SET val = :v","ExpressionAttributeValues":{":v":{"S":"v2"}}})).await);
    store.wait_until_changes_are_readable().await;
    let records = crate::table_history_retention_tests::read_standard(&store, &arn)
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    let records = serde_json::to_value(records).unwrap();
    let insert = &records[0];
    let modify = &records[1];
    assert_eq!(insert["eventName"], "INSERT");
    assert_eq!(modify["eventName"], "MODIFY");
    assert_eq!(insert["dynamodb"]["NewImage"]["val"], json!({"S":"v1"}));
    assert_eq!(modify["dynamodb"]["OldImage"]["val"], json!({"S":"v1"}));
    assert_eq!(modify["dynamodb"]["NewImage"]["val"], json!({"S":"v2"}));
    store.finish().await;
}
