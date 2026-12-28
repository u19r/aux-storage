//! Original twenty-task and three-workflow estates from the pinned AWS scripts.

use serde_json::{Value, json};

use crate::{
    aws_behavioral_item_a_tests::{assert_ok, call, get, put},
    test_support::{TestStore, unique_table_name},
};

pub(super) fn task_estate() -> Value {
    serde_json::from_str(include_str!("../fixtures/aws_six_index_estate.json")).unwrap()
}

pub(super) fn workflow_estate() -> Value {
    serde_json::from_str(include_str!("../fixtures/aws_workflow_estate.json")).unwrap()
}

pub(super) async fn create_estate(store: &TestStore, estate: &Value) -> String {
    let table = unique_table_name().as_ref().to_owned();
    let mut request = estate["create"].clone();
    request["TableName"] = json!(table);
    assert_ok(call(store, "CreateTable", request).await);
    let writes: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| json!({"PutRequest":{"Item":item}}))
        .collect();
    if !writes.is_empty() {
        assert_eq!(
            assert_ok(
                call(
                    store,
                    "BatchWriteItem",
                    json!({"RequestItems":{&table:writes}})
                )
                .await
            )["UnprocessedItems"],
            json!({})
        );
    }
    table
}

pub(super) async fn index_page(
    store: &TestStore,
    operation: &str,
    request: Value,
    count: usize,
) -> Value {
    // GSI reads are eventually consistent. Wait only for the requested index
    // observation, with a bound so a missing update fails this test.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let page = assert_ok(call(store, operation, request.clone()).await);
        if page["Count"].as_u64() == Some(count as u64) {
            return page;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "index did not reach {count} items: {page}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn sorted_items(items: &Value) -> Vec<String> {
    let mut items: Vec<String> = items
        .as_array()
        .unwrap()
        .iter()
        .map(|i| serde_json::to_string(i).unwrap())
        .collect();
    items.sort();
    items
}

/// check_ddb_gsi_six_index_table_round_trip.py;
/// check_ddb_gsi_table_defaults_applied_and_undeclared_blocks_absent.py;
/// check_ddb_gsi_batch_get_item_resolves_every_composite_key.py;
/// check_ddb_gsi_put_item_loop_reaches_the_same_estate_as_batch_write_item.py.
#[tokio::test]
async fn given_twenty_original_tasks_when_seeded_or_read_by_composite_key_then_schema_and_full_estate_match()
 {
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    assert_eq!(desc["KeySchema"], estate["create"]["KeySchema"]);
    assert_eq!(
        sorted_items(&desc["AttributeDefinitions"]),
        sorted_items(&estate["create"]["AttributeDefinitions"])
    );
    let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
    assert_eq!(indexes.len(), 6);
    for expected in estate["create"]["GlobalSecondaryIndexes"]
        .as_array()
        .unwrap()
    {
        let actual = indexes
            .iter()
            .find(|i| i["IndexName"] == expected["IndexName"])
            .unwrap();
        assert_eq!(actual["KeySchema"], expected["KeySchema"]);
        assert_eq!(actual["Projection"], expected["Projection"]);
        assert_eq!(actual["IndexStatus"], "ACTIVE");
    }
    assert_eq!(desc["TableStatus"], "ACTIVE");
    assert_eq!(desc["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST");

    for name in [
        "LocalSecondaryIndexes",
        "StreamSpecification",
        "Replicas",
        "RestoreSummary",
        "SSEDescription",
    ] {
        assert!(desc.get(name).is_none(), "{name}: {desc}");
    }
    let items = estate["items"].as_array().unwrap();
    let keys: Vec<Value> = items
        .iter()
        .map(|i| json!({"ContentId":i["ContentId"],"TaskId":i["TaskId"]}))
        .collect();
    let batch = assert_ok(
        call(
            &store,
            "BatchGetItem",
            json!({"RequestItems":{&table:{"Keys":keys,"ConsistentRead":true}}}),
        )
        .await,
    );
    assert_eq!(batch["UnprocessedKeys"], json!({}));
    assert_eq!(
        sorted_items(&batch["Responses"][&table]),
        sorted_items(&estate["items"])
    );
    assert!(batch.get("ConsumedCapacity").is_none());
    let partial=assert_ok(call(&store,"BatchGetItem",json!({"RequestItems":{&table:{"Keys":[{"ContentId":items[0]["ContentId"],"TaskId":{"S":"TASK999"}},{"ContentId":items[0]["ContentId"],"TaskId":items[0]["TaskId"]}],"ConsistentRead":true}}})).await);
    assert_eq!(partial["Responses"][&table], json!([items[0]]));
    assert_eq!(partial["UnprocessedKeys"], json!({}));

    let mut empty = estate.clone();
    empty["items"] = json!([]);
    let loop_table = create_estate(&store, &empty).await;
    for item in items {
        assert_ok(put(&store, &loop_table, item.clone()).await);
    }
    let scanned = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":loop_table,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(scanned["Count"], 20);
    assert_eq!(
        sorted_items(&scanned["Items"]),
        sorted_items(&estate["items"])
    );
    for index in estate["create"]["GlobalSecondaryIndexes"]
        .as_array()
        .unwrap()
    {
        for seeded_table in [&table, &loop_table] {
            index_page(
                &store,
                "Scan",
                json!({"TableName":seeded_table,"IndexName":index["IndexName"]}),
                20,
            )
            .await;
        }
    }

    store.finish().await;
}

/// check_ddb_gsi_query_by_partition_key_returns_the_whole_record.py;
/// check_ddb_gsi_one_write_propagates_to_all_six_indexes.py.
#[tokio::test]
async fn given_six_indexes_when_one_task_is_added_then_every_index_returns_the_full_item_and_delete_removes_it()
 {
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    for index in estate["create"]["GlobalSecondaryIndexes"]
        .as_array()
        .unwrap()
    {
        index_page(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":index["IndexName"]}),
            20,
        )
        .await;
    }
    let target = &estate["items"][11];
    let page=index_page(&store,"Query",json!({"TableName":table,"IndexName":"ContentIdOnly","KeyConditionExpression":"ContentId = :key","ExpressionAttributeValues":{":key":target["ContentId"]}}),1).await;
    assert_eq!(page["ScannedCount"], 1);
    assert_eq!(page["Items"], json!([target]));
    let fresh = json!({"ContentId":{"S":"CONT099"},"TaskId":{"S":"TASK099"},"TaskStatus":{"S":"ESCALATED"},"CreationTime":{"N":"1700000099000"},"AssignedTo":{"S":"user9@example.com"},"Priority":{"S":"CRITICAL"},"Description":{"S":"Propagation probe"}});
    assert_ok(put(&store, &table, fresh.clone()).await);
    let key = json!({"ContentId":fresh["ContentId"],"TaskId":fresh["TaskId"]});
    assert_eq!(get(&store, &table, key.clone()).await, Some(fresh.clone()));
    for expected_count in [1, 0] {
        if expected_count == 0 {
            assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
        }
        for index in estate["create"]["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
        {
            let attribute = index["KeySchema"][0]["AttributeName"].as_str().unwrap();
            let request = json!({"TableName":table,"IndexName":index["IndexName"],"KeyConditionExpression":format!("{attribute} = :key"),"ExpressionAttributeValues":{":key":fresh[attribute]}});
            let page = index_page(&store, "Query", request, expected_count).await;
            assert_eq!(
                page["Items"],
                if expected_count == 1 {
                    json!([fresh])
                } else {
                    json!([])
                }
            );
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
        20
    );
    store.finish().await;
}

/// check_ddb_gsi_composite_index_sort_key_narrows_within_the_partition.py;
/// check_ddb_gsi_index_query_and_filtered_scan_agree_on_the_item_and_differ_on_cost.py;
/// check_ddb_gsi_scan_pagination_follows_the_composite_last_evaluated_key.py.
#[tokio::test]
async fn given_twenty_tasks_when_querying_index_partitions_or_paging_base_table_then_exact_subsets_and_positions_match()
 {
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"AssignedTo_TaskStatus"}),
        20,
    )
    .await;
    let items = estate["items"].as_array().unwrap();
    let assigned: Vec<Value> = items
        .iter()
        .filter(|i| i["AssignedTo"] == json!({"S":"user1@example.com"}))
        .cloned()
        .collect();
    let partition=assert_ok(call(&store,"Query",json!({"TableName":table,"IndexName":"AssignedTo_TaskStatus","KeyConditionExpression":"AssignedTo = :who","ExpressionAttributeValues":{":who":{"S":"user1@example.com"}}})).await);
    assert_eq!(partition["Count"], assigned.len());
    let mut statuses: Vec<String> = assigned
        .iter()
        .map(|i| i["TaskStatus"]["S"].as_str().unwrap().to_owned())
        .collect();
    statuses.sort();
    statuses.dedup();
    assert!(statuses.len() > 1);
    let mut narrowed = Vec::new();
    for status in statuses {
        let want: Vec<Value> = assigned
            .iter()
            .filter(|i| i["TaskStatus"] == json!({"S":status}))
            .cloned()
            .collect();
        let page=assert_ok(call(&store,"Query",json!({"TableName":table,"IndexName":"AssignedTo_TaskStatus","KeyConditionExpression":"AssignedTo = :who AND TaskStatus = :st","ExpressionAttributeValues":{":who":{"S":"user1@example.com"},":st":{"S":status}}})).await);
        assert_eq!(page["Count"], want.len());
        assert!(want.len() < assigned.len());
        assert_eq!(sorted_items(&page["Items"]), sorted_items(&json!(want)));
        narrowed.extend(page["Items"].as_array().unwrap().iter().cloned());
    }
    assert_eq!(
        sorted_items(&json!(narrowed)),
        sorted_items(&json!(assigned))
    );
    let target = &items[11];
    let indexed=index_page(&store,"Query",json!({"TableName":table,"IndexName":"TaskId","KeyConditionExpression":"TaskId = :tid","ExpressionAttributeValues":{":tid":target["TaskId"]}}),1).await;
    let filtered=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"TaskId = :tid","ExpressionAttributeValues":{":tid":target["TaskId"]}})).await);
    assert_eq!(indexed["Items"], json!([target]));
    assert_eq!(filtered["Items"], indexed["Items"]);
    assert_eq!(indexed["ScannedCount"], 1);
    assert_eq!(filtered["ScannedCount"], 20);
    let mut request = json!({"TableName":table,"ConsistentRead":true,"Limit":7});
    let mut seen = Vec::new();
    let mut counts = Vec::new();
    loop {
        let page = assert_ok(call(&store, "Scan", request.clone()).await);
        let rows = page["Items"].as_array().unwrap();
        let count = page["Count"].as_u64().unwrap();
        assert!(count <= 7);
        counts.push(count);
        seen.extend(rows.iter().cloned());
        if let Some(token) = page.get("LastEvaluatedKey") {
            let last = rows.last().unwrap();
            assert_eq!(
                *token,
                json!({"ContentId":last["ContentId"],"TaskId":last["TaskId"]})
            );
            request["ExclusiveStartKey"] = token.clone();
            assert!(counts.len() <= 20);
        } else {
            break;
        }
    }
    assert_eq!(counts, vec![7, 7, 6]);
    assert_eq!(sorted_items(&json!(seen)), sorted_items(&estate["items"]));
    store.finish().await;
}

/// check_ddb_gsi_numeric_sort_key_orders_and_ranges_numerically.py.
#[tokio::test]
async fn given_numeric_index_sort_keys_nine_hundred_and_thousand_when_queried_then_numeric_order_and_ranges_hold()
 {
    let store = TestStore::new().await;
    let mut estate = task_estate();
    estate["items"] = json!([
        {"ContentId":{"S":"CONT101"},"TaskId":{"S":"TASK101"},"TaskStatus":{"S":"BLOCKED"},"CreationTime":{"N":"9"},"AssignedTo":{"S":"user1@example.com"},"Priority":{"S":"HIGH"},"Description":{"S":"nine"}},
        {"ContentId":{"S":"CONT102"},"TaskId":{"S":"TASK102"},"TaskStatus":{"S":"BLOCKED"},"CreationTime":{"N":"100"},"AssignedTo":{"S":"user1@example.com"},"Priority":{"S":"HIGH"},"Description":{"S":"one hundred"}},
        {"ContentId":{"S":"CONT103"},"TaskId":{"S":"TASK103"},"TaskStatus":{"S":"BLOCKED"},"CreationTime":{"N":"1000"},"AssignedTo":{"S":"user1@example.com"},"Priority":{"S":"HIGH"},"Description":{"S":"one thousand"}}
    ]);
    let table = create_estate(&store, &estate).await;
    index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"TaskStatus_CreationTime"}),
        3,
    )
    .await;
    for (expression, values, forward, want) in [
        (
            "TaskStatus = :s",
            json!({":s":{"S":"BLOCKED"}}),
            true,
            vec!["9", "100", "1000"],
        ),
        (
            "TaskStatus = :s",
            json!({":s":{"S":"BLOCKED"}}),
            false,
            vec!["1000", "100", "9"],
        ),
        (
            "TaskStatus = :s AND CreationTime BETWEEN :lo AND :hi",
            json!({":s":{"S":"BLOCKED"},":lo":{"N":"10"},":hi":{"N":"999"}}),
            true,
            vec!["100"],
        ),
        (
            "TaskStatus = :s AND CreationTime > :lo",
            json!({":s":{"S":"BLOCKED"},":lo":{"N":"99"}}),
            true,
            vec!["100", "1000"],
        ),
    ] {
        let page=assert_ok(call(&store,"Query",json!({"TableName":table,"IndexName":"TaskStatus_CreationTime","KeyConditionExpression":expression,"ExpressionAttributeValues":values,"ScanIndexForward":forward})).await);
        let order: Vec<&str> = page["Items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["CreationTime"]["N"].as_str().unwrap())
            .collect();
        assert_eq!(order, want);
    }
    store.finish().await;
}

/// check_ddb_gsi_reseeding_a_row_without_its_assignee_withdraws_it_from_that_index_only.py.
#[tokio::test]
async fn given_six_indexes_when_assignee_is_removed_by_reseeding_then_only_assignee_index_loses_the_row_and_restore_reindexes()
 {
    let store = TestStore::new().await;
    let estate = task_estate();
    let table = create_estate(&store, &estate).await;
    for index in estate["create"]["GlobalSecondaryIndexes"]
        .as_array()
        .unwrap()
    {
        index_page(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":index["IndexName"]}),
            20,
        )
        .await;
    }
    let original = &estate["items"][11];
    let mut unassigned = original.clone();
    unassigned.as_object_mut().unwrap().remove("AssignedTo");
    let mut edited = estate["items"].clone();
    edited[11] = unassigned.clone();
    let writes: Vec<Value> = edited
        .as_array()
        .unwrap()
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
    assert_eq!(
        get(
            &store,
            &table,
            json!({"ContentId":original["ContentId"],"TaskId":original["TaskId"]})
        )
        .await,
        Some(unassigned.clone())
    );
    for index in estate["create"]["GlobalSecondaryIndexes"]
        .as_array()
        .unwrap()
    {
        let count = if index["IndexName"] == "AssignedTo_TaskStatus" {
            19
        } else {
            20
        };
        index_page(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":index["IndexName"]}),
            count,
        )
        .await;
    }
    let query = json!({"TableName":table,"IndexName":"AssignedTo_TaskStatus","KeyConditionExpression":"AssignedTo = :who","ExpressionAttributeValues":{":who":original["AssignedTo"]}});
    let peers: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| {
            i["AssignedTo"] == original["AssignedTo"] && i["ContentId"] != original["ContentId"]
        })
        .cloned()
        .collect();
    assert_eq!(
        sorted_items(&index_page(&store, "Query", query.clone(), peers.len()).await["Items"]),
        sorted_items(&json!(peers))
    );
    let via_status=assert_ok(call(&store,"Query",json!({"TableName":table,"IndexName":"TaskStatus_CreationTime","KeyConditionExpression":"TaskStatus = :s AND CreationTime = :c","ExpressionAttributeValues":{":s":original["TaskStatus"],":c":original["CreationTime"]}})).await);
    assert_eq!(via_status["Items"], json!([unassigned]));
    let writes: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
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
    let restored: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["AssignedTo"] == original["AssignedTo"])
        .cloned()
        .collect();
    assert_eq!(
        sorted_items(&index_page(&store, "Query", query, restored.len()).await["Items"]),
        sorted_items(&json!(restored))
    );
    store.finish().await;
}

/// check_ddb_wf_completed_count_via_item_scan_matches_select_count.py;
/// check_ddb_wf_scan_projection_aliases_reserved_word_status.py;
/// check_ddb_wf_filtered_scan_page_can_be_empty_while_paging_continues.py;
/// check_ddb_wf_per_workflow_gsi_queries_reproduce_the_scan_grouping.py;
/// check_ddb_wf_transact_write_items_seeds_the_same_estate_as_batch_write.py.
#[tokio::test]
async fn given_three_original_workflow_items_when_counted_projected_paged_or_transacted_then_every_route_reaches_the_same_state()
 {
    let store = TestStore::new().await;
    let estate = workflow_estate();
    let table = create_estate(&store, &estate).await;
    let completed = json!({"TableName":table,"ConsistentRead":true,"FilterExpression":"#s = :want","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":want":{"S":"completed"}}});
    let returned = assert_ok(call(&store, "Scan", completed.clone()).await);
    let mut count_request = completed;
    count_request["Select"] = json!("COUNT");
    let counted = assert_ok(call(&store, "Scan", count_request).await);
    assert_eq!(returned["Count"], 2);
    assert_eq!(counted["Count"], returned["Count"]);
    assert_eq!(counted["ScannedCount"], 3);
    assert!(counted.get("Items").is_none());
    let want: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["status"] == json!({"S":"completed"}))
        .cloned()
        .collect();
    assert_eq!(sorted_items(&returned["Items"]), sorted_items(&json!(want)));
    let projected=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"id,workflowId,#s","ExpressionAttributeNames":{"#s":"status"}})).await);
    assert_eq!(projected["Count"], 3);
    assert_eq!(projected["ScannedCount"], 3);
    let want: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| json!({"id":i["id"],"workflowId":i["workflowId"],"status":i["status"]}))
        .collect();
    assert_eq!(
        sorted_items(&projected["Items"]),
        sorted_items(&json!(want))
    );
    let grouped = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"workflowId"}),
        )
        .await,
    );
    assert_eq!(grouped["ScannedCount"], 3);
    for (workflow, count) in [("wf-alpha", 2), ("wf-beta", 1)] {
        assert_eq!(
            grouped["Items"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|i| i["workflowId"] == json!({"S":workflow}))
                .count(),
            count
        );
        let page=index_page(&store,"Query",json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":{":w":{"S":workflow}}}),count).await;
        assert_eq!(page["ScannedCount"], count);
        let want: Vec<Value> = estate["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|i| i["workflowId"] == json!({"S":workflow}))
            .cloned()
            .collect();
        assert_eq!(sorted_items(&page["Items"]), sorted_items(&json!(want)));
    }
    let mut request = json!({"TableName":table,"ConsistentRead":true,"Limit":1,"FilterExpression":"#s = :want","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":want":{"S":"processing"}}});
    let mut pages = Vec::new();
    let mut collected = Vec::new();
    loop {
        let page = assert_ok(call(&store, "Scan", request.clone()).await);
        let count = page["Count"].as_u64().unwrap();
        let scanned = page["ScannedCount"].as_u64().unwrap();
        let token = page.get("LastEvaluatedKey");
        assert!(scanned <= 1);
        pages.push((count, scanned, token.is_some()));
        collected.extend(page["Items"].as_array().unwrap().iter().cloned());
        if let Some(token) = token {
            request["ExclusiveStartKey"] = token.clone();
            assert!(pages.len() <= 5);
        } else {
            break;
        }
    }
    assert!(pages.len() == 3 || pages.len() == 4);
    assert!(pages.contains(&(0, 1, true)));
    assert!(pages[..pages.len() - 1].iter().all(|p| p.1 == 1 && p.2));
    assert!(!pages.last().unwrap().2);
    assert_eq!(collected, vec![estate["items"][1].clone()]);
    let mut empty = estate.clone();
    empty["items"] = json!([]);
    let transacted = create_estate(&store, &empty).await;
    let writes: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| json!({"Put":{"TableName":transacted,"Item":item}}))
        .collect();
    let response = assert_ok(
        call(
            &store,
            "TransactWriteItems",
            json!({"TransactItems":writes}),
        )
        .await,
    );
    assert!(response.get("ConsumedCapacity").is_none());
    let scanned = assert_ok(
        call(
            &store,
            "Scan",
            json!({"TableName":transacted,"ConsistentRead":true}),
        )
        .await,
    );
    assert_eq!(scanned["Count"], 3);
    assert_eq!(
        sorted_items(&scanned["Items"]),
        sorted_items(&estate["items"])
    );
    store.finish().await;
}

/// check_ddb_wf_projected_scan_returns_empty_maps_for_items_lacking_the_attribute.py;
/// check_ddb_wf_gsi_filtered_count_query_scans_only_the_index_partition.py;
/// check_ddb_wf_recreated_item_is_indexed_only_under_its_new_workflow.py;
/// check_ddb_wf_sparse_gsi_never_indexes_items_without_the_index_key.py.
#[tokio::test]
async fn given_workflow_index_when_rows_are_missing_changed_or_recreated_then_projection_counts_and_index_membership_follow_current_items()
 {
    let store = TestStore::new().await;
    let estate = workflow_estate();
    let table = create_estate(&store, &estate).await;
    index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"WorkflowIndex"}),
        3,
    )
    .await;
    let sparse = json!({"id":{"S":"web-004"},"timestamp":{"S":"2024-01-16T00:00:00Z"},"status":{"S":"queued"}});
    assert_ok(put(&store, &table, sparse.clone()).await);
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"ConsistentRead":true,"Select":"COUNT"})
            )
            .await
        )["Count"],
        4
    );
    let later = json!({"id":{"S":"web-005"},"timestamp":{"S":"2024-01-16T01:00:00Z"},"workflowId":{"S":"wf-gamma"},"status":{"S":"queued"}});
    assert_ok(put(&store, &table, later.clone()).await);
    let page = index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"WorkflowIndex"}),
        4,
    )
    .await;
    let mut want = estate["items"].as_array().unwrap().clone();
    want.push(later);
    assert_eq!(sorted_items(&page["Items"]), sorted_items(&json!(want)));
    let mut repaired = sparse;
    repaired["workflowId"] = json!({"S":"wf-delta"});
    assert_ok(put(&store, &table, repaired.clone()).await);
    let repaired_page = index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"WorkflowIndex"}),
        5,
    )
    .await;
    assert!(
        repaired_page["Items"]
            .as_array()
            .unwrap()
            .contains(&repaired)
    );
    let table = create_estate(&store, &estate).await;
    index_page(
        &store,
        "Scan",
        json!({"TableName":table,"IndexName":"WorkflowIndex"}),
        3,
    )
    .await;
    let key = json!({"id":{"S":"web-001"},"timestamp":{"S":"2024-01-15T10:00:00Z"}});
    assert_ok(call(&store, "DeleteItem", json!({"TableName":table,"Key":key})).await);
    let new = json!({"id":key["id"],"timestamp":key["timestamp"],"workflowId":{"S":"wf-beta"},"status":{"S":"processing"}});
    assert_ok(put(&store, &table, new.clone()).await);
    assert_eq!(get(&store, &table, key).await, Some(new.clone()));
    let alpha=index_page(&store,"Query",json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":{":w":{"S":"wf-alpha"}}}),1).await;
    assert_eq!(alpha["Items"], json!([estate["items"][2]]));
    let beta=index_page(&store,"Query",json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":{":w":{"S":"wf-beta"}}}),2).await;
    assert!(beta["Items"].as_array().unwrap().contains(&new));
    assert_eq!(
        assert_ok(
            call(
                &store,
                "Scan",
                json!({"TableName":table,"IndexName":"WorkflowIndex","Select":"COUNT"})
            )
            .await
        )["Count"],
        3
    );
    // The source's two four-row variants deliberately distinguish table size,
    // index partition size, filtered count, and a missing projected attribute.
    for is_sparse in [true, false] {
        let mut variant = estate.clone();
        let extra = if is_sparse {
            json!({"id":{"S":"web-004"},"timestamp":{"S":"2024-01-15T13:05:00Z"},"status":{"S":"queued"}})
        } else {
            json!({"id":{"S":"web-004"},"timestamp":{"S":"2024-01-15T13:15:00Z"},"workflowId":{"S":"wf-alpha"},"status":{"S":"failed"}})
        };
        variant["items"].as_array_mut().unwrap().push(extra);
        let table = create_estate(&store, &variant).await;
        if is_sparse {
            let projected=assert_ok(call(&store,"Scan",json!({"TableName":table,"ConsistentRead":true,"ProjectionExpression":"workflowId"})).await);
            assert_eq!(projected["Count"], 4);
            assert_eq!(projected["ScannedCount"], 4);
            assert_eq!(
                sorted_items(&projected["Items"]),
                sorted_items(
                    &json!([{},{"workflowId":{"S":"wf-alpha"}},{"workflowId":{"S":"wf-alpha"}},{"workflowId":{"S":"wf-beta"}}])
                )
            );
        } else {
            index_page(&store,"Query",json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":{":w":{"S":"wf-alpha"}}}),3).await;
            let request = json!({"TableName":table,"IndexName":"WorkflowIndex","KeyConditionExpression":"workflowId = :w","FilterExpression":"#s = :want","ExpressionAttributeNames":{"#s":"status"},"ExpressionAttributeValues":{":w":{"S":"wf-alpha"},":want":{"S":"completed"}}});
            let mut counted = request.clone();
            counted["Select"] = json!("COUNT");
            let count = assert_ok(call(&store, "Query", counted).await);
            assert_eq!(count["ScannedCount"], 3);
            assert_eq!(count["Count"], 2);
            assert!(count.get("Items").is_none());
            let returned = assert_ok(call(&store, "Query", request).await);
            assert_eq!(
                sorted_items(&returned["Items"]),
                sorted_items(&json!([estate["items"][0], estate["items"][2]]))
            );
        }
    }
    store.finish().await;
}

/// check_ddb_wf_composite_key_table_round_trip.py;
/// check_ddb_gsi_index_arns_and_throughput_are_derived_per_index.py;
/// check_ddb_wf_gsi_projection_all_round_trip.py.
#[tokio::test]
async fn given_empty_workflow_and_six_index_tables_when_described_or_index_added_then_schemas_arns_and_zero_statistics_match()
 {
    let store = TestStore::new().await;
    for mut estate in [task_estate(), workflow_estate()] {
        estate["items"] = json!([]);
        let table = create_estate(&store, &estate).await;
        let desc = assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)
            ["Table"]
            .clone();
        assert_eq!(desc["TableName"], table);
        assert_eq!(desc["TableStatus"], "ACTIVE");
        assert_eq!(desc["KeySchema"], estate["create"]["KeySchema"]);
        assert_eq!(
            sorted_items(&desc["AttributeDefinitions"]),
            sorted_items(&estate["create"]["AttributeDefinitions"])
        );
        assert_eq!(desc["ItemCount"], 0);
        assert!(
            desc["TableArn"]
                .as_str()
                .unwrap()
                .ends_with(&format!(":table/{table}"))
        );
        assert_eq!(desc["BillingModeSummary"]["BillingMode"], "PAY_PER_REQUEST");
        let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
        assert_eq!(
            indexes.len(),
            estate["create"]["GlobalSecondaryIndexes"]
                .as_array()
                .unwrap()
                .len()
        );
        let mut arns = std::collections::BTreeSet::new();
        for expected in estate["create"]["GlobalSecondaryIndexes"]
            .as_array()
            .unwrap()
        {
            let index = indexes
                .iter()
                .find(|i| i["IndexName"] == expected["IndexName"])
                .unwrap();
            let name = index["IndexName"].as_str().unwrap();
            assert_eq!(index["KeySchema"], expected["KeySchema"]);
            assert_eq!(index["Projection"], expected["Projection"]);
            assert_eq!(index["IndexStatus"], "ACTIVE");
            assert_eq!(
                index["IndexArn"],
                format!("{}/index/{name}", desc["TableArn"].as_str().unwrap())
            );
            assert!(arns.insert(index["IndexArn"].clone().as_str().unwrap().to_owned()));
            assert_eq!(index["ItemCount"], 0);
            assert_eq!(index["IndexSizeBytes"], 0);
            assert!(index.get("OnDemandThroughput").is_none());
        }
    }
    let mut estate = workflow_estate();
    estate["items"] = json!([]);
    estate["create"]
        .as_object_mut()
        .unwrap()
        .remove("GlobalSecondaryIndexes");
    estate["create"]["AttributeDefinitions"] = json!([{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"S"}]);
    let table = create_estate(&store, &estate).await;
    assert_ok(call(&store,"UpdateTable",json!({"TableName":table,"AttributeDefinitions":workflow_estate()["create"]["AttributeDefinitions"],"GlobalSecondaryIndexUpdates":[{"Create":workflow_estate()["create"]["GlobalSecondaryIndexes"][0]}]})).await);
    crate::gsi_lifecycle_tests::finish_backfill(&store, 8)
        .await
        .unwrap();
    let desc =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    let indexes = desc["GlobalSecondaryIndexes"].as_array().unwrap();
    assert_eq!(indexes.len(), 1);
    let index = &indexes[0];
    assert_eq!(index["IndexName"], "WorkflowIndex");
    assert_eq!(
        index["KeySchema"],
        json!([{"AttributeName":"workflowId","KeyType":"HASH"}])
    );
    assert_eq!(index["Projection"], json!({"ProjectionType":"ALL"}));
    assert_eq!(index["IndexStatus"], "ACTIVE");
    assert_eq!(
        index["IndexArn"],
        format!("{}/index/WorkflowIndex", desc["TableArn"].as_str().unwrap())
    );
    assert_eq!(index["ItemCount"], 0);
    assert_eq!(index["IndexSizeBytes"], 0);
    assert!(index.get("OnDemandThroughput").is_none());
    store.finish().await;
}

/// check_ddb_wf_describe_omits_undeclared_optional_blocks.py;
/// check_ddb_wf_ttl_enable_accepts_key_attribute.py.
#[tokio::test]
async fn given_string_sort_key_table_when_stream_and_ttl_are_enabled_then_only_declared_blocks_appear()
 {
    let store = TestStore::new().await;
    let mut estate = workflow_estate();
    estate["items"] = json!([]);
    estate["create"]
        .as_object_mut()
        .unwrap()
        .remove("GlobalSecondaryIndexes");
    estate["create"]["AttributeDefinitions"] = json!([{"AttributeName":"id","AttributeType":"S"},{"AttributeName":"timestamp","AttributeType":"S"}]);
    let table = create_estate(&store, &estate).await;
    let absent = [
        "SSEDescription",
        "TableClassSummary",
        "OnDemandThroughput",
        "Replicas",
        "RestoreSummary",
        "GlobalTableVersion",
        "ArchivalSummary",
        "LocalSecondaryIndexes",
        "GlobalSecondaryIndexes",
    ];
    let before =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    for block in absent
        .iter()
        .copied()
        .chain(["StreamSpecification", "LatestStreamArn"])
    {
        assert!(before.get(block).is_none(), "{block}: {before}");
    }
    assert_ok(call(&store,"UpdateTable",json!({"TableName":table,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"}})).await);
    let after =
        assert_ok(call(&store, "DescribeTable", json!({"TableName":table})).await)["Table"].clone();
    assert_eq!(
        after["StreamSpecification"],
        json!({"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"})
    );
    assert!(
        after["LatestStreamArn"]
            .as_str()
            .unwrap()
            .starts_with(&format!("{}/stream/", after["TableArn"].as_str().unwrap()))
    );
    for block in absent {
        assert!(after.get(block).is_none(), "{block}: {after}");
    }
    let request = storage_types::DescribeTimeToLiveRequest {
        table_name: storage_types::TableName::new(&table),
    };
    let before = serde_json::to_value(
        store
            .operations
            .describe_time_to_live(request.clone())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        before["TimeToLiveDescription"]["TimeToLiveStatus"],
        "DISABLED"
    );
    assert!(
        before["TimeToLiveDescription"]
            .get("AttributeName")
            .is_none()
    );
    let update:storage_types::UpdateTimeToLiveRequest=serde_json::from_value(json!({"TableName":table,"TimeToLiveSpecification":{"Enabled":true,"AttributeName":"timestamp"}})).unwrap();
    let response =
        serde_json::to_value(store.operations.update_time_to_live(update).await.unwrap()).unwrap();
    assert_eq!(
        response,
        json!({"TimeToLiveSpecification":{"Enabled":true,"AttributeName":"timestamp"}})
    );
    crate::gsi_lifecycle_tests::finish_backfill(&store, 8)
        .await
        .unwrap();
    let after = serde_json::to_value(
        store
            .operations
            .describe_time_to_live(request)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        after["TimeToLiveDescription"],
        json!({"TimeToLiveStatus":"ENABLED","AttributeName":"timestamp"})
    );
    store.finish().await;
}

/// check_ddb_wf_keys_only_gsi_query_withholds_status.py.
#[tokio::test]
async fn given_original_workflows_with_keys_only_and_all_indexes_when_projected_then_only_all_index_can_return_status()
 {
    let store = TestStore::new().await;
    let mut estate = workflow_estate();
    estate["create"]["GlobalSecondaryIndexes"].as_array_mut().unwrap().push(json!({"IndexName":"WorkflowKeysOnly","KeySchema":[{"AttributeName":"workflowId","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}}));
    let table = create_estate(&store, &estate).await;
    let mut request = json!({"TableName":table,"IndexName":"WorkflowKeysOnly","KeyConditionExpression":"workflowId = :w","ExpressionAttributeValues":{":w":{"S":"wf-alpha"}}});
    let keys = index_page(&store, "Query", request.clone(), 2).await;
    assert_eq!(keys["ScannedCount"], 2);
    let want: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["workflowId"] == json!({"S":"wf-alpha"}))
        .map(|i| json!({"id":i["id"],"timestamp":i["timestamp"],"workflowId":i["workflowId"]}))
        .collect();
    assert_eq!(sorted_items(&keys["Items"]), sorted_items(&json!(want)));
    request["IndexName"] = json!("WorkflowIndex");
    let all = index_page(&store, "Query", request.clone(), 2).await;
    let want: Vec<Value> = estate["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|i| i["workflowId"] == json!({"S":"wf-alpha"}))
        .cloned()
        .collect();
    assert_eq!(sorted_items(&all["Items"]), sorted_items(&json!(want)));
    request["ProjectionExpression"] = json!("#s");
    request["ExpressionAttributeNames"] = json!({"#s":"status"});
    request["IndexName"] = json!("WorkflowKeysOnly");
    crate::aws_behavioral_item_a_tests::assert_validation(
        &call(&store, "Query", request.clone()).await,
        "One or more parameter values were invalid: Global secondary index WorkflowKeysOnly does \
         not project [status]",
    );
    request["IndexName"] = json!("WorkflowIndex");
    let projected = assert_ok(call(&store, "Query", request).await);
    assert_eq!(
        projected["Items"],
        json!([{"status":{"S":"completed"}},{"status":{"S":"completed"}}])
    );
    store.finish().await;
}

/// check_ddb_gsi_two_indexes_share_one_attribute_in_different_roles.py.
#[tokio::test]
async fn given_same_attribute_as_hash_and_range_in_different_indexes_when_compared_then_operator_rules_follow_each_index_role()
 {
    let store = TestStore::new().await;
    let mut estate = task_estate();
    estate["items"] = json!([
        {"ContentId":{"S":"RC1"},"TaskId":{"S":"RT1"},"TaskStatus":{"S":"MID"},"CreationTime":{"N":"100"},"AssignedTo":{"S":"userA"},"Priority":{"S":"P1"},"Description":{"S":"role probe 1"}},
        {"ContentId":{"S":"RC2"},"TaskId":{"S":"RT2"},"TaskStatus":{"S":"MID"},"CreationTime":{"N":"500"},"AssignedTo":{"S":"userA"},"Priority":{"S":"P1"},"Description":{"S":"role probe 2"}},
        {"ContentId":{"S":"RC3"},"TaskId":{"S":"RT3"},"TaskStatus":{"S":"AAA"},"CreationTime":{"N":"900"},"AssignedTo":{"S":"userA"},"Priority":{"S":"P1"},"Description":{"S":"role probe 3"}},
        {"ContentId":{"S":"RC4"},"TaskId":{"S":"RT4"},"TaskStatus":{"S":"ZZZ"},"CreationTime":{"N":"999"},"AssignedTo":{"S":"userA"},"Priority":{"S":"P1"},"Description":{"S":"role probe 4"}}
    ]);
    let table = create_estate(&store, &estate).await;
    for index in [
        "CreationTime",
        "TaskStatus_CreationTime",
        "AssignedTo_TaskStatus",
    ] {
        index_page(
            &store,
            "Scan",
            json!({"TableName":table,"IndexName":index}),
            4,
        )
        .await;
    }
    for (index, expression, values, want) in [
        (
            "CreationTime",
            "CreationTime = :v",
            json!({":v":{"N":"100"}}),
            "RC1",
        ),
        (
            "TaskStatus_CreationTime",
            "TaskStatus = :st AND CreationTime > :v",
            json!({":st":{"S":"MID"},":v":{"N":"100"}}),
            "RC2",
        ),
        (
            "AssignedTo_TaskStatus",
            "AssignedTo = :who AND TaskStatus > :v",
            json!({":who":{"S":"userA"},":v":{"S":"MID"}}),
            "RC4",
        ),
    ] {
        let page=assert_ok(call(&store,"Query",json!({"TableName":table,"IndexName":index,"KeyConditionExpression":expression,"ExpressionAttributeValues":values})).await);
        assert_eq!(page["Count"], 1);
        assert_eq!(page["Items"][0]["ContentId"], json!({"S":want}));
    }
    for (index, expression, value) in [
        ("CreationTime", "CreationTime > :v", json!({"N":"100"})),
        (
            "TaskStatus_CreationTime",
            "TaskStatus > :v",
            json!({"S":"AAA"}),
        ),
    ] {
        crate::aws_behavioral_item_a_tests::assert_validation(&call(&store,"Query",json!({"TableName":table,"IndexName":index,"KeyConditionExpression":expression,"ExpressionAttributeValues":{":v":value}})).await,"Query key condition not supported");
    }
    store.finish().await;
}
