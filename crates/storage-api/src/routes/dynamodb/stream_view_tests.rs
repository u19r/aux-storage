//! DynamoDB event identity is independent of the configured image projection.

use std::sync::Arc;

use serde_json::{Value, json};

use super::dynamodb_tests::{execute_dynamodb_json, execute_dynamodb_json_body};
use crate::{routes::routes_tests::default_conformance_backends, types::AppState};

#[tokio::test]
async fn given_all_stream_views_when_item_changes_then_event_names_keys_and_images_are_exact() {
    for backend in default_conformance_backends() {
        for view in ["KEYS_ONLY", "NEW_IMAGE", "OLD_IMAGE", "NEW_AND_OLD_IMAGES"] {
            let state = Arc::new(AppState::new(backend.create_db().await));
            let table = execute_dynamodb_json_body(
                state.clone(),
                "DynamoDB_20120810.CreateTable",
                json!({
                    "TableName": "StreamViews",
                    "BillingMode": "PAY_PER_REQUEST",
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "StreamSpecification": {"StreamEnabled": true, "StreamViewType": view}
                }),
            )
            .await;
            crate::dynamodb_test_support::wait_for_table_active(
                &crate::server_router(state.clone(), false),
                "StreamViews",
            )
            .await;
            let arn = table["TableDescription"]["LatestStreamArn"]
                .as_str()
                .unwrap();
            write_mutations(state.clone()).await;
            verify_snapshot_extension(state.clone()).await;
            let records = read_records(state, arn).await;
            assert_eq!(records.len(), 3, "{view}");
            for (ordinal, name) in ["INSERT", "MODIFY", "REMOVE"].into_iter().enumerate() {
                let record = &records[ordinal];
                assert_eq!(record["eventName"], name, "{view} event {ordinal}");
                assert_eq!(record["eventVersion"], "1.1");
                assert_eq!(record["eventSource"], "aws:dynamodb");
                assert_eq!(record["awsRegion"], "us-east-1");
                assert!(record["dynamodb"]["SizeBytes"].as_u64().unwrap() > 0);
                assert!(
                    record["dynamodb"]["ApproximateCreationDateTime"]
                        .as_f64()
                        .is_some_and(|seconds| seconds > 0.0)
                );
                assert_eq!(record["dynamodb"]["Keys"], json!({"pk": {"S": "key"}}));
                assert_eq!(record["dynamodb"]["StreamViewType"], view);
                verify_images(&record["dynamodb"], view, ordinal);
            }
        }
    }
}

async fn verify_snapshot_extension(state: Arc<AppState>) {
    let response = execute_dynamodb_json_body(
        state,
        "DynamoDB_20120810.GetStreamRecords",
        json!({"TableName": "StreamViews"}),
    )
    .await;
    let records = response["Records"].as_array().unwrap();
    assert_eq!(records.len(), 5);
    for (record, value) in records
        .iter()
        .zip([Some("a"), Some("a"), Some("a"), Some("b"), None])
    {
        let expected = value.map(|value| json!({"pk": {"S": "key"}, "value": {"S": value}}));
        assert_eq!(record["Item"], serde_json::to_value(expected).unwrap());
        assert_eq!(record["Keys"], json!({"pk": {"S": "key"}}));
        assert!(record.get("OldImage").is_none());
        assert!(record.get("NewImage").is_none());
    }
}

async fn write_mutations(state: Arc<AppState>) {
    execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.PutItem",
        json!({
            "TableName": "StreamViews", "Item": {"pk": {"S": "key"}, "value": {"S": "a"}}
        }),
    )
    .await;
    // AWS behavioral/dynamodbstreams/
    // check_unchanged_update_and_identical_put_write_no_stream_record.py
    let item = json!({"pk":{"S":"key"}, "value":{"S":"a"}});
    execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.PutItem",
        json!({"TableName":"StreamViews","Item":item}),
    )
    .await;
    let same = execute_dynamodb_json_body(state.clone(), "DynamoDB_20120810.UpdateItem",
        json!({"TableName":"StreamViews","Key":{"pk":{"S":"key"}},"UpdateExpression":"SET #v = :v",
                "ExpressionAttributeNames":{"#v":"value"},"ExpressionAttributeValues":{":v":{"S":"a"}},"ReturnValues":"ALL_NEW"})).await;
    assert_eq!(same["Attributes"], item);
    // AWS behavioral/dynamodbstreams/
    // check_put_item_failing_its_condition_rejected_without_a_stream_record.py
    let (status, refusal) = execute_dynamodb_json(state.clone(), "DynamoDB_20120810.PutItem",
        json!({"TableName":"StreamViews","Item":{"pk":{"S":"key"},"value":{"S":"refused"}},
            "ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"})).await.unwrap_err();
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    let refusal = serde_json::to_value(refusal.0).unwrap();
    assert_eq!(refusal["message"], "The conditional request failed");
    assert_eq!(
        refusal["__type"],
        "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException"
    );
    assert_eq!(refusal["Item"], item);
    let stored = execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.GetItem",
        json!({"TableName":"StreamViews","Key":{"pk":{"S":"key"}},"ConsistentRead":true}),
    )
    .await;
    assert_eq!(stored["Item"], item);
    execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.UpdateItem",
        json!({
            "TableName": "StreamViews", "Key": {"pk": {"S": "key"}},
            "UpdateExpression": "SET #value = :new",
            "ExpressionAttributeNames": {"#value": "value"},
            "ExpressionAttributeValues": {":new": {"S": "b"}}
        }),
    )
    .await;
    execute_dynamodb_json_body(
        state,
        "DynamoDB_20120810.DeleteItem",
        json!({
            "TableName": "StreamViews", "Key": {"pk": {"S": "key"}}
        }),
    )
    .await;
}

async fn read_records(state: Arc<AppState>, arn: &str) -> Vec<Value> {
    let described = execute_dynamodb_json_body(
        state.clone(),
        "DynamoDBStreams_20120810.DescribeStream",
        json!({"StreamArn": arn}),
    )
    .await;
    let mut records = Vec::new();
    for shard in described["StreamDescription"]["Shards"].as_array().unwrap() {
        let iterator = execute_dynamodb_json_body(
            state.clone(), "DynamoDBStreams_20120810.GetShardIterator",
            json!({"StreamArn": arn, "ShardId": shard["ShardId"], "ShardIteratorType": "TRIM_HORIZON"}),
        ).await;
        let mut next = iterator["ShardIterator"].clone();
        // Bounded reads can return an empty page while advancing past an
        // unchanged write.
        for _ in 0..8 {
            let page = execute_dynamodb_json_body(
                state.clone(),
                "DynamoDBStreams_20120810.GetRecords",
                json!({"ShardIterator": next, "Limit": 1}),
            )
            .await;
            let rows = page["Records"].as_array().unwrap();
            assert!(rows.len() <= 1);
            assert!(
                page["NextShardIterator"].is_string(),
                "active shard must remain pollable"
            );
            next = page["NextShardIterator"].clone();
            records.extend(rows.iter().cloned());
        }
    }
    records
}

fn verify_images(record: &Value, view: &str, ordinal: usize) {
    let old = (view == "OLD_IMAGE" || view == "NEW_AND_OLD_IMAGES")
        .then(|| [None, Some("a"), Some("b")][ordinal])
        .flatten();
    let new = (view == "NEW_IMAGE" || view == "NEW_AND_OLD_IMAGES")
        .then(|| [Some("a"), Some("b"), None][ordinal])
        .flatten();
    for (field, value) in [("OldImage", old), ("NewImage", new)] {
        let expected = value.map(|value| json!({"pk": {"S": "key"}, "value": {"S": value}}));
        assert_eq!(
            record.get(field),
            expected.as_ref(),
            "{view} {field} event {ordinal}"
        );
    }
}

/// AWS behavioral/dynamodb/
/// check_create_table_unknown_stream_view_type_rejected.py
#[tokio::test]
async fn given_an_unknown_stream_view_when_creating_or_updating_then_the_table_keeps_its_previous_state()
 {
    let state = Arc::new(AppState::new(
        default_conformance_backends()[0].create_db().await,
    ));
    let name = "StreamViewAdmission";
    let mut create = json!({"TableName":name, "BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "StreamSpecification":{"StreamEnabled":true,"StreamViewType":"NEW_IMAGES"}});
    let expected = "1 validation error detected: Value 'NEW_IMAGES' at \
                    'streamSpecification.streamViewType' failed to satisfy constraint: Member \
                    must satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, \
                    NEW_IMAGE]";
    let (status, error) = execute_dynamodb_json(
        state.clone(),
        "DynamoDB_20120810.CreateTable",
        create.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    let wire = serde_json::to_value(error.0).unwrap();
    assert_eq!(wire["message"], expected);
    assert_eq!(
        wire["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    let (_, error) = execute_dynamodb_json(
        state.clone(),
        "DynamoDB_20120810.DescribeTable",
        json!({"TableName":name}),
    )
    .await
    .unwrap_err();
    let absent = serde_json::to_value(error.0).unwrap();
    assert_eq!(
        absent["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        absent["message"],
        format!("Requested resource not found: Table: {name} not found")
    );
    let update = json!({"TableName":name,"StreamSpecification":create["StreamSpecification"]});
    create["StreamSpecification"]["StreamViewType"] = json!("NEW_AND_OLD_IMAGES");
    let created = execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.CreateTable",
        create.clone(),
    )
    .await;
    crate::dynamodb_test_support::wait_for_table_active(
        &crate::server_router(state.clone(), false),
        create["TableName"].as_str().unwrap(),
    )
    .await;
    let active = execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.DescribeTable",
        json!({"TableName":name}),
    )
    .await;
    assert_eq!(active["Table"]["TableStatus"], "ACTIVE");
    assert_eq!(
        active["Table"]["StreamSpecification"],
        create["StreamSpecification"]
    );
    let arn = active["Table"]["LatestStreamArn"].as_str().unwrap();
    let table_arn = active["Table"]["TableArn"].as_str().unwrap();
    assert!(table_arn.ends_with(&format!(":table/{name}")));
    assert!(
        arn.strip_prefix(&format!("{table_arn}/stream/"))
            .is_some_and(|label| !label.is_empty())
    );
    let (status, error) =
        execute_dynamodb_json(state.clone(), "DynamoDB_20120810.UpdateTable", update)
            .await
            .unwrap_err();
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(serde_json::to_value(error.0).unwrap()["message"], expected);
    // AWS behavioral/dynamodb/
    // check_enabling_a_stream_that_already_exists_rejected.py AWS behavioral/
    // dynamodb/check_stream_view_type_cannot_be_changed_in_place.py
    for view in ["NEW_AND_OLD_IMAGES", "KEYS_ONLY"] {
        let attempted = json!({"TableName":name,"StreamSpecification":{"StreamEnabled":true,"StreamViewType":view}});
        let (status, error) =
            execute_dynamodb_json(state.clone(), "DynamoDB_20120810.UpdateTable", attempted)
                .await
                .unwrap_err();
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
        let wire = serde_json::to_value(error.0).unwrap();
        assert_eq!(
            wire["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(
            wire["message"],
            format!("Table already has an enabled stream: TableName: {name}")
        );
        let after = execute_dynamodb_json_body(
            state.clone(),
            "DynamoDB_20120810.DescribeTable",
            json!({"TableName":name}),
        )
        .await;
        assert_eq!(
            after["Table"]["StreamSpecification"],
            create["StreamSpecification"]
        );
        assert_eq!(
            after["Table"]["LatestStreamArn"],
            created["TableDescription"]["LatestStreamArn"]
        );
    }
}

#[tokio::test]
async fn given_disabled_stream_when_update_has_no_valid_view_then_catalog_and_inventory_stay_empty()
{
    let state = Arc::new(AppState::new(
        default_conformance_backends()[0].create_db().await,
    ));
    let name = "StreamAdmission";
    let table = json!({"TableName":name});
    let create = json!({"TableName":name, "BillingMode":"PAY_PER_REQUEST",
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
        "KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]});
    execute_dynamodb_json_body(state.clone(), "DynamoDB_20120810.CreateTable", create).await;
    crate::dynamodb_test_support::wait_for_table_active(
        &crate::server_router(state.clone(), false),
        name,
    )
    .await;
    for (spec, message) in [
        (
            json!({"StreamEnabled":true}),
            "One or more parameter values were invalid: If stream is being enabled then \
             UpdateViewType is required",
        ),
        (
            json!({"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGE"}),
            "1 validation error detected: Value 'NEW_AND_OLD_IMAGE' at \
             'streamSpecification.streamViewType' failed to satisfy constraint: Member must \
             satisfy enum value set: [OLD_IMAGE, KEYS_ONLY, NEW_AND_OLD_IMAGES, NEW_IMAGE]",
        ),
    ] {
        let request = json!({"TableName":name,"StreamSpecification":spec});
        let (status, err) =
            execute_dynamodb_json(state.clone(), "DynamoDB_20120810.UpdateTable", request)
                .await
                .unwrap_err();
        let error = serde_json::to_value(err.0).unwrap();
        assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            error["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(error["message"], message);
        let desc = execute_dynamodb_json_body(
            state.clone(),
            "DynamoDB_20120810.DescribeTable",
            table.clone(),
        )
        .await;
        assert_eq!(desc["Table"]["TableStatus"], "ACTIVE");
        assert!(
            desc["Table"].get("StreamSpecification").is_none()
                && desc["Table"].get("LatestStreamArn").is_none()
        );
        let streams = execute_dynamodb_json_body(
            state.clone(),
            "DynamoDBStreams_20120810.ListStreams",
            table.clone(),
        )
        .await;
        assert_eq!(streams["Streams"], json!([]));
    }
    let spec = json!({"StreamEnabled":true,"StreamViewType":"NEW_AND_OLD_IMAGES"});
    execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.UpdateTable",
        json!({"TableName":name,"StreamSpecification":spec}),
    )
    .await;
    let desc = execute_dynamodb_json_body(
        state.clone(),
        "DynamoDB_20120810.DescribeTable",
        table.clone(),
    )
    .await;
    let arn = desc["Table"]["LatestStreamArn"].as_str().unwrap();
    assert_eq!(desc["Table"]["StreamSpecification"], spec);
    assert!(arn.starts_with(&format!(
        "{}/stream/",
        desc["Table"]["TableArn"].as_str().unwrap()
    )));
    let streams =
        execute_dynamodb_json_body(state.clone(), "DynamoDBStreams_20120810.ListStreams", table)
            .await;
    let listed: Vec<_> = streams["Streams"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["StreamArn"].as_str().unwrap())
        .collect();
    assert_eq!(listed, [arn]);
    let stream = execute_dynamodb_json_body(
        state,
        "DynamoDBStreams_20120810.DescribeStream",
        json!({"StreamArn":arn}),
    )
    .await;
    assert_eq!(
        stream["StreamDescription"]["StreamViewType"],
        "NEW_AND_OLD_IMAGES"
    );
}
