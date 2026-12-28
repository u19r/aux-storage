use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use storage::DatabaseManager;
use storage_types::{Clock, TimestampMillis};
use tower::ServiceExt as _;

use crate::{
    dynamodb_test_support::{wait_for_table_absent, wait_for_table_active},
    server_router,
    types::AppState,
};

struct ManualClock(AtomicI64);

impl Clock for ManualClock {
    fn now(&self) -> TimestampMillis {
        TimestampMillis::from_timestamp(self.0.load(Ordering::SeqCst))
    }
}

async fn send_dynamodb_request(
    app: Router,
    operation: &str,
    payload: Value,
) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri("/")
            .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
            .header("content-type", "application/x-amz-json-1.0")
            .body(Body::from(serde_json::to_vec(&payload).unwrap()))
            .unwrap(),
    )
    .await
    .unwrap()
}

async fn checked_body(response: axum::response::Response) -> Value {
    let headers = response.headers();
    assert_eq!(headers["content-type"], "application/x-amz-json-1.0");
    let request_id = headers["x-amzn-requestid"].as_bytes();
    assert_eq!(request_id.len(), 52);
    assert!(
        request_id
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    );
    let length = headers["content-length"]
        .to_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let checksum = response.headers()["x-amz-crc32"]
        .to_str()
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(length, bytes.len());
    // Independent reflected IEEE CRC-32 reference, including initial/final
    // complement.
    let mut expected = u32::MAX;
    for byte in &bytes {
        expected ^= u32::from(*byte);
        for _ in 0..8 {
            expected = (expected >> 1) ^ (0xedb8_8320 & 0u32.wrapping_sub(expected & 1));
        }
    }
    assert_eq!(
        checksum, !expected,
        "checksum must cover exact wire bytes as unsigned decimal"
    );
    serde_json::from_slice(&bytes).unwrap()
}

/// Native wire assertions from
/// check_awsjson_epoch_timestamp_survives_two_deserializers.py. External SDK
/// processes and Lambda hosting are outside this route proof.
#[tokio::test]
async fn given_fixed_millisecond_time_when_table_is_created_and_described_then_wire_time_is_equal_numeric_seconds()
 {
    let clock = Arc::new(ManualClock(AtomicI64::new(1_771_945_767_554)));
    let db = DatabaseManager::new_for_test_with_clock(clock.clone())
        .await
        .unwrap();
    let app = server_router(Arc::new(AppState::new(Arc::new(db))), false);
    let created = send_dynamodb_request(
        app.clone(),
        "CreateTable",
        json!({
            "TableName": "EpochWireTime", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
        }),
    )
    .await;
    assert_eq!(created.status(), StatusCode::OK);
    assert!(created.headers().contains_key("x-amz-crc32"));
    let created: Value = checked_body(created).await;
    let described = send_dynamodb_request(
        app.clone(),
        "DescribeTable",
        json!({"TableName": "EpochWireTime"}),
    )
    .await;
    assert_eq!(described.status(), StatusCode::OK);
    let described: Value = checked_body(described).await;
    let timestamp = &described["Table"]["CreationDateTime"];
    assert!(timestamp.is_number());
    assert_eq!(timestamp, &json!(1_771_945_767.554));
    assert_eq!(timestamp, &created["TableDescription"]["CreationDateTime"]);
    clock.0.fetch_add(60_000, Ordering::SeqCst);
    wait_for_table_active(&app, "EpochWireTime").await;
    let name = json!({"TableName":"EpochWireTime"});
    wire_request(&app, "DeleteTable", name.clone(), StatusCode::OK).await;
    clock.0.fetch_add(60_000, Ordering::SeqCst);
    wait_for_table_absent(&app, "EpochWireTime").await;
    let gone = wire_request(&app, "DescribeTable", name, StatusCode::BAD_REQUEST).await;
    assert_eq!(
        gone["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        gone["message"],
        "Requested resource not found: Table: EpochWireTime not found"
    );
}

/// Native wire assertions from
/// check_awsjson_error_code_carrier_is_body_only_rejected.py. SigV4 admission
/// and external SDK/Lambda behavior remain excluded.
#[tokio::test]
async fn given_missing_table_when_describe_runs_then_error_type_is_namespaced_in_body_and_absent_from_headers()
 {
    let db = DatabaseManager::new_for_test().await.unwrap();
    let app = server_router(Arc::new(AppState::new(Arc::new(db))), false);
    let response = send_dynamodb_request(
        app,
        "DescribeTable",
        json!({"TableName": "MissingProtocolTable"}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(!response.headers().contains_key("x-amzn-errortype"));
    assert!(response.headers().contains_key("x-amz-crc32"));
    let body: Value = checked_body(response).await;
    assert_eq!(
        body["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        body["message"],
        "Requested resource not found: Table: MissingProtocolTable not found"
    );
}

fn create_table_payload(table: &str) -> Value {
    json!({"TableName":table,"BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
        "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]})
}

async fn wire_request(app: &Router, action: &str, payload: Value, status: StatusCode) -> Value {
    let response = send_dynamodb_request(app.clone(), action, payload).await;
    assert_eq!(response.status(), status, "{action}");
    checked_body(response).await
}

#[tokio::test]
async fn given_non_string_table_name_when_table_control_runs_then_the_token_type_determines_the_error()
 {
    let db = DatabaseManager::new_for_test().await.unwrap();
    let app = server_router(Arc::new(AppState::new(Arc::new(db))), false);
    let table = "WireTypeTable";
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    let ser = "com.amazon.coral.service#SerializationException";
    for operation in ["CreateTable", "DescribeTable", "DeleteTable"] {
        for (name, message) in [
            (
                json!(42),
                Some("NUMBER_VALUE cannot be converted to String"),
            ),
            (
                json!(3.25),
                Some("DECIMAL_VALUE cannot be converted to String"),
            ),
            (
                json!(true),
                Some("TRUE_VALUE cannot be converted to String"),
            ),
            (
                json!(false),
                Some("FALSE_VALUE cannot be converted to String"),
            ),
            (
                json!({"name":table}),
                Some("Start of structure or map found where not expected"),
            ),
            (json!([table]), None),
        ] {
            let mut payload = if operation == "CreateTable" {
                create_table_payload(table)
            } else {
                json!({})
            };
            payload["TableName"] = name;
            let mut expected = json!({"__type":ser});
            if let Some(message) = message {
                expected["Message"] = json!(message);
            }
            assert_eq!(wire_request(&app, operation, payload, bad).await, expected);
        }
        if operation == "CreateTable" {
            let created = wire_request(&app, operation, create_table_payload(table), ok).await;
            assert_eq!(created["TableDescription"]["TableName"], table);
            wait_for_table_active(&app, table).await;
        } else {
            let missing = wire_request(
                &app,
                operation,
                json!({"TableName":"MissingWireTable"}),
                bad,
            )
            .await;
            assert_eq!(
                missing["__type"],
                "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
            );
        }
    }
    let table_param = json!({"TableName":table});
    let described = wire_request(&app, "DescribeTable", table_param.clone(), ok).await;
    assert_eq!(described["Table"]["TableStatus"], "ACTIVE");
    assert_eq!(described["Table"]["TableName"], table);
    assert_eq!(
        wire_request(&app, "ListTables", json!({}), ok).await["TableNames"],
        json!([table])
    );
    assert_eq!(
        wire_request(&app, "DeleteTable", table_param.clone(), ok).await["TableDescription"]
            ["TableName"],
        table
    );
    wait_for_table_absent(&app, table).await;
    assert_eq!(
        wire_request(&app, "DescribeTable", table_param, bad).await["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
}

#[tokio::test]
async fn given_utf8_item_when_read_or_refused_then_headers_cover_the_exact_response_and_the_item_survives()
 {
    let db = DatabaseManager::new_for_test().await.unwrap();
    let app = server_router(Arc::new(AppState::new(Arc::new(db))), false);
    let table = "WireHeaders";
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    wire_request(&app, "CreateTable", create_table_payload(table), ok).await;
    wait_for_table_active(&app, table).await;
    let before = json!({"pk":{"S":"control-before"}});
    let after = json!({"pk":{"S":"control-after"}});
    let item = json!({"pk":{"S":"k1"},"text":{"S":"東京 café"}});
    for row in [&before, &item] {
        wire_request(&app, "PutItem", json!({"TableName":table,"Item":row}), ok).await;
        let read = wire_request(
            &app,
            "GetItem",
            json!({"TableName":table,"Key":{"pk":row["pk"]},"ConsistentRead":true}),
            ok,
        )
        .await;
        assert_eq!(&read["Item"], row);
    }
    assert_eq!(
        wire_request(&app, "ListTables", json!({"Limit":1}), ok).await["TableNames"],
        json!([table])
    );
    for (action, payload, code, message) in [
        (
            "PutItem",
            json!({"TableName":table,"Item":{"pk":{"S":"k1"}},"ConditionExpression":"attribute_not_exists(pk)"}),
            "ConditionalCheckFailedException",
            "The conditional request failed",
        ),
        (
            "DescribeTable",
            json!({"TableName":"WireTableMissing"}),
            "ResourceNotFoundException",
            "Requested resource not found: Table: WireTableMissing not found",
        ),
        (
            "GetItem",
            json!({"TableName":table,"Key":{"pk":{"N":"1"}}}),
            "ValidationException",
            "The provided key element does not match the schema",
        ),
    ] {
        let reply = wire_request(&app, action, payload, bad).await;
        assert_eq!(
            reply["__type"]
                .as_str()
                .unwrap()
                .split('#')
                .next_back()
                .unwrap(),
            code
        );
        assert_eq!(reply["message"], message);
    }
    let response = send_dynamodb_request(
        app.clone(),
        "GetItem",
        json!({"TableName":table,"Key":{"pk":{"S":"k1"}},"ConsistentRead":true}),
    )
    .await;
    assert_eq!(response.status(), ok);
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, usize::MAX).await.unwrap();
    assert!(bytes.iter().any(|b| *b >= 128));
    let preserved = checked_body(axum::response::Response::from_parts(
        parts,
        Body::from(bytes),
    ))
    .await;
    assert_eq!(preserved["Item"], item);
    wire_request(&app, "PutItem", json!({"TableName":table,"Item":after}), ok).await;
    assert_eq!(
        wire_request(
            &app,
            "GetItem",
            json!({"TableName":table,"Key":after,"ConsistentRead":true}),
            ok
        )
        .await["Item"],
        after
    );
}

#[tokio::test]
async fn given_malformed_batch_map_or_oversized_body_when_writing_then_the_wire_error_and_stored_row_are_exact()
 {
    let db = DatabaseManager::new_for_test().await.unwrap();
    let app = server_router(Arc::new(AppState::new(Arc::new(db))), false);
    let table = "WireBatch";
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    wire_request(&app, "CreateTable", create_table_payload(table), ok).await;
    wait_for_table_active(&app, table).await;
    let item = json!({"pk":{"S":"control"}});
    let write = json!({"RequestItems":{table:[{"PutRequest":{"Item":item}}]}});
    assert_eq!(
        wire_request(&app, "BatchWriteItem", write, ok).await,
        json!({"UnprocessedItems":{}})
    );
    assert_eq!(
        wire_request(
            &app,
            "GetItem",
            json!({"TableName":table,"Key":item,"ConsistentRead":true}),
            ok
        )
        .await["Item"],
        item
    );
    assert_eq!(
        wire_request(
            &app,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
            ok
        )
        .await["Items"],
        json!([item])
    );
    for (value, message) in [
        (json!("oops"), Some("Unexpected field type")),
        (json!(42), Some("Unexpected field type")),
        (json!(["a", "b"]), None),
    ] {
        let mut expected = json!({"__type":"com.amazon.coral.service#SerializationException"});
        if let Some(message) = message {
            expected["Message"] = json!(message);
        }
        assert_eq!(
            wire_request(&app, "BatchWriteItem", json!({"RequestItems":value}), bad).await,
            expected
        );
    }
    let limit = crate::constants::DYNAMODB_JSON_BODY_LIMIT_BYTES;
    for size in [1024, limit, limit + 1] {
        let mut payload = br#"{"RequestItems":{},"pad":""#.to_vec();
        payload.resize(size - 2, b'a');
        payload.extend_from_slice(br#""}"#);
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/storage")
                    .header("x-amz-target", "DynamoDB_20120810.BatchWriteItem")
                    .header("content-type", "application/x-amz-json-1.0")
                    .body(Body::from(payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        if size <= limit {
            assert_eq!(response.status(), bad);
            let error = checked_body(response).await;
            assert_eq!(
                error,
                json!({"__type":"com.amazon.coral.validate#ValidationException","message":"The requestItems parameter is required for BatchWriteItem"})
            );
        } else {
            assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(response.headers()["content-length"], "0");
            assert_eq!(
                response
                    .extensions()
                    .get::<hyper::ext::ReasonPhrase>()
                    .unwrap()
                    .as_bytes(),
                b"Request Entity Too Large"
            );
            assert_eq!(response.headers()["connection"], "close");
            assert!(!response.headers().contains_key("content-type"));
            assert!(
                to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }
    assert_eq!(
        wire_request(
            &app,
            "Scan",
            json!({"TableName":table,"ConsistentRead":true}),
            ok
        )
        .await["Items"],
        json!([item])
    );
    assert_eq!(
        wire_request(&app, "DeleteTable", json!({"TableName":table}), ok).await["TableDescription"]
            ["TableName"],
        table
    );
    wait_for_table_absent(&app, table).await;
    assert_eq!(
        wire_request(&app, "DescribeTable", json!({"TableName":table}), bad).await["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
}

#[tokio::test]
async fn given_two_unpaired_regions_when_table_names_match_then_items_indexes_and_delete_protection_are_local()
 {
    let provider = std::env::var("STORAGE_TEST_BACKEND").unwrap_or_else(|_| "sqlite".into());
    let directory = tempfile::tempdir().unwrap();
    let mut fixtures = Vec::new();
    let mut apps = Vec::new();
    for region in ["us-east-1", "us-west-2"] {
        let fixture = storage::NativeTestBackend::new(&provider, &directory.path().join(region));
        let mut config = config::RootConfig::default();
        config.features.backends = fixture.backends.clone();
        config.features.runtime.enable_background_workers = false;
        config.dynamodb_identity = Some(storage_types::MessagingIdentity {
            region: region.into(),
            ..Default::default()
        });
        let manager = storage::startup::RuntimeConfig::from_file(&config)
            .unwrap()
            .open()
            .await
            .unwrap();
        apps.push(server_router(
            Arc::new(AppState::new(Arc::new(manager))),
            false,
        ));
        fixtures.push(fixture);
    }
    let [home, away] = apps.as_slice() else {
        unreachable!()
    };
    let ok = StatusCode::OK;
    let bad = StatusCode::BAD_REQUEST;
    let table = "RegionIndex";
    let address = json!({"TableName":table});
    let mut create = create_table_payload(table);
    create["StreamSpecification"] = json!({"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"});
    create["AttributeDefinitions"]
        .as_array_mut()
        .unwrap()
        .push(json!({"AttributeName":"gsi1pk","AttributeType":"S"}));
    create["GlobalSecondaryIndexes"] = json!([{"IndexName":"byBucket","KeySchema":[{"AttributeName":"gsi1pk","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]);
    let row = |key: &str, bucket: &str, body: &str| json!({"pk":{"S":key},"gsi1pk":{"S":bucket},"body":{"S":body}});
    let home_row = row("ITEM#HOME", "BUCKET#HOME", "home-payload");
    let away_row = row("ITEM#AWAY", "BUCKET#AWAY", "away-payload");
    wire_request(away, "CreateTable", create.clone(), ok).await;
    wait_for_table_active(away, table).await;
    let away_table = wire_request(away, "DescribeTable", address.clone(), ok).await;
    let arn = away_table["Table"]["TableArn"].as_str().unwrap();
    assert_eq!(arn.split(':').nth(3), Some("us-west-2"));
    let get =
        |item: &Value| json!({"TableName":table,"Key":{"pk":item["pk"]},"ConsistentRead":true});
    let query = |bucket: &str| json!({"TableName":table,"IndexName":"byBucket","KeyConditionExpression":"gsi1pk = :p","ExpressionAttributeValues":{":p":{"S":bucket}}});
    wire_request(
        away,
        "PutItem",
        json!({"TableName":table,"Item":away_row}),
        ok,
    )
    .await;
    let missing = wire_request(home, "DescribeTable", address.clone(), bad).await;
    assert_eq!(
        missing["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        missing["message"],
        format!("Requested resource not found: Table: {table} not found")
    );
    let missing = wire_request(home, "DeleteTable", address.clone(), bad).await;
    assert_eq!(
        missing["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        missing["message"],
        format!("Requested resource not found: Table: {table} not found")
    );
    let missing = wire_request(
        home,
        "PutItem",
        json!({"TableName":table,"Item":home_row}),
        bad,
    )
    .await;
    assert_eq!(
        missing["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(missing["message"], "Requested resource not found");
    let foreign = wire_request(home, "DescribeTable", json!({"TableName":arn}), bad).await;
    assert_eq!(
        foreign["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(
        foreign["message"],
        format!("1 validation error detected: Invalid AWS region in '{arn}'")
    );
    let kept = wire_request(away, "DescribeTable", json!({"TableName":arn}), ok).await;
    assert_eq!(kept["Table"]["TableName"], table);
    assert_eq!(kept["Table"]["TableStatus"], "ACTIVE");
    assert_eq!(
        wire_request(away, "GetItem", get(&away_row), ok).await["Item"],
        away_row
    );

    assert_eq!(
        wire_request(home, "CreateTable", create, ok).await["TableDescription"]["TableName"],
        table
    );
    wait_for_table_active(home, table).await;
    let own_table = wire_request(home, "DescribeTable", address.clone(), ok).await;
    assert_eq!(own_table["Table"]["TableStatus"], "ACTIVE");
    assert_eq!(
        own_table["Table"]["TableArn"]
            .as_str()
            .unwrap()
            .split(':')
            .nth(3),
        Some("us-east-1")
    );
    let table_id = |description: &Value| {
        uuid::Uuid::parse_str(description["Table"]["TableId"].as_str().unwrap()).unwrap()
    };
    let home_id = table_id(&own_table);
    let away_id = table_id(&away_table);
    assert_ne!(home_id, away_id);
    for (app, local_id, foreign_id) in [(home, home_id, away_id), (away, away_id, home_id)] {
        let stream_read =
            |id: uuid::Uuid| json!({"TableName":table,"TableHistoryId":id.as_bytes(),"Limit":1});
        let local = wire_request(app, "GetStreamRecords", stream_read(local_id), ok).await;
        assert!(local["Records"].is_array());
        let foreign = wire_request(app, "GetStreamRecords", stream_read(foreign_id), bad).await;
        assert_eq!(
            foreign["__type"],
            "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
        );
        assert!(foreign.get("Records").is_none());
    }
    let shared = |region: &str| json!({"pk":{"S":"shared-key"},"home":{"S":region}});
    for (app, region) in [(home, "us-east-1"), (away, "us-west-2")] {
        wire_request(
            app,
            "PutItem",
            json!({"TableName":table,"Item":shared(region)}),
            ok,
        )
        .await;
    }
    for (app, region) in [(home, "us-east-1"), (away, "us-west-2")] {
        assert_eq!(
            wire_request(app, "GetItem", get(&shared(region)), ok).await["Item"],
            shared(region)
        );
    }
    wire_request(
        home,
        "PutItem",
        json!({"TableName":table,"Item":home_row}),
        ok,
    )
    .await;
    for (app, own, other) in [(home, &home_row, &away_row), (away, &away_row, &home_row)] {
        let bucket = |r: &Value| r["gsi1pk"]["S"].as_str().unwrap().to_owned();
        let rows = wire_request(app, "Query", query(&bucket(own)), ok).await;
        assert_eq!(rows["Items"], json!([own]));
        assert_eq!(
            wire_request(app, "Query", query(&bucket(other)), ok).await["Items"],
            json!([])
        );
        assert_eq!(
            wire_request(app, "GetItem", get(own), ok).await["Item"],
            *own
        );
        assert!(
            wire_request(app, "GetItem", get(other), ok)
                .await
                .get("Item")
                .is_none()
        );
    }
    let mut strong = query("BUCKET#AWAY");
    strong["ConsistentRead"] = json!(true);
    let error = wire_request(away, "Query", strong, bad).await;
    assert_eq!(
        error["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(
        error["message"],
        "Consistent reads are not supported on global secondary indexes"
    );

    wire_request(
        home,
        "UpdateTable",
        json!({"TableName":table,"DeletionProtectionEnabled":true}),
        ok,
    )
    .await;
    let peer = wire_request(away, "DescribeTable", address.clone(), ok).await;
    assert_eq!(peer["Table"]["DeletionProtectionEnabled"], false);
    let error = wire_request(home, "DeleteTable", address.clone(), bad).await;
    assert_eq!(
        error["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(
        error["message"],
        "Resource cannot be deleted as it is currently protected against deletion. Disable \
         deletion protection first."
    );
    assert_eq!(
        wire_request(away, "DeleteTable", address.clone(), ok).await["TableDescription"]
            ["TableName"],
        table
    );
    wait_for_table_absent(away, table).await;
    let missing = wire_request(away, "DescribeTable", address.clone(), bad).await;
    assert_eq!(
        missing["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
    assert_eq!(
        missing["message"],
        format!("Requested resource not found: Table: {table} not found")
    );
    let kept = wire_request(home, "DescribeTable", address.clone(), ok).await;
    assert_eq!(kept["Table"]["TableStatus"], "ACTIVE");
    assert_eq!(kept["Table"]["DeletionProtectionEnabled"], true);
    assert_eq!(
        wire_request(home, "GetItem", get(&shared("us-east-1")), ok).await["Item"],
        shared("us-east-1")
    );
    for (app, present) in [(home, true), (away, false)] {
        let names = wire_request(app, "ListTables", json!({}), ok).await;
        assert_eq!(
            names["TableNames"]
                .as_array()
                .unwrap()
                .iter()
                .any(|name| name == table),
            present
        );
    }
    wire_request(
        home,
        "UpdateTable",
        json!({"TableName":table,"DeletionProtectionEnabled":false}),
        ok,
    )
    .await;
    wire_request(home, "DeleteTable", address.clone(), ok).await;
    wait_for_table_absent(home, table).await;
    assert_eq!(
        wire_request(home, "DescribeTable", address, bad).await["__type"],
        "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
    );
}

#[tokio::test]
async fn given_disabled_optional_workers_when_public_tables_change_then_required_lifecycle_finishes_and_shuts_down()
 {
    // This constructor disables database jobs; only the required lifecycle
    // worker runs.
    let clock = Arc::new(ManualClock(AtomicI64::new(1_771_945_767_554)));
    let db = Arc::new(
        DatabaseManager::new_for_test_with_clock(clock.clone())
            .await
            .unwrap(),
    );
    let app = server_router(Arc::new(AppState::new(db.clone())), false);
    let table = "RequiredLifecycle";
    let created = wire_request(
        &app,
        "CreateTable",
        create_table_payload(table),
        StatusCode::OK,
    )
    .await;
    assert_eq!(created["TableDescription"]["TableStatus"], "CREATING");
    let pending = wire_request(
        &app,
        "DescribeTable",
        json!({"TableName":table}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(pending["Table"]["TableStatus"], "CREATING");
    clock.0.fetch_add(60_000, Ordering::SeqCst);
    wait_for_table_active(&app, table).await;
    wire_request(
        &app,
        "PutItem",
        json!({"TableName":table,"Item":{"pk":{"S":"ready"}}}),
        StatusCode::OK,
    )
    .await;
    let deleted = wire_request(
        &app,
        "DeleteTable",
        json!({"TableName":table}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(deleted["TableDescription"]["TableStatus"], "DELETING");
    let pending = wire_request(
        &app,
        "DescribeTable",
        json!({"TableName":table}),
        StatusCode::OK,
    )
    .await;
    assert_eq!(pending["Table"]["TableStatus"], "DELETING");
    clock.0.fetch_add(60_000, Ordering::SeqCst);
    wait_for_table_absent(&app, table).await;
    db.shutdown_background_services().await.unwrap();
}
