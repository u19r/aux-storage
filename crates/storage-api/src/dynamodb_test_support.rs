//! Table setup waits use the same public route as the operation under test.

use std::time::Duration;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use tower::ServiceExt as _;

pub(crate) async fn wait_for_table_active(app: &Router, table_name: &str) {
    wait_for_table(app, table_name, Some("ACTIVE")).await;
}

#[cfg(feature = "sqlite")]
pub(crate) async fn wait_for_table_absent(app: &Router, table_name: &str) {
    wait_for_table(app, table_name, None).await;
}

async fn wait_for_table(app: &Router, table_name: &str, expected_status: Option<&str>) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = app
                .clone()
                .oneshot(
                    Request::post("/")
                        .header("x-amz-target", "DynamoDB_20120810.DescribeTable")
                        .header("content-type", "application/x-amz-json-1.0")
                        .body(Body::from(json!({"TableName":table_name}).to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body: Value =
                serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                    .unwrap();
            match expected_status {
                Some(expected) => {
                    assert_eq!(status, StatusCode::OK, "DescribeTable: {body}");
                    if body["Table"]["TableStatus"] == expected {
                        return;
                    }
                }
                None => {
                    if status == StatusCode::BAD_REQUEST
                        && body["__type"]
                            == "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
                    {
                        return;
                    }
                    assert_eq!(status, StatusCode::OK, "DescribeTable: {body}");
                    assert_eq!(body["Table"]["TableStatus"], "DELETING");
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("table {table_name} did not reach {expected_status:?}"));
}
