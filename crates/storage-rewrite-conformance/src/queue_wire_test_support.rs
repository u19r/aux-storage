//! Real SQS JSON decode, manager dispatch and response encoding for provider
//! tests.

use http_error::HttpApiError;
use queue::{QueueEndpoint, QueueManager};
use queue_provider::wire::{
    QueueProtocol, WireRequestParts, decode_wire_request, encode_error, encode_success,
};
use serde_json::{Value, json};

use super::test_support::TestStore;

pub(super) const BASE_URL: &str = "http://aux.test/queue";

/// Sends use the system clock, so ordinary wire tests use it for storage too.
pub(super) fn manager(store: &TestStore) -> QueueManager {
    store.use_system_time();
    QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: BASE_URL.to_owned(),
    })
}

pub(super) struct Reply {
    status: u16,
    /// The AWS error code (the `x-amzn-query-error` header), empty on success.
    code: String,
    message: String,
    body: Value,
}

impl Reply {
    pub(super) fn succeeded(self) -> Value {
        assert_eq!(self.status, 200, "{}", self.body);
        self.body
    }

    pub(super) fn assert_refused(&self, code: &str, message: &str) {
        assert!(self.body.get("Successful").is_none() && self.body.get("Failed").is_none());
        assert_eq!(
            (self.status, self.code.as_str(), self.message.as_str()),
            (400, code, message),
            "{}",
            self.body
        );
    }
}

/// One SQS JSON request through decode, dispatch, and encode.
pub(super) async fn call(manager: &QueueManager, action: &str, body: Value) -> Reply {
    let target = format!("AmazonSQS.{action}");
    let body = body.to_string();
    let response = match decode_wire_request(WireRequestParts {
        content_type: Some("application/x-amz-json-1.0"),
        target: Some(&target),
        body: body.as_bytes(),
        queue_url: None,
    }) {
        Ok(wire) => match manager.dispatch(wire.request, || {}).await {
            Ok(response) => encode_success(QueueProtocol::Json, "test", &response),
            Err(error) => encode_error(QueueProtocol::Json, "test", &HttpApiError::from(error)),
        },
        Err(rejection) => encode_error(rejection.protocol, "test", &rejection.error),
    };
    let value: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    let code = response
        .headers
        .iter()
        .find(|(name, _)| *name == "x-amzn-query-error")
        .and_then(|(_, value)| value.split(';').next())
        .unwrap_or_default()
        .to_owned();
    let message = value
        .get("message")
        .or_else(|| value.get("Message"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    Reply {
        status: response.status,
        code,
        message,
        body: value,
    }
}

pub(super) async fn sqs(manager: &QueueManager, action: &str, body: Value) -> (u16, Value) {
    let reply = call(manager, action, body).await;
    (reply.status, reply.body)
}

pub(super) async fn ok(manager: &QueueManager, action: &str, body: Value) -> Value {
    call(manager, action, body).await.succeeded()
}

pub(super) fn unique(label: &str) -> String {
    format!("{label}{}", uuid::Uuid::new_v4().simple())
}

pub(super) async fn create_named(manager: &QueueManager, name: &str, extra: Value) -> String {
    let mut body = json!({"QueueName": name});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().cloned().unwrap_or_default());
    ok(manager, "CreateQueue", body).await["QueueUrl"]
        .as_str()
        .unwrap()
        .to_owned()
}

pub(super) async fn create(manager: &QueueManager, label: &str, extra: Value) -> String {
    create_named(manager, &unique(label), extra).await
}
