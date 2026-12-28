//! The SQS JSON protocol (`application/x-amz-json-1.0`).

use http_error::HttpApiError;
use serde::de::DeserializeOwned;

use super::{
    JSON_CONTENT_TYPE, JSON_TARGET_PREFIX, QueueAction, QueueRequest, QueueResponse,
    RequestMembers, WireResponse, invalid_action,
};
use crate::sqs_json_error_type;

pub(super) fn decode(
    target: Option<&str>,
    body: &[u8],
    queue_url: Option<&str>,
) -> Result<QueueRequest, HttpApiError> {
    if target.is_none() {
        return Err(HttpApiError::aws_query_error(
            "UnknownOperationException",
            "",
            400,
        ));
    }
    let name = target.and_then(|target| target.strip_prefix(JSON_TARGET_PREFIX));
    let action = name
        .and_then(QueueAction::from_name)
        .ok_or_else(|| invalid_action(name.or(target)))?;
    let Some(queue_url) = queue_url else {
        return QueueRequest::decode(action, JsonBody(body));
    };
    // Only a JSON request posted to a queue URL reads its body twice.
    let mut members: serde_json::Value = JsonBody(body)
        .into_request()
        .map_err(|error| super::members_error(action, &error))?;
    // `PublishMessage` names its queue inside `Message`.
    let target = if action == QueueAction::PublishMessage {
        members.get_mut("Message")
    } else {
        Some(&mut members)
    };
    if let Some(target) = target.and_then(serde_json::Value::as_object_mut) {
        target.entry("QueueUrl").or_insert_with(|| queue_url.into());
    }
    QueueRequest::decode(action, members)
}

/// A JSON body decodes straight into the typed request; unknown members are
/// ignored (D3).
struct JsonBody<'a>(&'a [u8]);

impl JsonBody<'_> {
    fn parse<T: DeserializeOwned>(&self) -> Result<T, super::MembersError> {
        let mut body = serde_json::Deserializer::from_slice(self.0);
        let request = serde_path_to_error::deserialize(&mut body)?;
        body.end().map_err(|error| {
            super::MembersError::new(serde_path_to_error::Track::new().path(), error)
        })?;
        Ok(request)
    }
}

impl RequestMembers for JsonBody<'_> {
    fn into_request<T: DeserializeOwned>(self) -> Result<T, super::MembersError> {
        match self.parse() {
            // Treat a null member like an omitted member.
            Err(error) if error.inner().to_string().starts_with("invalid type: null") => {
                self.parse::<serde_json::Value>()?.into_request()
            }
            result => result,
        }
    }
}

pub(super) fn encode_success(response: &QueueResponse) -> WireResponse {
    let body = match response {
        QueueResponse::GetQueueAttributes(result) if result.attributes.is_empty() => b"{}".to_vec(),
        QueueResponse::ReceiveMessage(result) if result.messages.is_empty() => b"{}".to_vec(),
        QueueResponse::ListDeadLetterSourceQueues(result) => {
            serde_json::to_vec(&DeadLetterSources {
                queue_urls: &result.queue_urls,
                next_token: &result.next_token,
            })
            .unwrap_or_default()
        }
        _ => response.json_body(),
    };
    WireResponse {
        status: 200,
        content_type: JSON_CONTENT_TYPE,
        headers: Vec::new(),
        body,
    }
}

pub(super) fn encode_error(error: &HttpApiError) -> WireResponse {
    if error.error_type == "UnknownOperationException" {
        let (content_type, body) = if error.status_code == 404 {
            ("text/xml", b"<UnknownOperationException/>\n".to_vec())
        } else {
            (
                JSON_CONTENT_TYPE,
                br#"{"__type":"com.amazon.coral.service#UnknownOperationException"}"#.to_vec(),
            )
        };
        return WireResponse {
            status: error.status_code,
            content_type,
            headers: Vec::new(),
            body,
        };
    }
    let message_member = if error.error_type == "SerializationException" {
        "Message"
    } else {
        "message"
    };
    let body = serde_json::json!({
        "__type": sqs_json_error_type(&error.error_type),
        message_member: error.message,
    });
    WireResponse {
        status: error.status_code,
        content_type: JSON_CONTENT_TYPE,
        headers: Vec::new(),
        body: body.to_string().into_bytes(),
    }
}

#[derive(serde::Serialize)]
struct DeadLetterSources<'a> {
    #[serde(rename = "queueUrls", skip_serializing_if = "Vec::is_empty")]
    queue_urls: &'a Vec<String>,
    #[serde(rename = "NextToken", skip_serializing_if = "Option::is_none")]
    next_token: &'a Option<String>,
}
