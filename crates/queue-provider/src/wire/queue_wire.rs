use http_error::HttpApiError;
use serde::de::DeserializeOwned;

use crate::{
    ChangeMessageVisibilityBatchRequest, ChangeMessageVisibilityBatchResponse,
    ChangeMessageVisibilityRequest, CreateQueueRequest, CreateQueueResponse,
    DeleteMessageBatchRequest, DeleteMessageBatchResponse, DeleteMessageRequest,
    DeleteQueueRequest, GetQueueAttributesRequest, GetQueueAttributesResponse, GetQueueUrlRequest,
    GetQueueUrlResponse, ListDeadLetterSourceQueuesRequest, ListDeadLetterSourceQueuesResponse,
    ListQueueTagsRequest, ListQueueTagsResponse, ListQueuesRequest, ListQueuesResponse,
    PublishMessageRequest, PurgeQueueRequest, QueueResult, ReceiveMessageRequest,
    ReceiveMessageResponse, SQS_INVALID_ACTION_ERROR_TYPE, SQS_INVALID_PARAMETER_VALUE_ERROR_TYPE,
    SendMessageBatchRequest, SendMessageBatchResponse, SendMessageRequest, SendMessageResponse,
    SetQueueAttributesRequest, TagQueueRequest, UntagQueueRequest, UpdateMessageSnapshotRequest,
    request_validation::QueueRequestValidation,
};

pub(crate) const JSON_CONTENT_TYPE: &str = "application/x-amz-json-1.0";
pub(crate) const QUERY_CONTENT_TYPE: &str = "application/x-www-form-urlencoded";
pub(crate) const JSON_TARGET_PREFIX: &str = "AmazonSQS.";

/// The two SQS protocols. JSON is `application/x-amz-json-1.0` with an
/// `X-Amz-Target` header; Query is a form body with an `Action` field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueProtocol {
    Json,
    Query,
}

impl QueueProtocol {
    /// The protocol of a request body. A body that is not a form is answered
    /// in JSON.
    #[must_use]
    pub fn of(content_type: Option<&str>) -> Self {
        if has_media_type(content_type, QUERY_CONTENT_TYPE) {
            Self::Query
        } else {
            Self::Json
        }
    }
}

/// The HTTP parts of one SQS request that the wire owner reads.
#[derive(Clone, Copy)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct WireRequestParts<'a> {
    pub content_type: Option<&'a str>,
    pub target: Option<&'a str>,
    pub body: &'a [u8],
    /// The queue URL that the request was posted to. It is the `QueueUrl`
    /// member when the body has none; a body `QueueUrl` wins (not probed).
    pub queue_url: Option<&'a str>,
}

#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct QueueWireRequest {
    pub protocol: QueueProtocol,
    pub request: QueueRequest,
}

/// A request that failed before dispatch, with the protocol of its answer.
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct QueueWireRejection {
    pub protocol: QueueProtocol,
    pub error: HttpApiError,
}

/// One encoded SQS response. The host copies it to HTTP without change.
#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct WireResponse {
    pub status: u16,
    pub content_type: &'static str,
    /// Lower-case names: `x-amzn-requestid`, `x-amzn-query-error`,
    /// `retry-after`.
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

/// Decode and validate one request. The answer to a rejection uses the
/// protocol of the request body.
pub fn decode_wire_request(
    parts: WireRequestParts<'_>,
) -> Result<QueueWireRequest, QueueWireRejection> {
    let protocol = QueueProtocol::of(parts.content_type);
    let request = match protocol {
        QueueProtocol::Json if has_media_type(parts.content_type, JSON_CONTENT_TYPE) => {
            super::json::decode(parts.target, parts.body, parts.queue_url)
        }
        QueueProtocol::Json => Err(HttpApiError::aws_query_error(
            "UnknownOperationException",
            "",
            404,
        )),
        QueueProtocol::Query => super::query::decode(parts.body, parts.queue_url),
    };
    request
        .map(|request| QueueWireRequest { protocol, request })
        .map_err(|error| QueueWireRejection {
            protocol,
            error: sqs_decode_error(error),
        })
}

/// A decoder's generic validation error takes the SQS type of its text.
fn sqs_decode_error(error: HttpApiError) -> HttpApiError {
    if error.error_type != HttpApiError::validation_error("").error_type {
        return error;
    }
    let error_type = crate::sqs_validation_error_type(&error.message);
    HttpApiError::aws_query_error(error_type, error.message, 400)
}

#[must_use]
pub fn encode_success(
    protocol: QueueProtocol,
    request_id: &str,
    response: &QueueResponse,
) -> WireResponse {
    let mut encoded = match protocol {
        QueueProtocol::Json => super::json::encode_success(response),
        QueueProtocol::Query => super::query_xml::encode_success(request_id, response),
    };
    encoded
        .headers
        .push(("x-amzn-requestid", request_id.to_owned()));
    encoded
}

/// The error shape of both protocols. The `x-amzn-query-error` code is the
/// full stored error type; the fault is `Sender` for 4xx and `Receiver` for
/// 5xx.
#[must_use]
pub fn encode_error(
    protocol: QueueProtocol,
    request_id: &str,
    error: &HttpApiError,
) -> WireResponse {
    let fault = if error.status_code >= 500 {
        "Receiver"
    } else {
        "Sender"
    };
    let mut response = match protocol {
        QueueProtocol::Json => super::json::encode_error(error),
        QueueProtocol::Query => super::query_xml::encode_error(request_id, error, fault),
    };
    response
        .headers
        .push(("x-amzn-requestid", request_id.to_owned()));
    response.headers.push((
        "x-amzn-query-error",
        format!("{};{fault}", error.error_type),
    ));
    for (name, value) in &error.response_headers {
        if name.eq_ignore_ascii_case("retry-after") {
            response.headers.push(("retry-after", value.clone()));
        }
    }
    response
}

/// Compare the complete media type, without its parameters. HTTP type and
/// subtype tokens are case-insensitive (RFC 9110 section 8.3.1).
fn has_media_type(content_type: Option<&str>, expected: &str) -> bool {
    content_type.is_some_and(|value| {
        value
            .split(';')
            .next()
            .unwrap_or_default()
            .trim_matches([' ', '\t'])
            .eq_ignore_ascii_case(expected)
    })
}

/// A typed decode error. A missing required member is 400 `MissingParameter`
/// with the AWS text (AWS documentation); serde names the member only in
/// its message, so the member is read from it. A member of a batch entry
/// is named with its entry, such as `DeleteMessageBatchRequestEntry.2.Id`
/// (review L2). Other errors are 400 `InvalidParameterValue`.
pub(crate) fn members_error(action: QueueAction, error: &MembersError) -> HttpApiError {
    let text = error.inner().to_string();
    if let Some(member) = text
        .strip_prefix("missing field `")
        .and_then(|rest| rest.split('`').next())
    {
        let entry = error.path().iter().find_map(|segment| match segment {
            serde_path_to_error::Segment::Seq { index } => Some(index + 1),
            _ => None,
        });
        let member = match entry {
            Some(entry) => format!("{}RequestEntry.{entry}.{member}", action.name()),
            None => member.to_owned(),
        };
        return HttpApiError::aws_query_error(
            crate::SQS_MISSING_PARAMETER_ERROR_TYPE,
            format!("The request must contain the parameter {member}."),
            400,
        );
    }
    if matches!(error.path().iter().next(), Some(serde_path_to_error::Segment::Map { key }) if key == "MessageAttributeNames")
    {
        let message = if text.contains("expected a string")
            && (text.starts_with("invalid type: integer")
                || text.starts_with("invalid type: floating point"))
        {
            "NUMBER_VALUE cannot be converted to String"
        } else if text.contains("expected a string")
            && (text.starts_with("invalid type: map") || text.starts_with("invalid type: sequence"))
        {
            "Start of structure or map found where not expected"
        } else {
            "Unexpected field type"
        };
        return HttpApiError::aws_query_error("SerializationException", message, 400);
    }
    // The serde text names Rust types; the client gets only the class.
    HttpApiError::aws_query_error(
        SQS_INVALID_PARAMETER_VALUE_ERROR_TYPE,
        "A parameter has a value of the wrong type or format.",
        400,
    )
}

/// 400 `InvalidAction` for a missing or unknown action name.
pub(crate) fn invalid_action(name: Option<&str>) -> HttpApiError {
    let message = name.map_or_else(
        || "The request must contain an action.".to_owned(),
        |name| format!("The action {name} is not valid for this endpoint."),
    );
    HttpApiError::aws_query_error(SQS_INVALID_ACTION_ERROR_TYPE, message, 400)
}

/// A request whose fields passed `QueueRequestValidation`.
#[derive(Debug)]
pub struct ValidatedQueueRequest<T>(T);

impl<T: QueueRequestValidation> ValidatedQueueRequest<T> {
    pub fn new(mut request: T) -> QueueResult<Self> {
        request.validate_request()?;
        Ok(Self(request))
    }
}

impl<T> ValidatedQueueRequest<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> std::ops::Deref for ValidatedQueueRequest<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// The bytes validated at the protocol boundary must not change before send.
pub type ValidatedMessage = ValidatedQueueRequest<crate::QueueMessage>;

impl TryFrom<crate::QueueMessage> for ValidatedMessage {
    type Error = crate::QueueError;

    fn try_from(mut message: crate::QueueMessage) -> QueueResult<Self> {
        message.validate_for_send()?;
        Ok(Self(message))
    }
}

impl ValidatedQueueRequest<SendMessageRequest> {
    pub fn into_message(self, now: storage_types::TimestampMillis) -> ValidatedMessage {
        ValidatedQueueRequest(crate::queue_message_for_send(self.0, now))
    }
}

impl ValidatedQueueRequest<PublishMessageRequest> {
    pub fn into_message(self, now: storage_types::TimestampMillis) -> ValidatedMessage {
        let mut message = crate::queue_message_for_send(self.0.message, now);
        message.message_id = self.0.message_id;
        ValidatedQueueRequest(message)
    }
}

impl crate::SendMessageBatchRequestEntry {
    pub fn into_message(
        mut self,
        position: usize,
        queue_url: &str,
        now: storage_types::TimestampMillis,
    ) -> QueueResult<ValidatedMessage> {
        let message_group_id = self.validate(position)?;
        let request = SendMessageRequest {
            queue_url: queue_url.to_owned(),
            message_body: self.message_body,
            delay_seconds: self.delay_seconds,
            message_attributes: self.message_attributes,
            message_system_attributes: self.message_system_attributes,
            message_deduplication_id: None,
            message_group_id,
        };
        Ok(ValidatedQueueRequest(request).into_message(now))
    }
}

macro_rules! queue_actions {
    (@ignore $response:ty) => { _ };
    (@binding $result:ident, $response:ty) => { $result };
    (@body $result:ident) => { b"{}".to_vec() };
    (@body $result:ident, $response:ty) => { serde_json::to_vec($result).unwrap_or_default() };
    (@query $result:ident) => { None };
    (@query $result:ident, $response:ty) => { Some($result) };
    (@url $request:ident) => { None };
    (@url $request:ident, $($field:ident).+) => { Some(&$request.$($field).+) };
    ($($action:ident($request:ty $(, $($queue_url:ident).+)?) => $method:ident, $checked:ident, $result:ty, [$($response:ty)?], $mode:ident;)+) => {
        #[derive(Clone)]
        #[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
        pub enum QueueResponse {
            $($action $(($response))?,)+
        }

        impl QueueResponse {
            pub(super) fn json_body(&self) -> Vec<u8> {
                match self {
                    $(Self::$action $( (queue_actions!(@binding _result, $response)) )? => queue_actions!(@body _result $(, $response)?),)+
                }
            }

            pub(super) fn query_result(&self) -> Option<&dyn super::query_xml::QueryResult> {
                match self {
                    $(Self::$action $( (queue_actions!(@binding _result, $response)) )? => queue_actions!(@query _result $(, $response)?),)+
                }
            }

            #[must_use]
            pub const fn action(&self) -> QueueAction {
                match self {
                    $(Self::$action $( (queue_actions!(@ignore $response)) )? => QueueAction::$action,)+
                }
            }
        }

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum QueueAction {
            $($action,)+
        }

        impl QueueAction {
            #[must_use]
            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $(stringify!($action) => Some(Self::$action),)+
                    _ => None,
                }
            }

            #[must_use]
            pub const fn name(self) -> &'static str {
                match self {
                    $(Self::$action => stringify!($action),)+
                }
            }
        }

        #[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
        pub enum QueueRequest {
            $($action(ValidatedQueueRequest<$request>),)+
        }

        impl QueueRequest {
            #[must_use]
            pub const fn action(&self) -> QueueAction {
                match self {
                    $(Self::$action(_) => QueueAction::$action,)+
                }
            }

            /// The `QueueUrl` member of a request that names one queue.
            pub fn queue_url(&self) -> Option<&str> {
                match self {
                    $(Self::$action(_request) => queue_actions!(@url _request $(, $($queue_url).+)?),)+
                }
            }

            /// Decode the members of `action` into its typed request and
            /// validate it once.
            pub(crate) fn decode(action: QueueAction, members: impl RequestMembers) -> Result<Self, HttpApiError> {
                match action {
                    $(QueueAction::$action => {
                        let request = members
                            .into_request::<$request>()
                            .map_err(|error| members_error(action, &error))?;
                        Ok(Self::$action(validated(request)?))
                    })+
                }
            }
        }
    };
}

/// SQS operation contract shared by wire decoding and manager dispatch.
#[macro_export]
macro_rules! queue_operations {
    ($consumer:ident) => {
        $consumer! {
            CreateQueue(CreateQueueRequest) => create_queue, create_queue_checked, CreateQueueResponse, [CreateQueueResponse], traced;
            DeleteQueue(DeleteQueueRequest, queue_url) => delete_queue, delete_queue_checked, DeleteQueueResponse, [], direct;
            ListQueues(ListQueuesRequest) => list_queues, list_queues_checked, ListQueuesResponse, [ListQueuesResponse], direct;
            GetQueueUrl(GetQueueUrlRequest) => get_queue_url, get_queue_url_checked, GetQueueUrlResponse, [GetQueueUrlResponse], direct;
            GetQueueAttributes(GetQueueAttributesRequest, queue_url) => get_queue_attributes, get_queue_attributes_checked, GetQueueAttributesResponse, [GetQueueAttributesResponse], direct;
            SetQueueAttributes(SetQueueAttributesRequest, queue_url) => set_queue_attributes, set_queue_attributes_checked, SetQueueAttributesResponse, [], direct;
            PurgeQueue(PurgeQueueRequest, queue_url) => purge_queue, purge_queue_checked, PurgeQueueResponse, [], direct;
            SendMessage(SendMessageRequest, queue_url) => send_message, send_message_checked, SendMessageResponse, [SendMessageResponse], traced;
            PublishMessage(PublishMessageRequest, message.queue_url) => publish_message, publish_message_checked, SendMessageResponse, [SendMessageResponse], traced;
            SendMessageBatch(SendMessageBatchRequest, queue_url) => send_message_batch, send_message_batch_checked, SendMessageBatchResponse, [SendMessageBatchResponse], direct;
            ReceiveMessage(ReceiveMessageRequest, queue_url) => receive_message, receive_message_checked, ReceiveMessageResponse, [ReceiveMessageResponse], wait;
            DeleteMessage(DeleteMessageRequest, queue_url) => delete_message, delete_message_checked, (), [], direct;
            DeleteMessageBatch(DeleteMessageBatchRequest, queue_url) => delete_message_batch, delete_message_batch_checked, DeleteMessageBatchResponse, [DeleteMessageBatchResponse], direct;
            ChangeMessageVisibility(ChangeMessageVisibilityRequest, queue_url) => change_message_visibility, change_message_visibility_checked, (), [], direct;
            ChangeMessageVisibilityBatch(ChangeMessageVisibilityBatchRequest, queue_url) => change_message_visibility_batch, change_message_visibility_batch_checked, ChangeMessageVisibilityBatchResponse, [ChangeMessageVisibilityBatchResponse], direct;
            ListDeadLetterSourceQueues(ListDeadLetterSourceQueuesRequest, queue_url) => list_dead_letter_source_queues, list_dead_letter_source_queues_checked, ListDeadLetterSourceQueuesResponse, [ListDeadLetterSourceQueuesResponse], direct;
            TagQueue(TagQueueRequest, queue_url) => tag_queue, tag_queue_checked, (), [], direct;
            UntagQueue(UntagQueueRequest, queue_url) => untag_queue, untag_queue_checked, (), [], direct;
            UpdateMessageSnapshot(UpdateMessageSnapshotRequest, queue_url) => update_message_snapshot, update_message_snapshot_checked, (), [], direct;
            ListQueueTags(ListQueueTagsRequest, queue_url) => list_queue_tags, list_queue_tags_checked, ListQueueTagsResponse, [ListQueueTagsResponse], direct;
        }
    };
}

queue_operations!(queue_actions);

/// The members of one request in one protocol.
pub(crate) trait RequestMembers {
    fn into_request<T: DeserializeOwned>(self) -> Result<T, MembersError>;
}

/// A typed decode error and the member path where it happened.
pub(crate) type MembersError = serde_path_to_error::Error<serde_json::Error>;

fn validated<T: QueueRequestValidation>(
    request: T,
) -> Result<ValidatedQueueRequest<T>, HttpApiError> {
    ValidatedQueueRequest::new(request).map_err(HttpApiError::from)
}
