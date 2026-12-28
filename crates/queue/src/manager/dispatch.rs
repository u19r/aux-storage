//! One entry for decoded SQS wire requests: each action is one manager call.

use queue_provider::{
    ChangeMessageVisibilityBatchRequest, ChangeMessageVisibilityBatchResponse,
    ChangeMessageVisibilityRequest, CreateQueueRequest, CreateQueueResponse,
    DeleteMessageBatchRequest, DeleteMessageBatchResponse, DeleteMessageRequest,
    DeleteQueueRequest, DeleteQueueResponse, GetQueueAttributesRequest, GetQueueAttributesResponse,
    GetQueueUrlRequest, GetQueueUrlResponse, ListDeadLetterSourceQueuesRequest,
    ListDeadLetterSourceQueuesResponse, ListQueueTagsRequest, ListQueueTagsResponse,
    ListQueuesRequest, ListQueuesResponse, PublishMessageRequest, PurgeQueueRequest,
    PurgeQueueResponse, QueueError, QueueInternalKind, QueueRequest, QueueResponse, QueueResult,
    QueueValidationKind, SendMessageBatchRequest, SendMessageBatchResponse, SendMessageRequest,
    SendMessageResponse, SetQueueAttributesRequest, SetQueueAttributesResponse, TagQueueRequest,
    UntagQueueRequest, UpdateMessageSnapshotRequest, ValidatedQueueRequest,
};

use super::{QueueManager, queue_manager::QueueRequestInput, queue_not_found};

// The catalog owns which method accepts each checked request and whether
// the wire result carries fields. Receive keeps its wait hook explicit.
macro_rules! dispatch_operations {
    (@call $manager:ident, $request:ident, $wait:ident, $checked:ident, direct) => {
        $manager.$checked($request).await?
    };
    (@call $manager:ident, $request:ident, $wait:ident, $checked:ident, traced) => {
        $manager.$checked(QueueRequestInput::Checked($request)).await?
    };
    (@call $manager:ident, $request:ident, $wait:ident, $checked:ident, wait) => {
        $manager.$checked(QueueRequestInput::Checked($request), $wait).await?
    };
    (@response $action:ident, $result:ident) => {{
        let _ = $result;
        QueueResponse::$action
    }};
    (@response $action:ident, $result:ident, $response:ty) => {
        QueueResponse::$action($result)
    };
    (@check $manager:ident, $request:ident) => {};
    (@check $manager:ident, $request:ident, $($queue_url:ident).+) => {
        $manager.check_queue_url(&$request.$($queue_url).+)?;
    };
    (@public $method:ident, $checked:ident, $request:ty, $result:ty, direct $(, $($queue_url:ident).+)?) => {
        pub async fn $method(&self, request: $request) -> QueueResult<$result> {
            dispatch_operations!(@check self, request $(, $($queue_url).+)?);
            self.$checked(ValidatedQueueRequest::new(request)?).await
        }
    };
    (@public $method:ident, $checked:ident, $request:ty, $result:ty, traced $(, $($queue_url:ident).+)?) => {
        pub async fn $method(&self, request: $request) -> QueueResult<$result> {
            dispatch_operations!(@check self, request $(, $($queue_url).+)?);
            self.$checked(QueueRequestInput::Raw(request)).await
        }
    };
    (@public $method:ident, $checked:ident, $request:ty, $result:ty, wait $(, $($queue_url:ident).+)?) => {};
    ($($action:ident($request:ty $(, $($queue_url:ident).+)?) => $method:ident, $checked:ident, $result:ty, [$($response:ty)?], $mode:ident;)+) => {
        impl QueueManager {
            $(dispatch_operations!(@public $method, $checked, $request, $result, $mode $(, $($queue_url).+)?);)+

            /// Run one decoded wire request. `on_wait` runs once when a receive waits.
            pub async fn dispatch(
                &self,
                request: QueueRequest,
                on_wait: impl FnOnce() + Send,
            ) -> QueueResult<QueueResponse> {
                if self.endpoint.is_none() {
                    return Err(QueueError::internal(QueueInternalKind::QueueEndpointNotConfigured));
                }
                if let Some(queue_url) = request.queue_url() {
                    self.check_queue_url(queue_url)?;
                }
                Ok(match request {
                    $(QueueRequest::$action(request) => {
                        let result = dispatch_operations!(@call self, request, on_wait, $checked, $mode);
                        dispatch_operations!(@response $action, result $(, $response)?)
                    },)+
                })
            }
        }
    };
}

queue_provider::queue_operations!(dispatch_operations);

impl QueueManager {
    /// D7 and review finding 2: a queue is found by its name, the last path
    /// segment, so a URL that another node or another base URL produced
    /// names the same queue. A URL whose segment before the name is another
    /// account is a missing queue, answered with no storage read. A bare
    /// name has no account and is this account's queue.
    ///
    /// A manager without an endpoint issues no URLs of its own: it passes on
    /// those of its provider, which can name another account. An empty URL
    /// is left to request validation.
    pub(super) fn check_queue_url(&self, queue_url: &str) -> QueueResult<()> {
        match &self.endpoint {
            Some(endpoint) if !queue_url.is_empty() => {
                self.check_queue_account(queue_url, &endpoint.public_base_url)
            }
            _ => Ok(()),
        }
    }

    fn check_queue_account(&self, queue_url: &str, endpoint: &str) -> QueueResult<()> {
        // A host name has no case, and it can carry a port.
        let host = queue_url
            .split_once("://")
            .and_then(|(_, rest)| rest.split('/').next())
            .and_then(|authority| authority.split(':').next())
            .map(str::to_ascii_lowercase);
        let aws_region = host
            .as_deref()
            .and_then(|host| host.strip_prefix("sqs."))
            .and_then(|host| {
                host.strip_suffix(".amazonaws.com")
                    .or_else(|| host.strip_suffix(".amazonaws.com.cn"))
            });
        if aws_region.is_some_and(|region| region != self.identity.region) {
            return Err(queue_not_found(queue_url));
        }
        let mut segments = queue_url.trim_end_matches('/').rsplit('/');
        let name = segments.next().unwrap_or_default();
        let account = segments.next();
        if account.is_some_and(|account| {
            account != self.identity.account_id
                && (account.len() != 12 || !account.bytes().all(|byte| byte.is_ascii_digit()))
        }) {
            return Err(QueueError::validation_with_detail(
                QueueValidationKind::InvalidAddress,
                format!(
                    "The address {}/ is not valid for this endpoint.",
                    endpoint.trim_end_matches('/')
                ),
            ));
        }
        if name.is_empty() || account.is_some_and(|account| account != self.identity.account_id) {
            return Err(queue_not_found(queue_url));
        }
        Ok(())
    }
}
