use std::{collections::BTreeMap, num::NonZeroU32, sync::Arc, time::Duration};

use queue_provider::{
    BatchResultErrorEntry, ChangeMessageVisibilityBatchRequest,
    ChangeMessageVisibilityBatchResponse, ChangeMessageVisibilityBatchResultEntry,
    ChangeMessageVisibilityRequest, CreateQueueRequest, CreateQueueResponse,
    DeleteMessageBatchRequest, DeleteMessageBatchResponse, DeleteMessageBatchResultEntry,
    DeleteMessageRequest, DeleteQueueRequest, DeleteQueueResponse, GetQueueAttributesRequest,
    GetQueueAttributesResponse, GetQueueUrlRequest, GetQueueUrlResponse,
    ListDeadLetterSourceQueuesRequest, ListDeadLetterSourceQueuesResponse, ListQueueTagsRequest,
    ListQueueTagsResponse, ListQueuesRequest, ListQueuesResponse, MessageResponse,
    PublishMessageRequest, PurgeQueueRequest, PurgeQueueResponse, Queue, QueueArn, QueueError,
    QueueMessage, QueueMessageCounts, QueueOperations, QueueResult, ReceiptHandle,
    ReceiveMessageRequest, ReceiveMessageResponse, ReceivedMessages, SendMessageBatchRequest,
    SendMessageBatchResponse, SendMessageBatchResultEntry, SendMessageRequest, SendMessageResponse,
    SetQueueAttributesRequest, SetQueueAttributesResponse, TagQueueRequest, UntagQueueRequest,
    UpdateMessageSnapshotRequest, ValidatedQueueRequest, ValidatedReceive, validated_u32,
};
use tokio::time::Instant;
use tracing::instrument;

use super::{
    receive_wait::{Observed, QueueWaitState, ReceiveWaiters, instant_now},
    wake_handle::ReceiveWakeHandle,
};
use crate::{
    constants::{DEFAULT_MAX_WAITING_RECEIVES, EMPTY_CLAIM_BACKOFF, RECEIVE_PROBE_INTERVAL},
    operation_metrics::record_queue_operation,
};

/// Carry checked wire requests and validate direct calls within their spans.
pub(super) enum QueueRequestInput<T> {
    Raw(T),
    Checked(ValidatedQueueRequest<T>),
}

impl<T> QueueRequestInput<T> {
    fn validate(
        self,
        validate: impl FnOnce(T) -> QueueResult<ValidatedQueueRequest<T>>,
    ) -> QueueResult<ValidatedQueueRequest<T>> {
        match self {
            Self::Raw(request) => validate(request),
            Self::Checked(request) => Ok(request),
        }
    }
}

pub struct QueueManager {
    storage: Arc<dyn QueueOperations>,
    local_work: Option<tokio::sync::Semaphore>,
    /// Partition, region and account of queue ARNs (review C2).
    pub(crate) identity: storage_types::MessagingIdentity,
    /// Shared by managers of one process so that a commit through any of
    /// them wakes the waiting receives of the others.
    waiters: Arc<ReceiveWaiters>,
    /// The public base of queue URLs; `dispatch` requires it.
    pub(crate) endpoint: Option<QueueEndpoint>,
}

/// The public base URL of the SQS route, such as `https://aux.example/queue`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEndpoint {
    pub public_base_url: String,
}

impl std::fmt::Debug for QueueManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueueManager")
            .field("queue", &"Arc<dyn QueueOperations>")
            .finish()
    }
}

impl QueueManager {
    pub fn new(storage: Arc<dyn QueueOperations>) -> Self {
        let wake = storage.queue_wake_board();
        Self {
            local_work: storage
                .waits_with_local_probe()
                .then(|| tokio::sync::Semaphore::new(crate::constants::MESSAGE_SLOTS)),
            storage,
            identity: storage_types::MessagingIdentity::default(),
            waiters: Arc::new(ReceiveWaiters::new(
                DEFAULT_MAX_WAITING_RECEIVES,
                RECEIVE_PROBE_INTERVAL,
                wake,
            )),
            endpoint: None,
        }
    }

    /// Keep a burst of clients outside the shared storage attempt queue.
    /// Sleeping long polls and remote calls do not occupy local slots.
    async fn admit_messages(
        &self,
        messages: usize,
    ) -> QueueResult<Option<tokio::sync::SemaphorePermit<'_>>> {
        let Some(capacity) = &self.local_work else {
            return Ok(None);
        };
        let started = Instant::now();
        let slots = crate::constants::message_slots(messages);
        let permit = capacity
            .acquire_many(slots as u32)
            .await
            .map_err(|_| storage_types::StorageError::internal("queue message capacity closed"))?;
        metrics_facade::histogram!(
            metrics_facade::HistogramMetric::StorageProviderStageLatencyMsMetric,
            "operation" => "queue",
            "stage" => "message_wait",
        )
        .record(started.elapsed().as_secs_f64() * 1_000.0);
        Ok(Some(permit))
    }

    /// Queue URLs become `{public_base_url}/{account}/{name}`.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: QueueEndpoint) -> Self {
        self.endpoint = Some(endpoint);
        self
    }

    /// The URL of `queue_name` under the configured endpoint and account.
    #[must_use]
    pub fn queue_url(&self, queue_name: &str) -> Option<String> {
        self.endpoint.as_ref().map(|endpoint| {
            format!(
                "{}/{}/{queue_name}",
                endpoint.public_base_url.trim_end_matches('/'),
                self.identity.account_id
            )
        })
    }

    /// The URL that a response gives for a queue that storage reported as
    /// `stored` (a URL or a name): built from this node's endpoint and the
    /// name when one is configured, else `stored` as it is (a remote
    /// provider's URL or a bare name).
    fn public_queue_url(&self, stored: String) -> String {
        self.queue_url(queue_provider::queue_name_of(&stored))
            .unwrap_or(stored)
    }

    /// The partition, region and account of the `QueueArn` attribute and of
    /// the dead-letter targets that `RedrivePolicy` accepts.
    #[must_use]
    pub fn with_messaging_identity(mut self, identity: storage_types::MessagingIdentity) -> Self {
        self.identity = identity;
        self
    }

    /// The waiting receives of this manager, for another domain that commits
    /// messages into its queues on the same store (an SNS delivery). Take it
    /// after `with_max_waiting_receives` and `with_receive_probe_interval`:
    /// those replace the waiter set.
    #[must_use]
    pub fn wake_handle(&self) -> ReceiveWakeHandle {
        ReceiveWakeHandle::new(Arc::clone(&self.waiters))
    }

    /// Bound the receives that wait at the same time. A receive over the bound
    /// returns its empty result at once, which a long poll may do.
    #[must_use]
    pub fn with_max_waiting_receives(mut self, max_waiting: usize) -> Self {
        self.waiters = Arc::new(ReceiveWaiters::new(
            max_waiting,
            self.waiters.probe_interval(),
            self.waiters.wake_board(),
        ));
        self
    }

    /// Change how long one probe observation of a queue stays fresh. It
    /// bounds the delay for messages that another process commits.
    #[must_use]
    pub fn with_receive_probe_interval(mut self, interval: Duration) -> Self {
        self.waiters = Arc::new(ReceiveWaiters::new(
            self.waiters.max_waiting(),
            interval,
            self.waiters.wake_board(),
        ));
        self
    }

    /// Receives of this process that are waiting now.
    #[must_use]
    pub fn waiting_receives(&self) -> usize {
        self.waiters.waiting()
    }

    /// Create a queue. With a `QueueEndpoint` its URL is
    /// `{base}/{account}/{name}`; without one the URL is the name.
    #[instrument(name = "create_queue", skip_all, fields(feature = "queue"))]
    pub(super) async fn create_queue_checked(
        &self,
        request: QueueRequestInput<CreateQueueRequest>,
    ) -> QueueResult<CreateQueueResponse> {
        let request = request.validate(ValidatedQueueRequest::new)?.into_inner();
        let queue_url = self
            .queue_url(&request.queue_name)
            .unwrap_or_else(|| request.queue_name.clone());
        Queue::validate_url(&queue_url)?;
        let attributes = request.attributes.unwrap_or_default();
        queue_provider::check_redrive_identity(&attributes, &self.identity)?;
        let now = self.storage.current_time();
        let queue = Queue {
            queue_name: request.queue_name,
            queue_url,
            attributes,
            created_at: now,
            updated_at: now,
            tags: request.tags.unwrap_or_default(),
        };

        let queue = self.storage.create_queue(queue).await.inspect_err(|_| {
            tracing::error!("queue.create.failed");
        })?;

        Ok(CreateQueueResponse {
            queue_url: self.public_queue_url(queue.queue_url),
        })
    }

    pub(super) async fn delete_queue_checked(
        &self,
        request: ValidatedQueueRequest<DeleteQueueRequest>,
    ) -> QueueResult<DeleteQueueResponse> {
        let request = request.into_inner();
        self.storage.delete_queue(&request.queue_url).await?;
        self.waiters.forget(&request.queue_url);
        Ok(DeleteQueueResponse::default())
    }

    /// One page of queue URLs in name order. `NextToken` is returned only
    /// when `MaxResults` was given and more queues remain (AWS documentation).
    pub(super) async fn list_queues_checked(
        &self,
        request: ValidatedQueueRequest<ListQueuesRequest>,
    ) -> QueueResult<ListQueuesResponse> {
        let request = request.into_inner();
        let prefix = request.queue_name_prefix.as_deref();
        let after = page_token_name(request.next_token.as_deref(), prefix)?;
        let limit = request
            .max_results
            .and_then(|max| NonZeroU32::new(validated_u32(max)))
            .unwrap_or(queue_provider::MAX_LIST_QUEUES_RESULTS);
        let (queues, last) = self
            .storage
            .list_queue_page(prefix, after.as_deref(), limit)
            .await?;
        Ok(ListQueuesResponse {
            queue_urls: queues
                .into_iter()
                .map(|queue| self.public_queue_url(queue.queue_url))
                .collect(),
            next_token: last
                .filter(|_| request.max_results.is_some())
                .map(|name| queue_provider::encode_page_token(&name)),
        })
    }

    /// `TagQueue`: add or replace tags under the shared tag rule.
    pub(super) async fn tag_queue_checked(
        &self,
        request: ValidatedQueueRequest<TagQueueRequest>,
    ) -> QueueResult<()> {
        let request = request.into_inner();
        self.storage
            .change_queue_tags(&request.queue_url, request.tags, Vec::new())
            .await
    }

    /// `UntagQueue`: an unknown key is not an error.
    pub(super) async fn untag_queue_checked(
        &self,
        request: ValidatedQueueRequest<UntagQueueRequest>,
    ) -> QueueResult<()> {
        let request = request.into_inner();
        self.storage
            .change_queue_tags(&request.queue_url, BTreeMap::new(), request.tag_keys)
            .await
    }

    /// `ListQueueTags`: one catalog read.
    pub(super) async fn list_queue_tags_checked(
        &self,
        request: ValidatedQueueRequest<ListQueueTagsRequest>,
    ) -> QueueResult<ListQueueTagsResponse> {
        let request = request.into_inner();
        let tags = self
            .storage
            .list_queue_tags(&request.queue_url)
            .await?
            .ok_or_else(|| queue_not_found(&request.queue_url))?;
        Ok(ListQueueTagsResponse { tags })
    }

    pub(super) async fn get_queue_url_checked(
        &self,
        request: ValidatedQueueRequest<GetQueueUrlRequest>,
    ) -> QueueResult<GetQueueUrlResponse> {
        let request = request.into_inner();
        // Not probed: another owner account names no queue of this deployment.
        if request
            .queue_owner_aws_account_id
            .as_ref()
            .is_some_and(|account| *account != self.identity.account_id)
        {
            return Err(queue_not_found(&request.queue_name));
        }
        let queue_url = self
            .storage
            .get_queue_url_by_name(&request.queue_name)
            .await?;
        let queue_url = queue_url.ok_or_else(|| queue_provider::QueueError::ResourceNotFound {
            resource_type: "queue",
            resource_id: request.queue_name.clone(),
        })?;
        Ok(GetQueueUrlResponse {
            queue_url: self.public_queue_url(queue_url),
        })
    }

    pub(super) async fn get_queue_attributes_checked(
        &self,
        request: ValidatedQueueRequest<GetQueueAttributesRequest>,
    ) -> QueueResult<GetQueueAttributesResponse> {
        let request = request.into_inner();
        let names = request.attribute_names.as_deref().unwrap_or_default();
        // Probe 7: no names select no attributes, after one catalog read
        // that proves the queue exists; only count names add the count scan.
        let should_count = names.iter().any(|name| {
            matches!(
                name.as_str(),
                "All"
                    | "ApproximateNumberOfMessages"
                    | "ApproximateNumberOfMessagesNotVisible"
                    | "ApproximateNumberOfMessagesDelayed"
            )
        });
        let queue = if should_count {
            self.storage
                .get_queue_with_message_counts(&request.queue_url)
                .await?
        } else {
            self.storage
                .get_queue(&request.queue_url)
                .await?
                .map(|queue| (queue, QueueMessageCounts::default()))
        };
        let (queue, counts) = queue.ok_or_else(|| queue_not_found(&request.queue_url))?;
        let arn = QueueArn::of(&self.identity, &queue.queue_name).to_string();
        let computed = [
            ("QueueArn", arn),
            ("CreatedTimestamp", epoch_seconds(queue.created_at)),
            ("LastModifiedTimestamp", epoch_seconds(queue.updated_at)),
        ];
        let mut attributes = selected_queue_attributes(queue.attributes, counts, names);
        // A remote provider reports its own `QueueArn`; it is kept.
        for (name, value) in computed {
            if is_requested_attribute(names, name) {
                attributes.entry(name.to_owned()).or_insert(value);
            }
        }
        Ok(GetQueueAttributesResponse { attributes })
    }

    pub(super) async fn set_queue_attributes_checked(
        &self,
        request: ValidatedQueueRequest<SetQueueAttributesRequest>,
    ) -> QueueResult<SetQueueAttributesResponse> {
        let request = request.into_inner();
        queue_provider::check_redrive_identity(&request.attributes, &self.identity)?;
        self.storage
            .set_queue_attributes(&request.queue_url, request.attributes)
            .await?;
        self.waiters.forget(&request.queue_url);
        Ok(SetQueueAttributesResponse::default())
    }

    /// The queues whose redrive policy names this queue (SQS
    /// `ListDeadLetterSourceQueues`). Each call reads a bounded part of the
    /// catalog; `NextToken` continues after the last row that it read.
    pub(super) async fn list_dead_letter_source_queues_checked(
        &self,
        request: ValidatedQueueRequest<ListDeadLetterSourceQueuesRequest>,
    ) -> QueueResult<ListDeadLetterSourceQueuesResponse> {
        let request = request.into_inner();
        let max_results = request
            .max_results
            .and_then(|max| NonZeroU32::new(validated_u32(max)))
            .unwrap_or(queue_provider::MAX_DEAD_LETTER_SOURCE_RESULTS);
        let after = page_token_name(request.next_token.as_deref(), None)?;
        let mut response = self
            .storage
            .list_dead_letter_source_queues(&request.queue_url, after.as_deref(), max_results)
            .await?
            .ok_or_else(|| queue_not_found(&request.queue_url))?;
        response.next_token = response
            .next_token
            .map(|name| queue_provider::encode_page_token(&name));
        response.queue_urls = std::mem::take(&mut response.queue_urls)
            .into_iter()
            .map(|stored| self.public_queue_url(stored))
            .collect();
        Ok(response)
    }

    pub(super) async fn purge_queue_checked(
        &self,
        request: ValidatedQueueRequest<PurgeQueueRequest>,
    ) -> QueueResult<PurgeQueueResponse> {
        let request = request.into_inner();
        self.storage.purge_queue(&request.queue_url).await?;
        self.waiters.forget(&request.queue_url);
        Ok(PurgeQueueResponse::default())
    }

    /// Publish one stable identity without disturbing an existing pending
    /// delivery.
    #[instrument(name = "publish_message", skip_all, fields(feature = "queue"))]
    pub(super) async fn publish_message_checked(
        &self,
        request: QueueRequestInput<PublishMessageRequest>,
    ) -> QueueResult<SendMessageResponse> {
        let request = request.validate(ValidatedQueueRequest::new)?;
        let _work = self.admit_messages(1).await?;
        let queue_url = request.message.queue_url.clone();
        let delay = message_delay(request.message.delay_seconds);
        let message = request.into_message(self.storage.current_time());
        let mut response = Self::prepare_message_integrity(&message);
        let published =
            record_queue_operation("publish_message", self.storage.publish_validated(message))
                .await?;
        response.message_id = published.message_id;
        // A pending message keeps its own due time, which the next probe
        // observes: this request's delay says nothing about it.
        if published.is_written {
            self.waiters.signal(&queue_url, delay);
        }
        Ok(response)
    }

    fn prepare_message_integrity(message: &QueueMessage) -> SendMessageResponse {
        SendMessageResponse {
            message_id: message.message_id,
            md5_of_body: format!("{:x}", md5::compute(message.body.as_bytes())),
            md5_of_message_attributes: message
                .message_attributes
                .as_ref()
                .and_then(queue_provider::md5_of_message_attributes),
            md5_of_message_system_attributes: message
                .trace_header
                .as_deref()
                .map(queue_provider::md5_of_trace_header),
        }
    }

    #[instrument(name = "send_message", skip_all, fields(feature = "queue", delay_seconds = tracing::field::Empty, message_body_size = tracing::field::Empty))]
    pub(super) async fn send_message_checked(
        &self,
        request: QueueRequestInput<SendMessageRequest>,
    ) -> QueueResult<SendMessageResponse> {
        let request = request.validate(ValidatedQueueRequest::new)?;
        let _work = self.admit_messages(1).await?;
        let now = self.storage.current_time();

        tracing::Span::current().record("delay_seconds", request.delay_seconds.unwrap_or(0));
        tracing::Span::current().record("message_body_size", request.message_body.len());

        let queue_url = request.queue_url.clone();
        let delay = message_delay(request.delay_seconds);
        let message = request.into_message(now);
        let mut response = Self::prepare_message_integrity(&message);
        let assigned_id =
            record_queue_operation("send_message", self.storage.send_validated(message))
                .await
                .inspect_err(|_| {
                    tracing::error!("queue.message.send.failed");
                })?;

        self.waiters.signal(&queue_url, delay);
        response.message_id = assigned_id;
        Ok(response)
    }

    pub(super) async fn send_message_batch_checked(
        &self,
        request: ValidatedQueueRequest<SendMessageBatchRequest>,
    ) -> QueueResult<SendMessageBatchResponse> {
        let request = request.into_inner();
        let _work = self.admit_messages(request.entries.len()).await?;
        let now = self.storage.current_time();
        let mut metadata = Vec::with_capacity(request.entries.len());
        let mut messages = Vec::with_capacity(request.entries.len());
        let mut failed = Vec::new();
        for (index, mut entry) in request.entries.into_iter().enumerate() {
            let id = std::mem::take(&mut entry.id);
            let delay = message_delay(entry.delay_seconds);
            match entry.into_message(index + 1, &request.queue_url, now) {
                Ok(message) => {
                    metadata.push((id, Self::prepare_message_integrity(&message), delay));
                    messages.push(message);
                }
                Err(error) => failed.push(batch_error_entry(id, &error)),
            }
        }

        let send_results = if messages.is_empty() {
            self.storage
                .get_queue(&request.queue_url)
                .await?
                .ok_or_else(|| queue_not_found(&request.queue_url))?;
            Vec::new()
        } else {
            record_queue_operation(
                "send_message_batch",
                self.storage.send_batch_validated(messages),
            )
            .await?
        };

        let mut successful = Vec::with_capacity(send_results.len());
        let mut earliest_delay = None::<Duration>;
        for ((id, integrity, delay), result) in metadata.into_iter().zip(send_results) {
            match result {
                Ok(message_id) => {
                    earliest_delay = Some(earliest_delay.map_or(delay, |other| other.min(delay)));
                    successful.push(SendMessageBatchResultEntry {
                        id,
                        message_id,
                        md5_of_message_body: integrity.md5_of_body,
                        md5_of_message_attributes: integrity.md5_of_message_attributes,
                        md5_of_message_system_attributes: integrity
                            .md5_of_message_system_attributes,
                    });
                }
                Err(error) => failed.push(batch_error_entry(id, &error)),
            }
        }
        if let Some(delay) = earliest_delay {
            self.waiters.signal(&request.queue_url, delay);
        }

        Ok(SendMessageBatchResponse { successful, failed })
    }

    pub async fn receive_message(
        &self,
        request: ReceiveMessageRequest,
    ) -> QueueResult<ReceiveMessageResponse> {
        self.receive_message_with_wait_hook(request, || {}).await
    }

    /// Receive and call `on_wait` once when the receive starts to wait, so
    /// that a host can release capacity that it holds only for active work.
    pub async fn receive_message_with_wait_hook(
        &self,
        request: ReceiveMessageRequest,
        on_wait: impl FnOnce(),
    ) -> QueueResult<ReceiveMessageResponse> {
        self.check_queue_url(&request.queue_url)?;
        self.receive_message_checked(QueueRequestInput::Raw(request), on_wait)
            .await
    }

    #[instrument(name = "receive_message_with_wait_hook", skip_all, fields(feature = "queue", max_messages = tracing::field::Empty, visibility_timeout = tracing::field::Empty, messages_received = tracing::field::Empty))]
    pub(super) async fn receive_message_checked(
        &self,
        request: QueueRequestInput<ReceiveMessageRequest>,
        on_wait: impl FnOnce(),
    ) -> QueueResult<ReceiveMessageResponse> {
        let request = Arc::new(request.validate(ValidatedQueueRequest::new)?);
        tracing::Span::current().record("max_messages", i64::from(request.max_messages()));
        if let Some(seconds) = request.visibility_timeout {
            tracing::Span::current().record("visibility_timeout", seconds);
        }
        let messages = if self.local_work.is_some() {
            self.receive_with_local_wait(&request, on_wait).await?
        } else {
            // The remote server waits inside this call, also by its queue's
            // default when the request gives no wait time.
            if request.wait_time_seconds != Some(0) {
                on_wait();
            }
            self.claim_messages(&request, false).await?.messages
        };
        tracing::Span::current().record("messages_received", messages.len());
        Ok(ReceiveMessageResponse { messages })
    }

    pub(super) async fn delete_message_checked(
        &self,
        request: ValidatedQueueRequest<DeleteMessageRequest>,
    ) -> QueueResult<()> {
        let request = request.into_inner();
        let _work = self.admit_messages(1).await?;
        let receipt_handle = request.receipt_handle;
        record_queue_operation(
            "delete_message",
            self.storage
                .delete_message(&request.queue_url, receipt_handle.as_str().into()),
        )
        .await
        .map_err(|error| receipt_handle_error_with_value(error, &receipt_handle))
    }

    pub(super) async fn delete_message_batch_checked(
        &self,
        request: ValidatedQueueRequest<DeleteMessageBatchRequest>,
    ) -> QueueResult<DeleteMessageBatchResponse> {
        let request = request.into_inner();
        let _work = self.admit_messages(request.entries.len()).await?;
        let mut successful = Vec::with_capacity(request.entries.len());
        let mut failed = Vec::new();

        let entries = request.entries;
        let receipt_handles = entries
            .iter()
            .map(|entry| entry.receipt_handle.as_str().into())
            .collect();
        let results = record_queue_operation(
            "delete_message_batch",
            self.storage
                .delete_messages(&request.queue_url, receipt_handles),
        )
        .await?;

        for (entry, result) in entries.into_iter().zip(results) {
            match result
                .map_err(|error| receipt_handle_error_with_value(error, &entry.receipt_handle))
            {
                Ok(()) => successful.push(DeleteMessageBatchResultEntry { id: entry.id }),
                Err(error) => failed.push(batch_error_entry(entry.id, &error)),
            }
        }

        Ok(DeleteMessageBatchResponse { successful, failed })
    }

    pub(super) async fn change_message_visibility_checked(
        &self,
        request: ValidatedQueueRequest<ChangeMessageVisibilityRequest>,
    ) -> QueueResult<()> {
        let request = request.into_inner();
        let _work = self.admit_messages(1).await?;
        record_queue_operation(
            "change_message_visibility",
            self.storage.change_message_visibility(
                &request.queue_url,
                request.receipt_handle.as_str().into(),
                validated_u32(request.visibility_timeout).into(),
            ),
        )
        .await
        .map_err(|error| receipt_handle_error_with_value(error, &request.receipt_handle))?;
        self.waiters.signal(
            &request.queue_url,
            message_delay(Some(request.visibility_timeout)),
        );
        Ok(())
    }

    pub(super) async fn change_message_visibility_batch_checked(
        &self,
        request: ValidatedQueueRequest<ChangeMessageVisibilityBatchRequest>,
    ) -> QueueResult<ChangeMessageVisibilityBatchResponse> {
        let request = request.into_inner();
        let _work = self.admit_messages(request.entries.len()).await?;
        let mut successful = Vec::with_capacity(request.entries.len());
        let mut failed = Vec::new();

        let mut entries = Vec::with_capacity(request.entries.len());
        for entry in request.entries {
            match entry.validate() {
                Ok(()) => entries.push(entry),
                Err(error) => failed.push(batch_error_entry(entry.id, &error)),
            }
        }
        let visibility_entries = entries
            .iter()
            .map(|entry| {
                (
                    entry.receipt_handle.as_str().into(),
                    validated_u32(entry.visibility_timeout).into(),
                )
            })
            .collect();
        let results = if entries.is_empty() {
            // A missing queue remains a whole-request failure even when every
            // entry fails its own value checks. Valid batches use one attempt.
            self.storage
                .get_queue(&request.queue_url)
                .await?
                .ok_or_else(|| queue_not_found(&request.queue_url))?;
            Vec::new()
        } else {
            record_queue_operation(
                "change_message_visibility_batch",
                self.storage
                    .change_message_visibilities(&request.queue_url, visibility_entries),
            )
            .await?
        };

        let mut earliest_delay = None::<Duration>;
        for (entry, result) in entries.into_iter().zip(results) {
            match result
                .map_err(|error| receipt_handle_error_with_value(error, &entry.receipt_handle))
            {
                Ok(()) => {
                    let delay = message_delay(Some(entry.visibility_timeout));
                    earliest_delay = Some(earliest_delay.map_or(delay, |other| other.min(delay)));
                    successful.push(ChangeMessageVisibilityBatchResultEntry { id: entry.id });
                }
                Err(error) => failed.push(batch_error_entry(entry.id, &error)),
            }
        }
        if let Some(delay) = earliest_delay {
            self.waiters.signal(&request.queue_url, delay);
        }

        Ok(ChangeMessageVisibilityBatchResponse { successful, failed })
    }

    pub(super) async fn update_message_snapshot_checked(
        &self,
        request: ValidatedQueueRequest<UpdateMessageSnapshotRequest>,
    ) -> QueueResult<()> {
        let request = request.into_inner();
        let _work = self.admit_messages(1).await?;
        let UpdateMessageSnapshotRequest {
            queue_url,
            receipt_handle,
            checkpoint_data,
        } = request;
        self.storage
            .update_message_snapshot_checkpoint(
                &queue_url,
                ReceiptHandle(receipt_handle),
                checkpoint_data,
            )
            .await
    }

    /// Short polls claim directly so another node's changes are visible.
    /// Waiting receives share probes and claim gates while idle.
    async fn receive_with_local_wait(
        &self,
        request: &ValidatedReceive,
        on_wait: impl FnOnce(),
    ) -> QueueResult<Vec<MessageResponse>> {
        let started = instant_now();
        let interval = self.waiters.probe_interval();
        let queue_url = request.queue_url.as_str();
        let requested_wait = request.wait_time_seconds.map(validated_u32);
        let queue = self.waiters.queue(queue_url);
        // Subscribe before the first read so that no later commit is missed.
        let mut observed = queue.subscribe();
        let mut wake = queue.subscribe_wake();
        let mut own;
        let wait_time = if requested_wait.is_none_or(|seconds| seconds == 0) {
            let (claimed, received) = self.claim_observed(&queue, request).await?;
            own = Some(claimed);
            if !received.messages.is_empty() {
                return Ok(received.messages);
            }
            requested_wait.unwrap_or(received.wait_time_seconds)
        } else {
            own = self
                .probe_observed(&queue, queue_url, started, None)
                .await?;
            let observation = queue.current();
            if observation.is_gone(instant_now(), interval, queue.wake_mark()) {
                return Err(queue_not_found(queue_url));
            }
            if let Some((claimed, received)) = self.claim_gated(&queue, request, own).await? {
                own = Some(claimed);
                if !received.messages.is_empty() {
                    return Ok(received.messages);
                }
            }
            requested_wait.unwrap_or_default()
        };
        if wait_time == 0 {
            return Ok(Vec::new());
        }
        let deadline = started + Duration::from_secs(u64::from(wait_time));
        // Over the bound the receive has already probed and claimed once.
        let Some(_waiting) = self.waiters.begin_waiting() else {
            return Ok(Vec::new());
        };
        let _interest = queue.register_wake();
        on_wait();
        loop {
            let observation = *observed.borrow_and_update();
            let mark = wake.as_mut().map(|receiver| *receiver.borrow_and_update());
            let now = instant_now();
            if observation.is_gone(now, interval, mark) {
                return Err(queue_not_found(queue_url));
            }
            if observation.is_due(now, interval, own) {
                // A claim that is empty but not drained records a short
                // jittered backoff as its next due time, so the loop does not
                // spin.
                if let Some((claimed, received)) = self.claim_gated(&queue, request, own).await? {
                    own = Some(claimed);
                    if !received.messages.is_empty() {
                        return Ok(received.messages);
                    }
                }
                if instant_now() >= deadline {
                    return Ok(Vec::new());
                }
                continue;
            }
            if now >= deadline {
                // A lost notification must not hide a send until after a
                // short wait. Share one last observation across waiters.
                if !observation.confirm_at_deadline(deadline, mark) {
                    return Ok(Vec::new());
                }
                own = self
                    .probe_observed(&queue, queue_url, started, Some(deadline))
                    .await?
                    .or(own);
                continue;
            }
            if observation.needs_probe(now, interval, mark) {
                own = self
                    .probe_observed(&queue, queue_url, started, None)
                    .await?
                    .or(own);
                continue;
            }
            tokio::select! {
                () = tokio::time::sleep_until(observation.wake_at(deadline, interval, mark)) => {}
                () = wake_changed(&mut wake) => {}
                changed = observed.changed() => {
                    changed.map_err(|_| {
                        QueueError::from(storage_types::StorageError::internal(
                            "queue wait state closed",
                        ))
                    })?;
                }
            }
        }
    }

    /// Claim when the queue is still due. Outside a deep queue one claim runs
    /// at a time and the others reuse its observation; a deep queue lets
    /// claims run in parallel. `own` is the start of the caller's latest
    /// probe or claim. `None` means the queue was no longer due; otherwise
    /// the claim's start and result.
    async fn claim_gated(
        &self,
        queue: &QueueWaitState,
        request: &ValidatedReceive,
        own: Option<Instant>,
    ) -> QueueResult<Option<(Instant, ReceivedMessages)>> {
        let interval = self.waiters.probe_interval();
        let gate = queue.claim_lock().lock().await;
        let observation = queue.current();
        let now = instant_now();
        if !observation.is_due(now, interval, own) {
            return Ok(None);
        }
        if observation.is_deep(now, interval, own) {
            drop(gate);
        }
        self.claim_observed(queue, request).await.map(Some)
    }

    /// Claim and record what the claim observed (decisions D15 and D16): a
    /// claim that took messages and left more due marks the queue deep; an
    /// empty claim that left due messages is due again after a backoff; a
    /// drained claim keeps the next due time that it reports. Returns the
    /// claim's start with its result.
    async fn claim_observed(
        &self,
        queue: &QueueWaitState,
        request: &ValidatedReceive,
    ) -> QueueResult<(Instant, ReceivedMessages)> {
        let _work = self.admit_messages(request.max_messages() as usize).await?;
        let start = queue.start();
        let started = QueueWaitState::started_at(start);
        let backlogged = queue
            .current()
            .is_deep(started, self.waiters.probe_interval(), None);
        let received = self.claim_messages(request, backlogged).await;
        match &received {
            Ok(received) => queue.record(
                start,
                Observed::Claim {
                    took: !received.messages.is_empty(),
                    drained: received.drained,
                    next_due: received.next_due_in.map(|due_in| started + due_in),
                    backoff: empty_claim_backoff(started),
                },
            ),
            Err(QueueError::ResourceNotFound {
                resource_type: "queue",
                ..
            }) => queue.record(start, Observed::Gone),
            Err(_) => {}
        }
        received.map(|received| (started, received))
    }

    /// Share a probe among waiting requests. Another node can create the
    /// queue immediately after a miss, so an earlier miss cannot reject a
    /// new request.
    async fn probe_observed(
        &self,
        queue: &QueueWaitState,
        queue_url: &str,
        request_started: Instant,
        deadline: Option<Instant>,
    ) -> QueueResult<Option<Instant>> {
        let interval = self.waiters.probe_interval();
        let _probe = queue.probe_lock().lock().await;
        let observed = queue.current();
        let mark = queue.wake_mark();
        if !observed.absent_before(request_started)
            && !deadline.is_some_and(|at| observed.confirm_at_deadline(at, mark))
            && !observed.needs_probe(instant_now(), interval, mark)
        {
            return Ok(None);
        }
        let _work = self.admit_messages(1).await?;
        let start = queue.start();
        let started = QueueWaitState::started_at(start);
        let probe = record_queue_operation("probe_receive", self.storage.probe_receive(queue_url))
            .await
            .inspect_err(|_| {
                tracing::error!("queue.messages.probe.failed");
            })?;
        queue.record(
            start,
            match probe {
                Some(probe) => Observed::Probe {
                    next_due: probe.next_due_in.map(|due_in| started + due_in),
                },
                None => Observed::Gone,
            },
        );
        Ok(Some(started))
    }

    /// One claim. The provider owns conflict retries; a claim that loses
    /// them returns an empty, undrained receive.
    async fn claim_messages(
        &self,
        request: &ValidatedReceive,
        backlogged: bool,
    ) -> QueueResult<ReceivedMessages> {
        let received = record_queue_operation(
            "receive_message",
            self.storage
                .receive_validated(Arc::clone(request), backlogged),
        )
        .await
        .inspect_err(|_| {
            tracing::error!("queue.messages.receive.failed");
        })?;
        // A dead-letter move is a send to the target queue (design D10).
        if let Some(target) = received.moved_to.as_deref() {
            self.waiters.signal(target, Duration::ZERO);
        }
        Ok(received)
    }
}

/// A short jittered pause after an empty claim that left due messages; the
/// claim's own duration supplies the jitter so that concurrent waiters do not
/// retry together.
fn empty_claim_backoff(started: Instant) -> Duration {
    let base = EMPTY_CLAIM_BACKOFF.as_micros() as u64;
    let jitter = u64::from(started.elapsed().subsec_nanos());
    Duration::from_micros(base + jitter % base.max(1))
}

/// The queue name in a listing `NextToken` (probe 7): it decodes and starts
/// with the listing prefix, else 400 "Invalid or expired next token.".
fn page_token_name(token: Option<&str>, prefix: Option<&str>) -> QueueResult<Option<String>> {
    let Some(token) = token else {
        return Ok(None);
    };
    queue_provider::decode_page_token(token)
        .filter(|name| prefix.is_none_or(|prefix| name.starts_with(prefix)))
        .map(Some)
        .ok_or_else(|| {
            QueueError::validation_with_detail(
                queue_provider::QueueValidationKind::InvalidParameterValue,
                queue_provider::INVALID_NEXT_TOKEN_MESSAGE,
            )
        })
}

pub(crate) fn queue_not_found(queue_url: &str) -> QueueError {
    QueueError::ResourceNotFound {
        resource_type: "queue",
        resource_id: queue_url.to_owned(),
    }
}

/// Delay from a commit until its message can be due.
fn message_delay(seconds: Option<i64>) -> Duration {
    Duration::from_secs(u64::from(seconds.map(validated_u32).unwrap_or_default()))
}

pub(crate) fn batch_error_entry(id: String, error: &QueueError) -> BatchResultErrorEntry {
    BatchResultErrorEntry {
        id,
        sender_fault: error.is_sender_fault(),
        code: error.aws_query_error_type().to_string(),
        message: error.aws_query_message(),
    }
}

fn receipt_handle_error_with_value(
    error: QueueError,
    receipt_handle: &ReceiptHandle,
) -> QueueError {
    match error {
        QueueError::Validation {
            kind:
                queue_provider::QueueValidationKind::MessageNotFound
                | queue_provider::QueueValidationKind::MessageNotFoundOrAlreadyProcessed,
            detail: None,
        } => QueueError::validation_with_detail(
            queue_provider::QueueValidationKind::MessageNotFoundOrAlreadyProcessed,
            queue_provider::receipt_handle_invalid_message(receipt_handle),
        ),
        other => other,
    }
}

/// SQS timestamps are whole seconds since the epoch.
fn epoch_seconds(timestamp: storage_types::TimestampMillis) -> String {
    (timestamp.timestamp_millis() / 1_000).to_string()
}

fn is_requested_attribute(requested: &[String], name: &str) -> bool {
    requested
        .iter()
        .any(|value| value == "All" || value == name)
}

pub(crate) fn selected_queue_attributes(
    mut stored: std::collections::HashMap<String, String>,
    counts: QueueMessageCounts,
    requested: &[String],
) -> std::collections::HashMap<String, String> {
    let is_requested = |name: &str| is_requested_attribute(requested, name);
    let kms_reuse_default =
        queue_provider::default_queue_attribute("KmsDataKeyReusePeriodSeconds", &stored);
    for (name, _) in queue_provider::QUEUE_ATTRIBUTE_DEFAULTS {
        if is_requested(name)
            && let Some(value) = queue_provider::default_queue_attribute(name, &stored)
        {
            stored
                .entry(name.to_owned())
                .or_insert_with(|| value.to_owned());
        }
    }
    stored.retain(|name, _| is_requested(name));
    if is_requested("KmsDataKeyReusePeriodSeconds")
        && let Some(value) = kms_reuse_default
    {
        stored
            .entry("KmsDataKeyReusePeriodSeconds".to_owned())
            .or_insert_with(|| value.to_owned());
    }
    for (name, value) in [
        ("ApproximateNumberOfMessages", counts.visible),
        ("ApproximateNumberOfMessagesNotVisible", counts.not_visible),
        ("ApproximateNumberOfMessagesDelayed", counts.delayed),
    ] {
        if is_requested(name) {
            stored.insert(name.to_string(), value.to_string());
        }
    }
    stored
}

/// Resolves when the slot mark changes; never without a board.
async fn wake_changed(wake: &mut Option<tokio::sync::watch::Receiver<queue_provider::WakeMark>>) {
    if let Some(receiver) = wake
        && receiver.changed().await.is_ok()
    {
        return;
    }
    std::future::pending::<()>().await;
}
