//! One claimed delivery: attempt it, then settle the result under the claim
//! fence (W3 design, sections 1 and 5). An SQS destination on the same store
//! is delivered and settled in one native transaction; other destinations
//! are attempted here and settled in one attempt after the request.

use std::{collections::HashMap, time::Duration};

use http_request::{HttpRequestError, HttpRequestErrorKind};
use pubsub_provider::{
    ClaimedDelivery, DeliveryAttemptResult, DeliveryFailureCode, DeliveryPayload,
    DeliveryRecordKind, DeliveryTarget, LocalDelivery, LocalDeliveryItem, LocalOutcome,
    PublishRequest, PubsubError, PubsubMessageId, PubsubResult, RenderedQueueMessage, SettleInput,
    SettleOutcome, SettleReport, Subscription, SubscriptionProtocol,
};
use queue_provider::{MessageAttributeValue, QueueArn};
use stream_provider::{SubscriptionDestination, SubscriptionMessage, SubscriptionSendOutcome};

use super::{
    delivery_scheduler::BreakerSignal,
    manager::PubsubManager,
    notification::{
        ConfirmationRenderContext, NotificationRenderContext, confirmation_body,
        confirmation_headers, notification_body, notification_headers,
    },
};

/// SQS accepts at most ten message attributes on a raw delivery.
const MAX_RAW_QUEUE_ATTRIBUTES: usize = 10;

/// The payload of a claimed notification, from the record's snapshot.
struct ClaimedNotification {
    published_at: storage_types::TimestampMillis,
    publication_bytes: usize,
    message_id: PubsubMessageId,
    subscription: Subscription,
    request: PublishRequest,
}

/// The deliveries of one claim for one queue of this store.
pub(crate) struct LocalBatch {
    pub(crate) queue: QueueArn,
    pub(crate) items: Vec<LocalDeliveryItem>,
}

/// The settle reports of one local batch, and its records left to lease
/// expiry.
#[derive(Debug, Default)]
pub(crate) struct LocalBatchPass {
    pub(crate) reports: Vec<SettleReport>,
    /// Records whose lease no longer covered the attempt.
    pub(crate) lease_too_short: usize,
    /// Records that `error` left without a report.
    pub(crate) unsettled: usize,
    pub(crate) error: Option<PubsubError>,
}

impl LocalBatchPass {
    /// The earliest retry of its records, which do not back off alike.
    pub(crate) fn retry_due(&self) -> Option<storage_types::TimestampMillis> {
        self.reports
            .iter()
            .filter_map(|report| report.retry_due)
            .min()
    }
}

/// The result of one record, and what it says about its destination: only a
/// request that was sent says anything.
struct Attempted {
    result: DeliveryAttemptResult,
    signal: BreakerSignal,
}

impl Attempted {
    fn sent(result: DeliveryAttemptResult) -> Self {
        let signal = match result {
            DeliveryAttemptResult::Delivered | DeliveryAttemptResult::Permanent(_) => {
                BreakerSignal::Answered
            }
            DeliveryAttemptResult::Transient(_) => BreakerSignal::Failed,
        };
        Self { result, signal }
    }

    fn not_sent(result: DeliveryAttemptResult) -> Self {
        Self {
            result,
            signal: BreakerSignal::NotAttempted,
        }
    }
}

/// One claimed record after its pass: settled, or left to lease expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeliveryPass {
    Settled {
        class: BreakerSignal,
        report: SettleReport,
    },
    /// The lease no longer covers one request and its settle; nothing was
    /// attempted and the record becomes due when the lease ends.
    LeaseTooShort,
}

impl PubsubManager {
    /// Attempt and settle one claimed record. A record is attempted only
    /// while its lease covers the request and the settle (design 4.1).
    pub(crate) async fn deliver_and_settle(
        &self,
        claimed: ClaimedDelivery,
    ) -> PubsubResult<DeliveryPass> {
        let timing = self.delivery_config.timing;
        if !timing.covers_attempt(lease_end(&claimed), self.provider.now()) {
            return Ok(DeliveryPass::LeaseTooShort);
        }
        let jitter = storage_types::ambient::uuid_now_v7().as_u128() as u32;
        // An error before the request (rendering, signing, a store read) is
        // settled as transient under the fence (review D5), so the record
        // reaches its deadline instead of being claimed again every lease.
        let attempted = match self.local_item(&claimed) {
            Ok(Some((queue, item))) => {
                let mut pass = self.deliver_local_batch(queue, vec![item]).await;
                return match (pass.reports.pop(), pass.error) {
                    (Some(report), _) => Ok(DeliveryPass::Settled {
                        class: BreakerSignal::Answered,
                        report,
                    }),
                    (None, Some(error)) => Err(error),
                    (None, None) => Ok(DeliveryPass::LeaseTooShort),
                };
            }
            Ok(None) => self.attempt_delivery(&claimed).await,
            Err(error) => Err(error),
        };
        let Attempted { mut result, signal } =
            attempted.unwrap_or_else(|error| Attempted::not_sent(prepare_failure(&error)));
        let dead_letter = if result == DeliveryAttemptResult::Delivered {
            None
        } else {
            self.dead_letter_message(&claimed.payload)
                .unwrap_or_else(|error| {
                    // Without its message a final decision would lose the
                    // notification: try again until the deadline.
                    let failure = prepare_failure(&error);
                    if matches!(result, DeliveryAttemptResult::Permanent(_)) {
                        result = failure;
                    }
                    None
                })
        };
        let report = self
            .provider
            .settle_delivery(SettleInput {
                message_id: claimed.payload.message_id.clone(),
                http_policy: claimed
                    .payload
                    .subscription
                    .as_ref()
                    .and_then(|subscription| subscription.effective_http_policy.clone()),
                claimed: claimed.state,
                fence: claimed.fence,
                result,
                dead_letter,
                jitter,
                identity: self.identity.clone(),
            })
            .await?;
        self.after_settle(&report);
        Ok(DeliveryPass::Settled {
            class: signal,
            report,
        })
    }

    /// Split claimed records into deliveries to queues of this store,
    /// grouped by queue (review E1), and the other records.
    pub(crate) fn split_local(
        &self,
        claims: Vec<ClaimedDelivery>,
    ) -> (Vec<LocalBatch>, Vec<ClaimedDelivery>) {
        let mut batches: Vec<LocalBatch> = Vec::new();
        let mut others = Vec::new();
        for claimed in claims {
            match self.local_item(&claimed) {
                Ok(Some((queue, item))) => {
                    match batches.iter_mut().find(|batch| batch.queue == queue) {
                        Some(batch) => batch.items.push(item),
                        None => batches.push(LocalBatch {
                            queue,
                            items: vec![item],
                        }),
                    }
                }
                // An error while rendering is settled on the other path
                // (review D5).
                Ok(None) | Err(_) => others.push(claimed),
            }
        }
        (batches, others)
    }

    /// Deliver every record of one queue in one native attempt (review E1).
    /// A record whose lease no longer covers the attempt is left to lease
    /// expiry and counted. A store failure is not a destination failure, so
    /// local batches pass neither the per-destination limit nor the breaker.
    /// A batch over the record or byte bound, or one that the store rejects
    /// for its size, is split in halves; one record that is still too large
    /// is settled as a store failure (finding 4).
    pub(crate) async fn deliver_local_batch(
        &self,
        queue: QueueArn,
        items: Vec<LocalDeliveryItem>,
    ) -> LocalBatchPass {
        let now = self.provider.now();
        let timing = self.delivery_config.timing;
        let mut lease_too_short = 0;
        let items: Vec<LocalDeliveryItem> = items
            .into_iter()
            .filter_map(|item| {
                let until = item.claimed.lease.as_ref().map(|lease| lease.until);
                if timing.covers_attempt(until, now) {
                    Some(item)
                } else {
                    lease_too_short += 1;
                    None
                }
            })
            .collect();
        let mut pass = LocalBatchPass {
            reports: Vec::with_capacity(items.len()),
            lease_too_short,
            ..LocalBatchPass::default()
        };
        let mut pending = vec![items];
        while let Some(items) = pending.pop() {
            if items.is_empty() {
                continue;
            }
            let records = items.len();
            let delivery = LocalDelivery {
                queue: queue.clone(),
                items,
                jitter: storage_types::ambient::uuid_now_v7().as_u128() as u32,
                identity: self.identity.clone(),
            };
            let (settled, error) =
                match self.provider.deliver_to_local_queue(delivery.clone()).await {
                    Ok(LocalOutcome::Settled(settled)) => (settled, None),
                    Ok(LocalOutcome::Partial { reports, error }) => (reports, Some(error)),
                    Ok(LocalOutcome::TooLarge) if records > 1 => {
                        let mut first = delivery.items;
                        let second = first.split_off(first.len() / 2);
                        pending.push(second);
                        pending.push(first);
                        continue;
                    }
                    Ok(LocalOutcome::TooLarge) => match self.settle_too_large(delivery).await {
                        Ok(report) => (vec![report], None),
                        Err(error) => (Vec::new(), Some(error)),
                    },
                    Err(error) => (Vec::new(), Some(error)),
                };
            // A later piece can fail, and these are already committed.
            settled.iter().for_each(|report| self.after_settle(report));
            if error.is_some() {
                pass.unsettled =
                    records - settled.len() + pending.iter().map(Vec::len).sum::<usize>();
                pass.error = error;
            }
            pass.reports.extend(settled);
            if pass.error.is_some() {
                break;
            }
        }
        pass
    }

    /// One record that the store rejects for its size: a transient store
    /// failure, so it reaches its deadline instead of looping.
    async fn settle_too_large(&self, delivery: LocalDelivery) -> PubsubResult<SettleReport> {
        let Some(item) = delivery.items.into_iter().next() else {
            return Err(PubsubError::storage("a local delivery has no item"));
        };
        self.provider
            .settle_delivery(SettleInput {
                http_policy: None,
                claimed: item.claimed,
                message_id: item.message_id,
                fence: item.fence,
                result: DeliveryAttemptResult::Transient(
                    DeliveryFailureCode::QueueStoreUnavailable,
                ),
                dead_letter: Some(item.message),
                jitter: delivery.jitter,
                identity: delivery.identity,
            })
            .await
    }

    /// An SQS notification on the built-in target is delivered in the store's
    /// own transaction. A raw delivery with too many attributes, or an
    /// endpoint that is no longer a queue ARN of this deployment, is a
    /// permanent failure that the settle path decides.
    fn local_item(
        &self,
        claimed: &ClaimedDelivery,
    ) -> PubsubResult<Option<(QueueArn, LocalDeliveryItem)>> {
        Ok(self
            .render_queue_payload(&claimed.payload)?
            .map(|(queue, message)| {
                (
                    queue,
                    LocalDeliveryItem {
                        claimed: claimed.state.clone(),
                        fence: claimed.fence.clone(),
                        message_id: claimed.payload.message_id.clone(),
                        message,
                    },
                )
            }))
    }

    fn render_queue_payload(
        &self,
        payload: &DeliveryPayload,
    ) -> PubsubResult<Option<(QueueArn, RenderedQueueMessage)>> {
        if payload.target != DeliveryTarget::BuiltIn
            || !payload
                .subscription
                .as_ref()
                .is_some_and(|s| s.protocol == SubscriptionProtocol::Queue)
        {
            return Ok(None);
        }
        let Some(notification) = claimed_notification(payload) else {
            return Ok(None);
        };
        if is_raw_over_attribute_limit(&notification) {
            return Ok(None);
        }
        let Ok(queue) = QueueArn::parse(&notification.subscription.endpoint, &self.identity) else {
            return Ok(None);
        };
        Ok(Some((queue, self.queue_rendering(&notification)?)))
    }

    /// The dead-letter message has the form of a normal delivery of the
    /// subscription (AWS, section 14). A confirmation never moves.
    fn dead_letter_message(
        &self,
        payload: &DeliveryPayload,
    ) -> PubsubResult<Option<RenderedQueueMessage>> {
        claimed_notification(payload)
            .map(|notification| self.queue_rendering(&notification))
            .transpose()
    }

    async fn attempt_delivery(&self, claimed: &ClaimedDelivery) -> PubsubResult<Attempted> {
        let permanent = |failure| Attempted::not_sent(DeliveryAttemptResult::Permanent(failure));
        let record = &claimed.payload;
        if let DeliveryRecordKind::SubscriptionConfirmation { token } = &record.kind {
            let Some(subscription) = self
                .provider
                .get_subscription(&claimed.state.subscription_arn)
                .await?
            else {
                return Ok(permanent(DeliveryFailureCode::Internal));
            };
            return self
                .send_confirmation(&record.message_id, &subscription, token)
                .await;
        }
        let Some(notification) = claimed_notification(record) else {
            return Ok(permanent(DeliveryFailureCode::Internal));
        };
        match (record.target, notification.subscription.protocol) {
            (DeliveryTarget::CustomSender, _) => Ok(self.send_custom_delivery(notification).await),
            (DeliveryTarget::BuiltIn, SubscriptionProtocol::Queue) => {
                let failure = if is_raw_over_attribute_limit(&notification) {
                    DeliveryFailureCode::RawAttributeLimit
                } else {
                    DeliveryFailureCode::DestinationMissing
                };
                Ok(permanent(failure))
            }
            (DeliveryTarget::BuiltIn, SubscriptionProtocol::Http | SubscriptionProtocol::Https) => {
                let body = if notification.subscription.raw_message_delivery {
                    notification.request.message.clone()
                } else {
                    self.envelope(&notification)?
                };
                let headers = notification_headers(
                    &notification.message_id,
                    &notification.subscription,
                    &notification.request,
                )?;
                Ok(self
                    .send_http_delivery(&notification.subscription.endpoint, headers, body)
                    .await)
            }
        }
    }

    async fn send_custom_delivery(&self, notification: ClaimedNotification) -> Attempted {
        let Some(sender) = self.subscription_message_sender.as_ref() else {
            return Attempted::not_sent(not_configured("custom sender"));
        };
        let destination = subscription_destination(&notification.subscription);
        let message = SubscriptionMessage::new(
            notification.subscription.subscription_arn.to_string(),
            notification.message_id.to_string(),
            destination,
            notification.request.message.into_bytes(),
        )
        .with_attributes(
            notification
                .request
                .message_attributes
                .into_iter()
                .map(|(name, value)| (name, value.wire_value().into_owned()))
                .collect(),
        );
        // A hung sender ends at the request timeout (review D6), so its
        // destination slot is freed and the lease still covers the settle.
        Attempted::sent(
            match tokio::time::timeout(
                self.delivery_config.timing.request_timeout(),
                sender.send_subscription_message(message),
            )
            .await
            {
                Ok(Ok(
                    SubscriptionSendOutcome::Delivered
                    | SubscriptionSendOutcome::AcceptedForDelivery,
                )) => DeliveryAttemptResult::Delivered,
                Ok(Err(_)) | Err(_) => {
                    DeliveryAttemptResult::Transient(DeliveryFailureCode::CustomSender)
                }
            },
        )
    }

    async fn send_http_delivery(
        &self,
        endpoint: &str,
        headers: http_request::reqwest::header::HeaderMap,
        body: String,
    ) -> Attempted {
        let Some(client) = &self.http_client else {
            return Attempted::not_sent(not_configured("HTTP client"));
        };
        Attempted::sent(
            match client
                .post(endpoint)
                .headers(headers)
                .timeout(self.delivery_config.timing.request_timeout())
                .body(body)
                .send()
                .await
            {
                Ok(response) => DeliveryAttemptResult::from_http_status(response.status().as_u16()),
                Err(HttpRequestError::Transport {
                    kind: HttpRequestErrorKind::Timeout,
                }) => DeliveryAttemptResult::Transient(DeliveryFailureCode::HttpTimeout),
                Err(HttpRequestError::Transport {
                    kind: HttpRequestErrorKind::Connect,
                }) => DeliveryAttemptResult::Transient(DeliveryFailureCode::HttpConnect),
                Err(_) => DeliveryAttemptResult::Transient(DeliveryFailureCode::HttpTransport),
            },
        )
    }

    async fn send_confirmation(
        &self,
        message_id: &PubsubMessageId,
        subscription: &Subscription,
        token: &str,
    ) -> PubsubResult<Attempted> {
        if !matches!(
            subscription.protocol,
            SubscriptionProtocol::Http | SubscriptionProtocol::Https
        ) {
            return Ok(Attempted::not_sent(DeliveryAttemptResult::Permanent(
                DeliveryFailureCode::Internal,
            )));
        }
        if !subscription.confirmation.pending_confirmation() {
            return Ok(Attempted::not_sent(DeliveryAttemptResult::Delivered));
        }
        let body = confirmation_body(ConfirmationRenderContext {
            topic_arn: &subscription.topic_arn,
            message_id,
            token,
            sent_at: self.provider.now(),
            delivery_config: &self.delivery_config,
            signer: self.notification_signer.as_deref(),
        })?;
        let headers = confirmation_headers(message_id, &subscription.topic_arn)?;
        Ok(self
            .send_http_delivery(&subscription.endpoint, headers, body)
            .await)
    }

    /// The queue message of a subscription: the raw body with the original
    /// attributes, or the notification envelope with no attributes.
    fn queue_rendering(
        &self,
        notification: &ClaimedNotification,
    ) -> PubsubResult<RenderedQueueMessage> {
        if notification.subscription.raw_message_delivery {
            return Ok(RenderedQueueMessage {
                message_group_id: notification.request.message_group_id.clone(),
                publication_bytes: notification.publication_bytes,
                body: notification.request.message.clone(),
                attributes: queue_message_attributes(&notification.request.message_attributes),
            });
        }
        Ok(RenderedQueueMessage {
            message_group_id: notification.request.message_group_id.clone(),
            publication_bytes: notification.publication_bytes,
            body: self.envelope(notification)?,
            attributes: None,
        })
    }

    fn envelope(&self, notification: &ClaimedNotification) -> PubsubResult<String> {
        notification_body(NotificationRenderContext {
            published_at: notification.published_at,
            request: &notification.request,
            message_id: &notification.message_id,
            subscription: &notification.subscription,
            delivery_config: &self.delivery_config,
            signer: self.notification_signer.as_deref(),
        })
    }

    /// Wake the receives of a queue that the commit wrote to, and log a
    /// drop with its identifiers only (no body, no attributes).
    fn after_settle(&self, report: &SettleReport) {
        if let (Some(queue_url), Some(queue_wake)) = (&report.woken_queue, &self.queue_wake) {
            queue_wake.signal_committed_send(queue_url, Duration::ZERO);
        }
        if let SettleOutcome::Dropped(reason) = report.outcome {
            tracing::warn!(
                reason = reason.label(),
                subscription_arn = report.subscription_arn.as_ref().map(|arn| arn.as_str()),
                message_id = report.message_id.as_ref().map(|id| id.as_str()),
                "pubsub delivery dropped"
            );
        }
    }
}

impl pubsub_provider::LocalQueueRenderer for PubsubManager {
    fn render(&self, payload: &DeliveryPayload) -> Option<(QueueArn, RenderedQueueMessage)> {
        if self.notification_signer.is_some() {
            return None;
        }
        self.render_queue_payload(payload)
            .ok()
            .flatten()
            .filter(|(queue, _)| queue.is_in_region(&self.identity))
    }
}

/// The lease end of a claimed delivery.
fn lease_end(claimed: &ClaimedDelivery) -> Option<storage_types::TimestampMillis> {
    claimed.state.lease.as_ref().map(|lease| lease.until)
}

fn claimed_notification(record: &DeliveryPayload) -> Option<ClaimedNotification> {
    if !matches!(record.kind, DeliveryRecordKind::Notification) {
        return None;
    }
    let subscription = record.subscription.clone()?;
    let message = record.message_body.clone()?;
    Some(ClaimedNotification {
        published_at: record.created_at,
        publication_bytes: record.publication_bytes,
        message_id: record.message_id.clone(),
        request: PublishRequest {
            message_group_id: record.message_group_id.clone(),
            topic_arn: subscription.topic_arn.clone(),
            message,
            subject: record.subject.clone(),
            message_attributes: record.message_attributes.clone(),
        },
        subscription,
    })
}

fn is_raw_over_attribute_limit(notification: &ClaimedNotification) -> bool {
    notification.subscription.raw_message_delivery
        && notification.request.message_attributes.len() > MAX_RAW_QUEUE_ATTRIBUTES
}

/// A failure before the request: logged without payload, retried until the
/// deadline.
fn prepare_failure(error: &PubsubError) -> DeliveryAttemptResult {
    tracing::error!(
        error_type = error.aws_query_error_type(),
        "pubsub delivery could not be prepared"
    );
    DeliveryAttemptResult::Transient(DeliveryFailureCode::Internal)
}

/// A missing transport is a configuration defect; it is retried, not
/// dropped, and logged.
fn not_configured(what: &'static str) -> DeliveryAttemptResult {
    tracing::error!(
        missing = what,
        "pubsub delivery transport is not configured"
    );
    DeliveryAttemptResult::Transient(DeliveryFailureCode::NotConfigured)
}

fn queue_message_attributes(
    attributes: &HashMap<String, pubsub_provider::MessageAttribute>,
) -> Option<HashMap<String, MessageAttributeValue>> {
    if attributes.is_empty() {
        return None;
    }
    let attributes = attributes
        .iter()
        .map(|(name, value)| {
            let binary = matches!(
                value.base_attribute(),
                pubsub_provider::MessageAttribute::Binary(_)
            );
            let string_value = (!binary).then(|| {
                value
                    .canonical_number()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.wire_value().into_owned())
            });
            (
                name.clone(),
                MessageAttributeValue {
                    string_value,
                    binary_value: binary.then(|| value.wire_value().into_owned()),
                    data_type: value.data_type().to_owned(),
                },
            )
        })
        .collect();
    Some(attributes)
}

fn subscription_destination(subscription: &Subscription) -> SubscriptionDestination {
    SubscriptionDestination::new(
        subscription.protocol.as_str(),
        subscription.endpoint.clone(),
    )
    .with_extra_json(subscription.extra_json.clone())
}
