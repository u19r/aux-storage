use std::{collections::HashMap, io, str::Utf8Error};

use http_request::reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, USER_AGENT};
use pubsub_provider::{
    PublishRequest, PubsubError, PubsubMessageId, PubsubResult, Subscription, TopicArn,
};
use serde::Serialize;
use storage_types::TimestampMillis;
use url::Url;

use crate::delivery_config::PubsubDeliveryConfig;

pub trait PubsubNotificationSigner: Send + Sync {
    fn sign(&self, request: PubsubNotificationSignRequest<'_>) -> PubsubResult<String>;
}

#[derive(Debug, Clone, Copy)]
pub struct PubsubNotificationSignRequest<'a> {
    pub signature_version: &'static str,
    pub string_to_sign: &'a str,
}

pub(crate) struct NotificationRenderContext<'a> {
    pub published_at: TimestampMillis,
    pub request: &'a PublishRequest,
    pub message_id: &'a PubsubMessageId,
    pub subscription: &'a Subscription,
    pub delivery_config: &'a PubsubDeliveryConfig,
    pub signer: Option<&'a dyn PubsubNotificationSigner>,
}

pub(crate) struct ConfirmationRenderContext<'a> {
    pub topic_arn: &'a TopicArn,
    pub message_id: &'a PubsubMessageId,
    pub token: &'a str,
    pub sent_at: TimestampMillis,
    pub delivery_config: &'a PubsubDeliveryConfig,
    pub signer: Option<&'a dyn PubsubNotificationSigner>,
}

pub(crate) fn notification_body(context: NotificationRenderContext<'_>) -> PubsubResult<String> {
    let timestamp = format_notification_timestamp(context.published_at);
    let signing_cert_url = context
        .delivery_config
        .signing_cert_url
        .as_deref()
        .unwrap_or("");
    let unsubscribe_url = unsubscribe_url(context.delivery_config, context.subscription)?;
    let signature = sign(context.signer, || {
        notification_string_to_sign(context.request, context.message_id, &timestamp)
    })?;

    let fields = [
        ("Type", "Notification"),
        ("MessageId", context.message_id.as_str()),
        ("TopicArn", context.request.topic_arn.as_str()),
    ]
    .into_iter()
    .chain(
        context
            .request
            .subject
            .as_deref()
            .map(|subject| ("Subject", subject)),
    )
    .chain([
        ("Message", context.request.message.as_str()),
        ("Timestamp", timestamp.as_str()),
        ("SignatureVersion", "1"),
        ("Signature", signature.as_str()),
        ("SigningCertURL", signing_cert_url),
        ("UnsubscribeURL", unsubscribe_url.as_str()),
    ]);
    render_body(fields, Some(&context.request.message_attributes))
}

pub(crate) fn confirmation_body(context: ConfirmationRenderContext<'_>) -> PubsubResult<String> {
    let timestamp = format_notification_timestamp(context.sent_at);
    let signing_cert_url = context
        .delivery_config
        .signing_cert_url
        .as_deref()
        .unwrap_or("");
    let subscribe_url = subscribe_url(context.delivery_config, context.topic_arn, context.token)?;
    let message = format!(
        "You have chosen to subscribe to the topic {}.\nTo confirm the subscription, visit the \
         SubscribeURL included in this message.",
        context.topic_arn
    );
    let signature = sign(context.signer, || {
        confirmation_string_to_sign(
            &message,
            context.message_id,
            &subscribe_url,
            &timestamp,
            context.token,
            context.topic_arn,
        )
    })?;

    render_body(
        [
            ("Type", "SubscriptionConfirmation"),
            ("MessageId", context.message_id.as_str()),
            ("Token", context.token),
            ("TopicArn", context.topic_arn.as_str()),
            ("Message", message.as_str()),
            ("SubscribeURL", subscribe_url.as_str()),
            ("Timestamp", timestamp.as_str()),
            ("SignatureVersion", "1"),
            ("Signature", signature.as_str()),
            ("SigningCertURL", signing_cert_url),
        ]
        .into_iter(),
        None,
    )
}

pub(crate) fn notification_headers(
    message_id: &PubsubMessageId,
    subscription: &Subscription,
    request: &PublishRequest,
) -> PubsubResult<HeaderMap> {
    let mut headers = base_headers();
    if let Some(content_type) = subscription
        .effective_http_policy
        .as_ref()
        .and_then(|policy| policy.content_type.as_deref())
    {
        insert_header(&mut headers, "content-type", content_type)?;
    }
    if subscription.raw_message_delivery {
        insert_header(&mut headers, "x-amz-sns-rawdelivery", "true")?;
    }
    insert_header(&mut headers, "x-amz-sns-message-type", "Notification")?;
    insert_header(&mut headers, "x-amz-sns-message-id", message_id.as_str())?;
    insert_header(
        &mut headers,
        "x-amz-sns-topic-arn",
        request.topic_arn.as_str(),
    )?;
    insert_header(
        &mut headers,
        "x-amz-sns-subscription-arn",
        subscription.subscription_arn.as_str(),
    )?;
    Ok(headers)
}

pub(crate) fn confirmation_headers(
    message_id: &PubsubMessageId,
    topic_arn: &TopicArn,
) -> PubsubResult<HeaderMap> {
    let mut headers = base_headers();
    insert_header(
        &mut headers,
        "x-amz-sns-message-type",
        "SubscriptionConfirmation",
    )?;
    insert_header(&mut headers, "x-amz-sns-message-id", message_id.as_str())?;
    insert_header(&mut headers, "x-amz-sns-topic-arn", topic_arn.as_str())?;
    Ok(headers)
}

pub(crate) fn notification_string_to_sign(
    request: &PublishRequest,
    message_id: &PubsubMessageId,
    timestamp: &str,
) -> String {
    render_string_to_sign(
        [
            ("Message", request.message.as_str()),
            ("MessageId", message_id.as_str()),
        ]
        .into_iter()
        .chain(
            request
                .subject
                .as_deref()
                .map(|subject| ("Subject", subject)),
        )
        .chain([
            ("Timestamp", timestamp),
            ("TopicArn", request.topic_arn.as_str()),
            ("Type", "Notification"),
        ]),
    )
}

pub(crate) fn confirmation_string_to_sign(
    message: &str,
    message_id: &PubsubMessageId,
    subscribe_url: &str,
    timestamp: &str,
    token: &str,
    topic_arn: &TopicArn,
) -> String {
    render_string_to_sign(
        [
            ("Message", message),
            ("MessageId", message_id.as_str()),
            ("SubscribeURL", subscribe_url),
            ("Timestamp", timestamp),
            ("Token", token),
            ("TopicArn", topic_arn.as_str()),
            ("Type", "SubscriptionConfirmation"),
        ]
        .into_iter(),
    )
}

fn sign(
    signer: Option<&dyn PubsubNotificationSigner>,
    string_to_sign: impl FnOnce() -> String,
) -> PubsubResult<String> {
    match signer {
        Some(signer) => signer.sign(PubsubNotificationSignRequest {
            signature_version: "1",
            string_to_sign: &string_to_sign(),
        }),
        None => Ok(String::new()),
    }
}

fn append_message_attributes(
    body: &mut String,
    message_attributes: &HashMap<String, pubsub_provider::MessageAttribute>,
) -> PubsubResult<()> {
    let mut attributes = message_attributes.iter().collect::<Vec<_>>();
    attributes.sort_unstable_by(|left, right| left.0.cmp(right.0));
    for (index, (name, value)) in attributes.iter().enumerate() {
        let trailing_comma = if index + 1 == attributes.len() {
            ""
        } else {
            ","
        };
        body.push_str("    ");
        append_json_value(body, name)?;
        body.push_str(" : ");
        append_json_value(body, value)?;
        body.push_str(trailing_comma);
        body.push('\n');
    }
    Ok(())
}

fn render_body<'a>(
    fields: impl Iterator<Item = (&'static str, &'a str)> + Clone,
    message_attributes: Option<&HashMap<String, pubsub_provider::MessageAttribute>>,
) -> PubsubResult<String> {
    let attributes = message_attributes.filter(|attributes| !attributes.is_empty());
    // Keep room for ordinary JSON escapes without scanning payloads twice.
    let capacity = 128
        + fields
            .clone()
            .map(|(name, value)| name.len() + value.len() + 11)
            .sum::<usize>()
        + attributes.map_or(0, |attributes| {
            32 + attributes
                .iter()
                .map(|(name, value)| 42 + name.len() + value.byte_len())
                .sum::<usize>()
        });
    let mut body = String::with_capacity(capacity);
    body.push_str("{\n");
    let mut fields = fields.peekable();
    while let Some((name, value)) = fields.next() {
        body.push_str("  ");
        append_json_value(&mut body, name)?;
        body.push_str(" : ");
        append_json_value(&mut body, value)?;
        if fields.peek().is_some() || attributes.is_some() {
            body.push(',');
        }
        body.push('\n');
    }
    if let Some(attributes) = attributes {
        body.push_str("  \"MessageAttributes\" : {\n");
        append_message_attributes(&mut body, attributes)?;
        body.push_str("  }\n");
    }
    body.push('}');
    Ok(body)
}

fn base_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=UTF-8"),
    );
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static("Amazon Simple Notification Service Agent"),
    );
    headers
}

fn insert_header(headers: &mut HeaderMap, name: &'static str, value: &str) -> PubsubResult<()> {
    headers.insert(
        HeaderName::from_static(name),
        HeaderValue::from_str(value).map_err(PubsubError::storage)?,
    );
    Ok(())
}

fn unsubscribe_url(
    delivery_config: &PubsubDeliveryConfig,
    subscription: &Subscription,
) -> PubsubResult<String> {
    let Some(base) = delivery_config.unsubscribe_url_base.as_deref() else {
        return Ok(String::new());
    };
    append_raw_query_pairs(
        base,
        [
            ("Action", "Unsubscribe"),
            ("SubscriptionArn", subscription.subscription_arn.as_str()),
        ],
    )
}

fn subscribe_url(
    delivery_config: &PubsubDeliveryConfig,
    topic_arn: &TopicArn,
    token: &str,
) -> PubsubResult<String> {
    let Some(base) = delivery_config.subscribe_url_base.as_deref() else {
        return Ok(String::new());
    };
    append_raw_query_pairs(
        base,
        [
            ("Action", "ConfirmSubscription"),
            ("TopicArn", topic_arn.as_str()),
            ("Token", token),
        ],
    )
}

fn append_raw_query_pairs<const N: usize>(
    base: &str,
    pairs: [(&str, &str); N],
) -> PubsubResult<String> {
    Url::parse(base).map_err(PubsubError::storage)?;
    let mut rendered = String::with_capacity(
        base.len()
            + pairs
                .iter()
                .map(|(name, value)| name.len() + value.len() + 2)
                .sum::<usize>(),
    );
    rendered.push_str(base);
    for (index, (name, value)) in pairs.iter().copied().enumerate() {
        let separator = if index == 0 {
            if rendered.contains('?') {
                if rendered.ends_with('?') || rendered.ends_with('&') {
                    ""
                } else {
                    "&"
                }
            } else {
                "?"
            }
        } else {
            "&"
        };
        rendered.push_str(separator);
        rendered.push_str(name);
        rendered.push('=');
        rendered.push_str(value);
    }
    Ok(rendered)
}

fn append_json_value<T: Serialize + ?Sized>(body: &mut String, value: &T) -> PubsubResult<()> {
    value
        .serialize(&mut serde_json::Serializer::new(StringWriter { body }))
        .map_err(PubsubError::storage)
}

fn render_string_to_sign<'a>(
    fields: impl Iterator<Item = (&'static str, &'a str)> + Clone,
) -> String {
    let capacity = fields
        .clone()
        .map(|(name, value)| name.len() + value.len() + 2)
        .sum();
    let mut rendered = String::with_capacity(capacity);
    for (name, value) in fields {
        if !rendered.is_empty() {
            rendered.push('\n');
        }
        rendered.push_str(name);
        rendered.push('\n');
        rendered.push_str(value);
    }
    rendered
}

struct StringWriter<'a> {
    body: &'a mut String,
}

impl io::Write for StringWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let value = std::str::from_utf8(buffer).map_err(invalid_utf8)?;
        self.body.push_str(value);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn invalid_utf8(error: Utf8Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

// SNS uses exactly milliseconds and the UTC Z suffix, including at whole
// seconds.
pub(crate) fn format_notification_timestamp(timestamp: TimestampMillis) -> String {
    let mut formatted = timestamp.to_rfc3339().replace("+00:00", "Z");
    if !formatted.contains('.') {
        formatted.insert_str(formatted.len() - 1, ".000");
    }
    formatted
}
