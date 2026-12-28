use std::collections::{BTreeMap, HashMap};

use http_error::{HttpApiError, QueryXml};
use pubsub_provider::{
    ConfirmSubscriptionRequest, CreateTopicRequest, GetSubscriptionAttributesRequest,
    GetTopicAttributesRequest, ListSubscriptionsRequest, ListTopicsRequest, PublishBatchEntry,
    PublishBatchResult, PublishRequest, PubsubError, PubsubMessageId, PubsubResult,
    PubsubValidationKind, SetSubscriptionAttributesRequest, SetTopicAttributesRequest,
    SubscribeRequest, SubscribeResponse, Subscription, SubscriptionArn, SubscriptionProtocol,
    TopicArn, TopicName,
};

use crate::PubsubManager;

const PUBSUB_QUERY_XMLNS: &str = "https://sns.amazonaws.com/doc/2010-03-31/";

/// A failed member of a `PublishBatch` response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishBatchFailure {
    pub id: String,
    pub code: &'static str,
    pub message: String,
    pub sender_fault: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionView {
    pub topic_arn: TopicArn,
    pub subscription_arn: SubscriptionArn,
    pub protocol: SubscriptionProtocol,
    pub endpoint: String,
    /// The account of the topic.
    pub owner: String,
    /// Listed as `PendingConfirmation` instead of its ARN.
    pub pending: bool,
}

impl From<Subscription> for SubscriptionView {
    fn from(subscription: Subscription) -> Self {
        Self {
            owner: subscription.owner().to_owned(),
            pending: subscription.confirmation.pending_confirmation(),
            topic_arn: subscription.topic_arn,
            subscription_arn: subscription.subscription_arn,
            protocol: subscription.protocol,
            endpoint: subscription.endpoint,
        }
    }
}

// One row binds each Query name to its public payloads and the manager call.
macro_rules! sns_query_actions {
    (@has_result) => { false };
    (@has_result {$($field:ident),+}) => { true };
    (@decode Publish, $decoded:expr; ($request:ident)) => {{
        let (request, structure) = $decoded;
        Ok(match structure {
            pubsub_provider::MessageStructure::String => PubsubAction::Publish(request),
            pubsub_provider::MessageStructure::Json => PubsubAction::PublishJson(request),
        })
    }};
    (@decode $action:ident, $decoded:expr; ($request:ident)) => {
        Ok(PubsubAction::$action($decoded))
    };
    (@decode $action:ident, $decoded:expr; {$($field:ident),+}) => {{
        let ($($field,)+) = $decoded;
        Ok(PubsubAction::$action { $($field),+ })
    }};
    (@name $action:ident) => { (concat!(stringify!($action), "Response"), concat!(stringify!($action), "Result")) };
    (@name $action:ident, $name:expr) => { $name };
    ($(
        $action:ident
        $(($request:ident: $request_type:ty))?
        $({$( $(#[$field_doc:meta])* $field:ident: $field_type:ty ),+})?
        $(| $alias:ident($alias_request:ident: $alias_type:ty))?
        => $(returns {$( $(#[$result_doc:meta])* $result:ident: $result_type:ty ),+})?
        {
            decode($fields:ident) $decoded:expr;
            $(decode_alias($alias_fields:ident) $alias_decoded:expr;)?
            execute($manager:ident) $executed:expr;
            $(name $name:expr;)?
            render($xml:ident) $body:expr;
        }
    )+) => {
        #[derive(Clone, PartialEq, Eq)]
        #[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
        pub enum PubsubAction {
            PublishJson(PublishRequest),
            $(
                $action $(($request_type))? $({$($(#[$field_doc])* $field: $field_type),+})?,
                $($alias($alias_type),)?
            )+
        }

        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum PubsubSuccess {
            $($action $({$($(#[$result_doc])* $result: $result_type),+})?,)+
        }

        pub fn decode_query_request(body: &[u8]) -> PubsubResult<PubsubAction> {
            let mut fields = url::form_urlencoded::parse(body)
                .into_owned()
                .collect::<BTreeMap<String, String>>();
            let action = required(&mut fields, "Action")?;
            match action.as_str() {
                $(
                    stringify!($action) => {
                        let mut $fields = fields;
                        sns_query_actions!(@decode $action, $decoded; $(($request))? $({$($field),+})?)
                    }
                    $(
                        stringify!($alias) => {
                            let mut $alias_fields = fields;
                            Ok(PubsubAction::$alias($alias_decoded))
                        }
                    )?
                )+
                _ => Err(PubsubError::validation_with_detail(
                    PubsubValidationKind::UnsupportedAttribute,
                    action,
                )),
            }
        }

        impl PubsubManager {
            pub async fn execute_query_action(&self, action: PubsubAction) -> PubsubResult<PubsubSuccess> {
                match action {
                    PubsubAction::PublishJson(request) => {
                        let response = self.publish_with_structure(request, pubsub_provider::MessageStructure::Json).await?;
                        Ok(PubsubSuccess::Publish { message_id: response.message_id })
                    }
                    $(
                        PubsubAction::$action $(($request))? $({$($field),+})?
                        $(| PubsubAction::$alias($alias_request))? => {
                            let $manager = self;
                            let ($($($result,)+)?) = $executed;
                            Ok(PubsubSuccess::$action $({$($result),+})?)
                        }
                    )+
                }
            }
        }

        pub fn render_query_success(success: &PubsubSuccess, request_id: &str) -> String {
            let mut xml = QueryXml::<false>::new("");
            match success {
                $(
                    PubsubSuccess::$action $({$($result),+})? => {
                        let (response, result) = sns_query_actions!(@name $action $(, $name)?);
                        xml.open_with_namespace(response, PUBSUB_QUERY_XMLNS);
                        if sns_query_actions!(@has_result $({$($result),+})?) {
                            xml.open(result);
                        }
                        let $xml = &mut xml;
                        $body;
                        if sns_query_actions!(@has_result $({$($result),+})?) {
                            xml.close(result);
                        }
                        xml.open("ResponseMetadata");
                        xml.element("RequestId", request_id);
                        xml.close("ResponseMetadata");
                        xml.close(response);
                    }
                )+
            }
            xml.into_string()
        }
    };
}

sns_query_actions! {
    CreateTopic(request: CreateTopicRequest) => returns { topic_arn: TopicArn } {
        decode(fields) CreateTopicRequest {
            name: TopicName::new(required(&mut fields, "Name")?)?,
            tags: decode_tags(&fields)?,
            attributes: decode_entry_map(fields, "Attributes"),
        };
        execute(manager) (manager.create_topic_with(request).await?.topic_arn,);
        render(xml) xml.element("TopicArn", topic_arn.as_str());
    }

    TagResource { resource_arn: TopicArn, tags: BTreeMap<String, String> } => {
        decode(fields) (required_topic_arn(&mut fields, "ResourceArn")?, decode_tags(&fields)?);
        execute(manager) {
            manager.provider.change_topic_tags(&resource_arn, tags, Vec::new()).await?;
        };
        render(_xml) {};
    }

    UntagResource { resource_arn: TopicArn, tag_keys: Vec<String> } => {
        decode(fields) (
            required_topic_arn(&mut fields, "ResourceArn")?,
            decode_members(&fields, "TagKeys.member."),
        );
        execute(manager) {
            manager.provider
                .change_topic_tags(&resource_arn, BTreeMap::new(), tag_keys)
                .await?;
        };
        render(_xml) {};
    }

    ListTagsForResource { resource_arn: TopicArn } => returns { tags: BTreeMap<String, String> } {
        decode(fields) (required_topic_arn(&mut fields, "ResourceArn")?,);
        execute(manager) {
            let topic = manager.provider.get_topic(&resource_arn).await?
                .ok_or_else(|| PubsubError::tagged_resource_not_found(resource_arn.to_string()))?;
            (topic.tags,)
        };
        render(xml) {
            xml.open("Tags");
            for (key, value) in tags {
                xml.open("member");
                xml.element("Key", key);
                xml.element("Value", value);
                xml.close("member");
            }
            xml.close("Tags");
        };
    }

    DeleteTopic { topic_arn: TopicArn } => {
        decode(fields) (required_topic_arn(&mut fields, "TopicArn")?,);
        execute(manager) manager.delete_topic(topic_arn).await?;
        render(_xml) {};
    }

    GetTopicAttributes(request: GetTopicAttributesRequest) => returns { attributes: HashMap<String, String> } {
        decode(fields) GetTopicAttributesRequest {
            topic_arn: required_topic_arn(&mut fields, "TopicArn")?,
        };
        execute(manager) (manager.get_topic_attributes(request).await?.attributes,);
        render(xml) write_query_attributes(xml, attributes);
    }

    SetTopicAttributes(request: SetTopicAttributesRequest) => {
        decode(fields) SetTopicAttributesRequest {
            topic_arn: required_topic_arn(&mut fields, "TopicArn")?,
            attributes: decode_named_attribute(&mut fields)?,
        };
        execute(manager) manager.set_topic_attributes(request).await?;
        render(_xml) {};
    }

    ListTopics(request: ListTopicsRequest) => returns { topic_arns: Vec<TopicArn>, next_token: Option<String> } {
        decode(fields) ListTopicsRequest { next_token: fields.remove("NextToken") };
        execute(manager) {
            let response = manager.list_topics(request).await?;
            (
                response.topics.into_iter().map(|topic| topic.topic_arn).collect(),
                response.next_token,
            )
        };
        render(xml) {
            xml.open("Topics");
            for arn in topic_arns {
                xml.open("member");
                xml.element("TopicArn", arn.as_str());
                xml.close("member");
            }
            xml.close("Topics");
            xml.optional("NextToken", next_token.as_deref());
        };
    }

    Subscribe {
        request: SubscribeRequest,
        /// `ReturnSubscriptionArn=true` returns the real ARN while confirmation is pending.
        return_subscription_arn: bool
    } => returns { subscription_arn: String } {
        decode(fields) {
            let protocol_text = required(&mut fields, "Protocol")?;
            let protocol = SubscriptionProtocol::parse(&protocol_text)
                .map_err(|rejection| rejection.error(&protocol_text))?;
            let topic_arn = required_topic_arn(&mut fields, "TopicArn")?;
            let endpoint = required(&mut fields, "Endpoint")?;
            let extra_json = fields
                .remove("ExtraJson")
                .map(|raw| serde_json::from_str(&raw))
                .transpose()?
                .unwrap_or(serde_json::Value::Null);
            let return_subscription_arn = fields
                .remove("ReturnSubscriptionArn")
                .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            (
                SubscribeRequest {
                    topic_arn,
                    protocol,
                    endpoint,
                    attributes: decode_entry_map(fields, "Attributes"),
                    extra_json,
                },
                return_subscription_arn,
            )
        };
        execute(manager) {
            let subscription = manager.subscribe_subscription(request).await?;
            let subscription_arn = if return_subscription_arn {
                subscription.subscription_arn.to_string()
            } else {
                SubscribeResponse::from(&subscription).subscription_arn
            };
            (subscription_arn,)
        };
        render(xml) xml.element("SubscriptionArn", subscription_arn);
    }

    ConfirmSubscription(request: ConfirmSubscriptionRequest) => returns { subscription_arn: SubscriptionArn } {
        decode(fields) ConfirmSubscriptionRequest {
            topic_arn: required_topic_arn(&mut fields, "TopicArn")?,
            token: required(&mut fields, "Token")?,
        };
        execute(manager) (manager.confirm_subscription(request).await?.subscription_arn,);
        render(xml) xml.element("SubscriptionArn", subscription_arn.as_str());
    }

    Unsubscribe { subscription_arn: SubscriptionArn } => {
        decode(fields) (required_subscription_arn(&mut fields)?,);
        execute(manager) manager.unsubscribe(subscription_arn).await?;
        render(_xml) {};
    }

    GetSubscriptionAttributes(request: GetSubscriptionAttributesRequest) => returns { attributes: HashMap<String, String> } {
        decode(fields) GetSubscriptionAttributesRequest {
            subscription_arn: required_subscription_arn(&mut fields)?,
        };
        execute(manager) (manager.get_subscription_attributes(request).await?.attributes,);
        render(xml) write_query_attributes(xml, attributes);
    }

    SetSubscriptionAttributes(request: SetSubscriptionAttributesRequest) => {
        decode(fields) SetSubscriptionAttributesRequest {
            subscription_arn: required_subscription_arn(&mut fields)?,
            attributes: decode_named_attribute(&mut fields)?,
        };
        execute(manager) manager.set_subscription_attributes(request).await?;
        render(_xml) {};
    }

    ListSubscriptions(request: ListSubscriptionsRequest)
    | ListSubscriptionsByTopic(request: ListSubscriptionsRequest)
    => returns {
        /// Selects the Query response name.
        by_topic: bool,
        subscriptions: Vec<SubscriptionView>,
        next_token: Option<String>
    } {
        decode(fields) ListSubscriptionsRequest {
            topic_arn: None,
            next_token: fields.remove("NextToken"),
        };
        decode_alias(fields) ListSubscriptionsRequest {
            topic_arn: Some(required_topic_arn(&mut fields, "TopicArn")?),
            next_token: fields.remove("NextToken"),
        };
        execute(manager) {
            let by_topic = request.topic_arn.is_some();
            let response = manager.list_subscriptions(request).await?;
            (
                by_topic,
                response.subscriptions.into_iter().map(SubscriptionView::from).collect(),
                response.next_token,
            )
        };
        name if *by_topic { ("ListSubscriptionsByTopicResponse", "ListSubscriptionsByTopicResult") } else { ("ListSubscriptionsResponse", "ListSubscriptionsResult") };
        render(xml) {
            xml.open("Subscriptions");
            for subscription in subscriptions {
                // AWS lists an unconfirmed subscription under this literal.
                let listed_arn = if subscription.pending {
                    "PendingConfirmation"
                } else {
                    subscription.subscription_arn.as_str()
                };
                xml.open("member");
                xml.element("TopicArn", subscription.topic_arn.as_str());
                xml.element("Protocol", subscription.protocol.as_str());
                xml.element("Endpoint", &subscription.endpoint);
                xml.element("SubscriptionArn", listed_arn);
                xml.element("Owner", &subscription.owner);
                xml.close("member");
            }
            xml.close("Subscriptions");
            xml.optional("NextToken", next_token.as_deref());
        };
    }

    Publish(request: PublishRequest) => returns { message_id: PubsubMessageId } {
        decode(fields) {
            if fields.contains_key("MessageDeduplicationId") {
                return Err(PubsubError::validation(
                    PubsubValidationKind::MessageDeduplicationIdOnStandardTopic,
                ));
            }
            let message = required(&mut fields, "Message")?;
            let structure = pubsub_provider::MessageStructure::parse(
                fields.remove("MessageStructure").as_deref(),
            )?;
            let topic_arn = fields.remove("TopicArn");
            let target_arn = fields.remove("TargetArn");
            if topic_arn.is_some() && target_arn.is_some() {
                return Err(PubsubError::validation_with_detail(
                    PubsubValidationKind::InvalidAttributeValue,
                    "TopicArn Reason: Both TopicArn and TargetArn specified. Use only one or the \
                     other.",
                ));
            }
            let topic_arn = topic_arn.or(target_arn).ok_or_else(|| {
                PubsubError::validation_with_detail(
                    PubsubValidationKind::InvalidAttributeValue,
                    "TopicArn or TargetArn Reason: no value for required parameter",
                )
            })?;
            let topic_arn = TopicArn::new(topic_arn)?;
            let message_group_id = fields
                .remove("MessageGroupId")
                .map(queue_provider::MessageGroupId::try_from)
                .transpose()
                .map_err(|_| {
                    PubsubError::validation(PubsubValidationKind::InvalidMessageGroupId)
                })?;
            let subject = fields.remove("Subject");
            let message_attributes = decode_message_attributes(fields)?;
            let request = PublishRequest {
                message_group_id,
                topic_arn,
                message,
                subject,
                message_attributes,
            };
            (request, structure)
        };
        execute(manager) (manager.publish(request).await?.message_id,);
        render(xml) xml.element("MessageId", message_id.as_str());
    }

    PublishBatch { topic_arn: TopicArn, entries: Vec<PublishBatchEntry> }
    => returns { successful: Vec<(String, PubsubMessageId)>, failed: Vec<PublishBatchFailure> } {
        decode(fields) {
            let topic_arn = required_topic_arn(&mut fields, "TopicArn")?;
            let entries = decode_publish_batch(&topic_arn, fields)?;
            (topic_arn, entries)
        };
        execute(manager) {
            let mut successful = Vec::new();
            let mut failed = Vec::new();
            for result in manager.publish_batch(topic_arn, entries).await? {
                match result {
                    PublishBatchResult::Successful { id, message_id } => {
                        successful.push((id, message_id));
                    }
                    PublishBatchResult::Failed { id, error } => {
                        failed.push(PublishBatchFailure {
                            id,
                            code: error.aws_query_error_type(),
                            message: error.aws_query_message(),
                            sender_fault: error.aws_query_status_code() < 500,
                        });
                    }
                }
            }
            (successful, failed)
        };
        render(xml) {
            // Preserve AWS member child order and self-closing empty lists (probe A7).
            if successful.is_empty() {
                xml.empty("Successful");
            } else {
                xml.open("Successful");
                for (id, message_id) in successful {
                    xml.open("member");
                    xml.element("MessageId", message_id.as_str());
                    xml.element("Id", id);
                    xml.close("member");
                }
                xml.close("Successful");
            }
            if failed.is_empty() {
                xml.empty("Failed");
            } else {
                xml.open("Failed");
                for failure in failed {
                    xml.open("member");
                    xml.element("Code", failure.code);
                    xml.element("SenderFault", if failure.sender_fault { "true" } else { "false" });
                    xml.element("Id", &failure.id);
                    xml.element("Message", &failure.message);
                    xml.close("member");
                }
                xml.close("Failed");
            }
        };
    }
}

fn required_topic_arn(fields: &mut BTreeMap<String, String>, name: &str) -> PubsubResult<TopicArn> {
    TopicArn::new(required(fields, name)?)
}

fn required_subscription_arn(
    fields: &mut BTreeMap<String, String>,
) -> PubsubResult<SubscriptionArn> {
    SubscriptionArn::new(required(fields, "SubscriptionArn")?)
}

const BATCH_ENTRY_LIST: &str = "PublishBatchRequestEntries";
const BATCH_ENTRY_PREFIX: &str = "PublishBatchRequestEntries.member.";
const MAX_BATCH_ENTRIES: usize = 10;
const MAX_BATCH_ENTRY_ID_LENGTH: usize = 80;

/// Request errors fail the whole `PublishBatch` (probe A7); entry errors
/// (empty message, `MessageStructure`) become `Failed` members later.
fn decode_publish_batch(
    topic_arn: &TopicArn,
    fields: BTreeMap<String, String>,
) -> PubsubResult<Vec<PublishBatchEntry>> {
    let mut members = BTreeMap::<usize, BTreeMap<String, String>>::new();
    let fields_have_empty_list = fields.contains_key(BATCH_ENTRY_LIST);
    for (field, value) in fields {
        let Some(rest) = field.strip_prefix(BATCH_ENTRY_PREFIX) else {
            continue;
        };
        // A member field name without `<index>.<name>` is a request error
        // (review D10; AWS text not probed).
        let invalid = || {
            PubsubError::validation_with_detail(PubsubValidationKind::InvalidBatchMember, &field)
        };
        let (index, part) = rest.split_once('.').ok_or_else(invalid)?;
        let index = index.parse::<usize>().map_err(|_| invalid())?;
        members
            .entry(index)
            .or_default()
            .insert(part.to_owned(), value);
    }
    if members.is_empty() {
        // An SDK sends an empty list as the bare parameter; AWS answers it
        // with `EmptyBatchRequest` and an absent one with `ValidationError`
        // (probe A7).
        if fields_have_empty_list {
            return Err(PubsubError::validation(
                PubsubValidationKind::EmptyBatchRequest,
            ));
        }
        return Err(PubsubError::validation_with_detail(
            PubsubValidationKind::MissingBatchMember,
            "publishBatchRequestEntries",
        ));
    }
    if members.len() > MAX_BATCH_ENTRIES {
        return Err(PubsubError::validation(
            PubsubValidationKind::TooManyEntriesInBatchRequest,
        ));
    }
    let mut total = 0_usize;
    let mut entries: Vec<PublishBatchEntry> = Vec::with_capacity(members.len());
    for (position, mut member) in members.into_values().enumerate() {
        let id = member.remove("Id").unwrap_or_default();
        if id.len() > MAX_BATCH_ENTRY_ID_LENGTH {
            return Err(PubsubError::validation_with_detail(
                PubsubValidationKind::BatchEntryIdTooLong,
                &id,
            ));
        }
        if id.is_empty()
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(PubsubError::validation_with_detail(
                PubsubValidationKind::BatchEntryIdCharacter,
                &id,
            ));
        }
        if entries.iter().any(|entry| entry.id == id) {
            return Err(PubsubError::validation(
                PubsubValidationKind::BatchEntryIdsNotDistinct,
            ));
        }
        let Some(message) = member.remove("Message") else {
            return Err(PubsubError::validation_with_detail(
                PubsubValidationKind::MissingBatchMember,
                format!("publishBatchRequestEntries.{}.member.message", position + 1),
            ));
        };
        let subject = member.remove("Subject");
        let message_structure = member.remove("MessageStructure");
        let message_group_id = member.remove("MessageGroupId");
        let message_deduplication_id = member.remove("MessageDeduplicationId");
        let message_attributes = decode_message_attributes(member)?;
        // Body plus name, data type and value of each attribute; a binary
        // value counts its decoded bytes (review D10; AWS counting not
        // probed).
        let entry = PublishBatchEntry {
            message_group_id,
            message_deduplication_id,
            id,
            request: PublishRequest {
                message_group_id: None,
                topic_arn: topic_arn.clone(),
                message,
                subject,
                message_attributes,
            },
            message_structure,
        };
        total += entry.request.payload_bytes();
        entries.push(entry);
    }
    if total > pubsub_provider::SNS_MAX_MESSAGE_SIZE_BYTES {
        return Err(PubsubError::validation(
            PubsubValidationKind::BatchRequestTooLong,
        ));
    }
    Ok(entries)
}

fn write_query_attributes(xml: &mut QueryXml<false>, attributes: &HashMap<String, String>) {
    let mut attributes = attributes.iter().collect::<Vec<_>>();
    attributes.sort_by(|left, right| left.0.cmp(right.0));
    xml.open("Attributes");
    for (key, value) in attributes {
        xml.open("entry");
        xml.element("key", key);
        xml.element("value", value);
        xml.close("entry");
    }
    xml.close("Attributes");
}

pub fn render_query_api_error(error: &HttpApiError, request_id: &str) -> String {
    let mut xml = QueryXml::<false>::new("");
    xml.open_with_namespace("ErrorResponse", PUBSUB_QUERY_XMLNS);
    xml.open("Error");
    xml.element("Type", "Sender");
    xml.element("Code", &error.error_type);
    xml.element("Message", &error.message);
    xml.close("Error");
    xml.element("RequestId", request_id);
    xml.close("ErrorResponse");
    xml.into_string()
}

fn required(fields: &mut BTreeMap<String, String>, name: &str) -> PubsubResult<String> {
    fields.remove(name).ok_or_else(|| {
        PubsubError::validation_with_detail(PubsubValidationKind::UnsupportedAttribute, name)
    })
}

fn decode_named_attribute(
    fields: &mut BTreeMap<String, String>,
) -> PubsubResult<HashMap<String, String>> {
    Ok(HashMap::from([(
        required(fields, "AttributeName")?,
        fields.remove("AttributeValue").unwrap_or_default(),
    )]))
}

fn decode_entry_map(fields: BTreeMap<String, String>, prefix: &str) -> HashMap<String, String> {
    let mut pairs: BTreeMap<usize, (Option<String>, Option<String>)> = BTreeMap::new();
    let key_prefix = format!("{prefix}.entry.");
    for (field, value) in fields {
        let Some(rest) = field.strip_prefix(&key_prefix) else {
            continue;
        };
        let Some((index, part)) = rest.split_once('.') else {
            continue;
        };
        let Ok(index) = index.parse::<usize>() else {
            continue;
        };
        let pair = pairs.entry(index).or_default();
        match part {
            "key" => pair.0 = Some(value),
            "value" => pair.1 = Some(value),
            _ => {}
        }
    }
    pairs
        .into_values()
        .filter_map(|(key, value)| Some((key?, value?)))
        .collect()
}

/// `Tags.member.N.Key` and `Tags.member.N.Value`. A tag without a key is
/// invalid.
fn decode_tags(fields: &BTreeMap<String, String>) -> PubsubResult<BTreeMap<String, String>> {
    let mut entries = BTreeMap::<usize, (Option<String>, Option<String>)>::new();
    for (field, value) in fields {
        let Some((index, part)) = field
            .strip_prefix("Tags.member.")
            .and_then(|rest| rest.split_once('.'))
        else {
            continue;
        };
        let Ok(index) = index.parse::<usize>() else {
            continue;
        };
        let entry = entries.entry(index).or_default();
        match part {
            "Key" => {
                // Query list-member constraints retain the submitted position
                // before the map is built.
                if value.chars().count() > 128 {
                    return Err(PubsubError::validation_with_detail(
                        PubsubValidationKind::TagMemberConstraint,
                        format!(
                            "1 validation error detected: Value '{value}' at \
                             'tags.{index}.member.key' failed to satisfy constraint: Member must \
                             have length less than or equal to 128"
                        ),
                    ));
                }
                entry.0 = Some(value.clone());
            }
            "Value" => entry.1 = Some(value.clone()),
            _ => {}
        }
    }
    entries
        .into_values()
        .map(|(key, value)| {
            let key = key.ok_or_else(|| {
                PubsubError::validation_with_detail(
                    PubsubValidationKind::InvalidAttributeValue,
                    "Tags Reason: Tag key is invalid",
                )
            })?;
            Ok((key, value.unwrap_or_default()))
        })
        .collect()
}

/// `{prefix}N` members in index order.
fn decode_members(fields: &BTreeMap<String, String>, prefix: &str) -> Vec<String> {
    let mut members = fields
        .iter()
        .filter_map(|(field, value)| {
            let index = field.strip_prefix(prefix)?.parse::<usize>().ok()?;
            Some((index, value.clone()))
        })
        .collect::<Vec<_>>();
    members.sort_by_key(|(index, _)| *index);
    members.into_iter().map(|(_, value)| value).collect()
}

#[derive(Default)]
struct MessageAttributeFields {
    name: Option<String>,
    data_type: Option<String>,
    string_value: Option<String>,
    binary_value: Option<String>,
}

impl MessageAttributeFields {
    fn decode(self) -> PubsubResult<(String, pubsub_provider::MessageAttribute)> {
        let invalid = || PubsubError::validation(PubsubValidationKind::InvalidMessageAttribute);
        let name = self.name.ok_or_else(invalid)?;
        let data_type = self.data_type.ok_or_else(invalid)?;
        let rule = |text: String| {
            PubsubError::validation_with_detail(PubsubValidationKind::MessageAttributeRule, text)
        };
        let (field, wrong, own) = match data_type.split('.').next().unwrap_or_default() {
            "Binary" => ("Binary", self.string_value, self.binary_value),
            "String" | "String.Array" | "Number" => {
                ("String", self.binary_value, self.string_value)
            }
            _ => {
                return Err(PubsubError::validation_with_detail(
                    PubsubValidationKind::InvalidMessageAttributeType,
                    name,
                ));
            }
        };
        let value = match (own, wrong) {
            (Some(value), None) if !value.is_empty() => value,
            (Some(_) | None, None) => {
                return Err(rule(format!(
                    "The message attribute '{name}' must contain non-empty message attribute \
                     value for message attribute type '{data_type}'."
                )));
            }
            (_, Some(_)) => {
                return Err(rule(format!(
                    "The message attribute '{name}' with type '{data_type}' must use field \
                     '{field}'."
                )));
            }
        };
        let attribute = pubsub_provider::MessageAttribute::try_from_wire(&data_type, value)
            .map_err(|error| error.for_message_attribute(&name))?;
        Ok((name, attribute))
    }
}

fn decode_message_attributes(
    fields: BTreeMap<String, String>,
) -> PubsubResult<HashMap<String, pubsub_provider::MessageAttribute>> {
    let invalid = || PubsubError::validation(PubsubValidationKind::InvalidMessageAttribute);
    let mut entries = BTreeMap::<usize, MessageAttributeFields>::new();
    for (field, value) in fields {
        let Some(rest) = field.strip_prefix("MessageAttributes.entry.") else {
            continue;
        };
        let (index, part) = rest.split_once('.').ok_or_else(invalid)?;
        let index = index.parse::<usize>().map_err(|_| invalid())?;
        let entry = entries.entry(index).or_default();
        match part {
            "Name" => entry.name = Some(value),
            "Value.DataType" => entry.data_type = Some(value),
            "Value.StringValue" => entry.string_value = Some(value),
            "Value.BinaryValue" => entry.binary_value = Some(value),
            _ => return Err(invalid()),
        }
    }
    let mut attributes = HashMap::new();
    for entry in entries.into_values() {
        let (name, value) = entry.decode()?;
        if attributes.insert(name, value).is_some() {
            return Err(invalid());
        }
    }
    Ok(attributes)
}
