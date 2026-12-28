//! One attribute rule for `CreateTopic` and `SetTopicAttributes`, and topic
//! tags (W3 design, section 8.3, with orchestrator decision O8: tags are
//! accepted and stored).

use std::collections::{BTreeMap, HashMap};

use queue_provider::{TagRuleViolation, apply_tag_change};
use storage_types::{MessagingIdentity, TimestampMillis};

use crate::{
    CreateTopicRequest, PubsubError, PubsubResult, PubsubValidationKind, Topic, TopicArn,
    constants::DISPLAY_NAME_MAX_CHARS,
};

impl Topic {
    /// Topic names, display text, delivery policy, size limit and tags are
    /// checked before the topic is persisted. Only standard topics are
    /// supported.
    pub fn try_new(
        request: CreateTopicRequest,
        identity: &MessagingIdentity,
    ) -> PubsubResult<Self> {
        let mut display_name = None;
        let mut http_delivery_policy = None;
        let mut maximum_message_size = None;
        for (name, value) in &request.attributes {
            match name.as_str() {
                "DisplayName" => {
                    check_display_name(value).map_err(PubsubError::for_attributes_parameter)?;
                    display_name = Some(value.clone());
                }
                "MaximumMessageSize" => {
                    maximum_message_size = Some(
                        parse_maximum_message_size(value)
                            .map_err(PubsubError::for_attributes_parameter)?,
                    )
                }
                "DeliveryPolicy" => {
                    http_delivery_policy = Some(
                        crate::TopicHttpDeliveryPolicy::parse(value)
                            .map_err(PubsubError::for_attributes_parameter)?,
                    )
                }
                "FifoTopic" if value.eq_ignore_ascii_case("false") => {}
                _ => return Err(unsupported(name).for_attributes_parameter()),
            }
        }
        let mut tags = BTreeMap::new();
        apply_tag_change(&mut tags, request.tags, &[]).map_err(tag_error)?;
        Ok(Self {
            topic_arn: TopicArn::compose(
                &identity.partition,
                &identity.region,
                &identity.account_id,
                &request.name,
            ),
            name: request.name,
            display_name,
            http_delivery_policy,
            maximum_message_size,
            tags,
            created_at: TimestampMillis::now(),
        })
    }

    /// Validate the supported topic settings before opening their catalog
    /// attempt.
    pub fn validate_attribute_update(attributes: &HashMap<String, String>) -> PubsubResult<()> {
        for (name, value) in attributes {
            match name.as_str() {
                "DisplayName" => check_display_name(value)?,
                "DeliveryPolicy" => {
                    crate::TopicHttpDeliveryPolicy::parse(value)?;
                }
                "MaximumMessageSize" => {
                    parse_maximum_message_size(value)?;
                }
                _ => return Err(unsupported(name)),
            }
        }
        Ok(())
    }

    /// The account of the topic ARN; it is the `Owner` attribute.
    #[must_use]
    pub fn owner(&self) -> &str {
        account_of(self.topic_arn.as_str())
    }

    /// `TagResource`: add or replace tags; at most 50 in total.
    pub fn tag(&mut self, tags: BTreeMap<String, String>) -> PubsubResult<()> {
        apply_tag_change(&mut self.tags, tags, &[]).map_err(tag_error)
    }

    /// `UntagResource`: an unknown key is not an error.
    pub fn untag(&mut self, keys: &[String]) {
        // Removing keys cannot break the rule.
        let _ = apply_tag_change(&mut self.tags, BTreeMap::new(), keys);
    }
}

/// The account segment of an SNS ARN
/// (`arn:{partition}:sns:{region}:{account}:...`).
pub(crate) fn account_of(arn: &str) -> &str {
    arn.split(':').nth(4).unwrap_or_default()
}

/// A `DisplayName` holds at most 100 characters (suite script
/// `display_name_over_100_characters_rejected`).
fn check_display_name(value: &str) -> PubsubResult<()> {
    if value.chars().count() > DISPLAY_NAME_MAX_CHARS {
        return Err(PubsubError::validation_with_detail(
            PubsubValidationKind::InvalidAttributeValue,
            "DisplayName",
        ));
    }
    Ok(())
}

fn unsupported(name: &str) -> PubsubError {
    PubsubError::validation_with_detail(PubsubValidationKind::UnsupportedAttribute, name)
}

/// The SNS text of each tag rule violation.
fn tag_error(violation: TagRuleViolation) -> PubsubError {
    let detail = match violation {
        TagRuleViolation::TooMany => {
            return PubsubError::validation(PubsubValidationKind::TagLimitExceeded);
        }
        TagRuleViolation::InvalidKey => "Tag key is invalid",
        TagRuleViolation::ReservedPrefix => {
            "Caller is an end user and not allowed to mutate system tags"
        }
        TagRuleViolation::InvalidValue => "Tag value is invalid",
    };
    PubsubError::validation_with_detail(
        PubsubValidationKind::InvalidAttributeValue,
        format!("Tags Reason: {detail}"),
    )
}

pub(crate) fn parse_maximum_message_size(raw: &str) -> PubsubResult<usize> {
    raw.parse::<usize>()
        .ok()
        .filter(|value| (1024..=crate::constants::SNS_MAX_MESSAGE_SIZE_BYTES).contains(value))
        .ok_or_else(|| {
            PubsubError::validation_with_detail(
                PubsubValidationKind::InvalidAttributeValue,
                format!(
                    "MaximumMessageSize: {raw} is not an integer between 1024 and 1048576 bytes"
                ),
            )
        })
}

impl Topic {
    pub fn maximum_message_size(&self) -> usize {
        self.maximum_message_size
            .unwrap_or(crate::constants::SNS_DEFAULT_MAX_MESSAGE_SIZE_BYTES)
    }
}
