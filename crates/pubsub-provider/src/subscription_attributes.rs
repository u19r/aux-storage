//! One attribute rule for `Subscribe` and `SetSubscriptionAttributes`
//! (W3 design, sections 3.6 and 8.3, with the AWS results of section 14).
//! Every supported attribute is validated and stored; any other name is
//! rejected. Nothing is accepted and dropped.

use std::collections::HashMap;

use queue_provider::QueueArn;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use storage_types::MessagingIdentity;

use crate::{
    FilterPolicy, FilterPolicyScope, PubsubError, PubsubResult, PubsubValidationKind, Subscription,
};

/// A subscription dead-letter queue. A target that does not exist is
/// accepted; the failure is seen at the move (AWS, section 14).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscriptionRedrivePolicy {
    pub target: QueueArn,
}

impl SubscriptionRedrivePolicy {
    fn parse(raw: &str, identity: &MessagingIdentity) -> PubsubResult<Self> {
        if raw.is_empty() {
            return Err(invalid("RedrivePolicy: missing required value"));
        }
        let Ok(Value::Object(fields)) = serde_json::from_str::<Value>(raw) else {
            return Err(invalid("RedrivePolicy: failed to parse JSON."));
        };
        if fields.is_empty() {
            return Err(invalid(
                "RedrivePolicy: Missing deadLetterTargetArn attribute",
            ));
        }
        if let Some(field) = fields.keys().find(|field| *field != "deadLetterTargetArn") {
            return Err(invalid(&format!(
                "RedrivePolicy: invalid JSON. Attribute {field} is unknown."
            )));
        }
        let target = fields
            .get("deadLetterTargetArn")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("RedrivePolicy: deadLetterTargetArn is an invalid arn"))?;
        let target = queue_provider::QueueArn::parse(target, identity).map_err(|_| {
            // A well-formed ARN of another service is not an `invalid arn`
            // (suite script
            // `subscription_redrive_policy_non_sqs_target_rejected`).
            let others = target.split(':').collect::<Vec<_>>();
            if others.len() >= 6 && others[0] == "arn" && others[2] != "sqs" {
                invalid("RedrivePolicy: deadLetterTargetArn must be a SQS queue")
            } else {
                invalid("RedrivePolicy: deadLetterTargetArn is an invalid arn")
            }
        })?;
        if !target.is_in_region(identity) {
            return Err(invalid(
                "RedrivePolicy: deadLetterTargetArn must be in the same region as the subscription",
            ));
        }
        Ok(Self { target })
    }
}

impl std::fmt::Display for SubscriptionRedrivePolicy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{{\"deadLetterTargetArn\":{}}}",
            Value::String(self.target.to_string())
        )
    }
}

/// The validated changes of one request. `None` leaves a value unchanged.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubscriptionAttributes {
    raw_message_delivery: Option<bool>,
    filter_policy: Option<Option<ParsedFilterPolicy>>,
    filter_policy_scope: Option<FilterPolicyScope>,
    redrive_policy: Option<SubscriptionRedrivePolicy>,
    delivery_policy: Option<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedFilterPolicy {
    raw: String,
    policy: FilterPolicy,
}

impl SubscriptionAttributes {
    pub fn parse(
        attributes: &HashMap<String, String>,
        identity: &MessagingIdentity,
    ) -> PubsubResult<Self> {
        let mut parsed = Self::default();
        for (name, value) in attributes {
            match name.as_str() {
                "RawMessageDelivery" => {
                    parsed.raw_message_delivery = Some(parse_bool(name, value)?);
                }
                "FilterPolicy" => {
                    let policy = if value.is_empty()
                        || crate::topic_membership::empty_filter_policy(value)
                    {
                        None
                    } else {
                        Some(ParsedFilterPolicy {
                            raw: value.clone(),
                            policy: FilterPolicy::parse(value)?,
                        })
                    };
                    parsed.filter_policy = Some(policy);
                }
                "FilterPolicyScope" => parsed.filter_policy_scope = Some(value.parse()?),
                "RedrivePolicy" => {
                    parsed.redrive_policy =
                        Some(SubscriptionRedrivePolicy::parse(value, identity)?);
                }
                "DeliveryPolicy" => parsed.delivery_policy = Some(parse_delivery_policy(value)?),
                _ => {
                    return Err(PubsubError::validation_with_detail(
                        PubsubValidationKind::UnsupportedAttribute,
                        name,
                    ));
                }
            }
        }
        Ok(parsed)
    }

    /// The attributes of a `Subscribe` request: AWS names them as
    /// `Attributes Reason: ...` there, and `Invalid parameter: <name>: ...`
    /// on `SetSubscriptionAttributes` (suite scripts
    /// `subscribe_with_an_unknown_attribute_rejected_and_creates_nothing`
    /// and `filter_policy_operator_vocabulary_round_trip`).
    pub fn parse_for_subscribe(
        attributes: &HashMap<String, String>,
        identity: &MessagingIdentity,
    ) -> PubsubResult<Self> {
        Self::parse(attributes, identity).map_err(PubsubError::for_attributes_parameter)
    }

    pub(crate) fn apply_for_subscribe(self, subscription: &mut Subscription) -> PubsubResult<()> {
        self.apply(subscription)
            .map_err(PubsubError::for_attributes_parameter)
    }

    pub fn apply(self, subscription: &mut Subscription) -> PubsubResult<()> {
        let scope = self
            .filter_policy_scope
            .unwrap_or(subscription.filter_policy_scope);
        if let Some(Some(policy)) = &self.filter_policy {
            policy.policy.validate_scope(scope)?;
        } else if self.filter_policy.is_none() && self.filter_policy_scope.is_some() {
            // A scope change alters the complexity rule of the stored policy.
            if let Some(raw) = &subscription.filter_policy {
                FilterPolicy::from_stored(raw)?
                    .validate_scope_change(subscription.filter_policy_scope, scope)?;
            }
        }
        if let Some(raw) = self.raw_message_delivery {
            subscription.raw_message_delivery = raw;
        }
        if let Some(policy) = self.filter_policy {
            subscription.filter_policy = policy.map(|policy| policy.raw);
        }
        if let Some(scope) = self.filter_policy_scope {
            subscription.filter_policy_scope = scope;
        }
        if let Some(policy) = self.redrive_policy {
            subscription.redrive_policy = Some(policy);
        }
        if let Some(policy) = self.delivery_policy {
            subscription.delivery_policy = policy;
        }
        Ok(())
    }
}

impl Subscription {
    /// The values that `GetSubscriptionAttributes` returns for the stored
    /// attributes. `FilterPolicyScope` appears only with a `FilterPolicy`.
    pub(crate) fn stored_attributes(&self) -> Vec<(&'static str, String)> {
        let mut attributes = vec![("RawMessageDelivery", self.raw_message_delivery.to_string())];
        if let Some(policy) = &self.filter_policy {
            attributes.push(("FilterPolicy", policy.clone()));
            attributes.push(("FilterPolicyScope", self.filter_policy_scope.to_string()));
        }
        if let Some(policy) = &self.redrive_policy {
            attributes.push(("RedrivePolicy", policy.to_string()));
        }
        if let Some(policy) = &self.delivery_policy {
            attributes.push(("DeliveryPolicy", policy.clone()));
        }
        attributes
    }

    /// Whether a repeated `Subscribe` (`requested`) agrees with this stored
    /// subscription of the same identity. Omitted RawMessageDelivery is not
    /// compared; an explicitly submitted false must agree with stored state
    /// (suite script `subscribe_same_endpoint_is_idempotent`).
    #[must_use]
    pub fn has_same_attributes(
        &self,
        requested: &Self,
        requested_raw_message_delivery: Option<bool>,
    ) -> bool {
        // Policies compare as JSON values, so whitespace and key order do
        // not make a repeated `Subscribe` fail (review C6).
        let normal = |subscription: &Self| {
            subscription
                .stored_attributes()
                .into_iter()
                .map(|(name, value)| {
                    let value =
                        serde_json::from_str::<Value>(&value).unwrap_or(Value::String(value));
                    (name, value)
                })
                .collect::<Vec<_>>()
        };
        let stored = normal(self);
        normal(requested)
            .into_iter()
            .filter(|(name, _)| {
                !(*name == "RawMessageDelivery" && requested_raw_message_delivery.is_none())
            })
            .all(|attribute| stored.contains(&attribute))
    }

    pub(crate) fn accepts(&self, policy: &FilterPolicy, request: &crate::PublishRequest) -> bool {
        match self.filter_policy_scope {
            FilterPolicyScope::MessageAttributes => {
                policy.matches_attributes(&request.message_attributes)
            }
            FilterPolicyScope::MessageBody => policy.matches_body(&request.message),
        }
    }
}

fn parse_bool(name: &str, value: &str) -> PubsubResult<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(&format!(
            "{name}: Invalid value [{value}]. Must be true or false."
        ))),
    }
}

/// AWS accepts and validates `DeliveryPolicy` on a subscription; `{}` is
/// valid. Effective HTTP settings are resolved against the protected topic.
fn parse_delivery_policy(raw: &str) -> PubsubResult<Option<String>> {
    if raw.is_empty() {
        return Ok(None);
    }
    let value: Value =
        serde_json::from_str(raw).map_err(|_| invalid("DeliveryPolicy: failed to parse JSON."))?;
    let fields = value
        .as_object()
        .ok_or_else(|| invalid("DeliveryPolicy: failed to parse JSON."))?;
    for (section, content) in fields {
        let numeric = match section.as_str() {
            "healthyRetryPolicy" | "sicklyRetryPolicy" => &[
                "minDelayTarget",
                "maxDelayTarget",
                "numRetries",
                "numMaxDelayRetries",
                "numNoDelayRetries",
                "numMinDelayRetries",
            ][..],
            "throttlePolicy" => &["maxReceivesPerSecond"][..],
            "requestPolicy" => &["headerContentType"][..],
            "guaranteed" if content.is_boolean() => continue,
            _ => {
                return Err(invalid(&format!(
                    "DeliveryPolicy: Unrecognized section {section}"
                )));
            }
        };
        let Value::Object(entries) = content else {
            return Err(invalid(&format!(
                "DeliveryPolicy: {section} must be an object"
            )));
        };
        for (key, entry) in entries {
            let is_valid = match key.as_str() {
                "backoffFunction" => matches!(
                    entry.as_str(),
                    Some("linear" | "arithmetic" | "geometric" | "exponential")
                ),
                "headerContentType" => entry.is_string(),
                known if numeric.contains(&known) => entry.as_u64().is_some(),
                _ => false,
            };
            if !is_valid {
                return Err(invalid(&format!(
                    "DeliveryPolicy: Invalid value for {section}.{key}"
                )));
            }
            // SQS stores this policy without resolving HTTP retry timing.
            // Check its independent bound here; inherited HTTP phase totals
            // are still checked when the protected topic policy is resolved.
            if section == "healthyRetryPolicy"
                && key == "numRetries"
                && entry.as_u64().is_some_and(|retries| retries > 100)
            {
                return Err(invalid(
                    "DeliveryPolicy: healthyRetryPolicy.numRetries must be less than or equal to \
                     100",
                ));
            }
        }
    }
    crate::HttpDeliveryPolicy::parse_value(&value)?;
    // `{}` stays as sent: a recorded read-back of it is not known.
    if fields.is_empty() {
        return Ok(Some(raw.to_owned()));
    }
    Ok(Some(normalize_delivery_policy(fields).to_string()))
}

/// The stored form of AWS (suite script
/// `subscription_delivery_policy_reads_back_normalized_on_an_sqs_subscription`):
/// every section and field present, unset ones `null`, `guaranteed` false.
fn normalize_delivery_policy(fields: &serde_json::Map<String, Value>) -> Value {
    const RETRY: [&str; 7] = [
        "minDelayTarget",
        "maxDelayTarget",
        "numRetries",
        "numMaxDelayRetries",
        "numNoDelayRetries",
        "numMinDelayRetries",
        "backoffFunction",
    ];
    let sections: [(&str, &[&str]); 4] = [
        ("healthyRetryPolicy", &RETRY),
        ("sicklyRetryPolicy", &RETRY),
        ("throttlePolicy", &["maxReceivesPerSecond"]),
        ("requestPolicy", &["headerContentType"]),
    ];
    let mut normalized = serde_json::Map::new();
    for (section, keys) in sections {
        let value = match fields.get(section) {
            Some(Value::Object(entries)) => Value::Object(
                keys.iter()
                    .map(|key| {
                        (
                            (*key).to_owned(),
                            entries.get(*key).cloned().unwrap_or(Value::Null),
                        )
                    })
                    .collect(),
            ),
            _ => Value::Null,
        };
        normalized.insert(section.to_owned(), value);
    }
    let guaranteed = fields.get("guaranteed").and_then(Value::as_bool);
    normalized.insert(
        "guaranteed".to_owned(),
        Value::Bool(guaranteed.unwrap_or(false)),
    );
    Value::Object(normalized)
}

fn invalid(detail: &str) -> PubsubError {
    PubsubError::validation_with_detail(PubsubValidationKind::InvalidAttributeValue, detail)
}
