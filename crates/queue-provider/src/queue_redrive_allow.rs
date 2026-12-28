//! Destination permission controls attachment and automatic redrive.

use std::{collections::HashMap, fmt, str::FromStr};

use http_error::HttpApiError;
use storage_types::{MessagingIdentity, StorageError, StorageResult};

use crate::{QueueArn, QueueResult};

pub(crate) const REDRIVE_ALLOW_ATTRIBUTE: &str = "RedriveAllowPolicy";

#[derive(Clone, PartialEq, Eq)]
pub struct RedriveAllowPolicy {
    permission: RedrivePermission,
}

#[derive(Clone, PartialEq, Eq)]
enum RedrivePermission {
    AllowAll,
    DenyAll,
    ByQueue(Vec<QueueArn>),
}

impl Default for RedriveAllowPolicy {
    fn default() -> Self {
        Self {
            permission: RedrivePermission::AllowAll,
        }
    }
}

impl RedriveAllowPolicy {
    pub(crate) fn of_attributes(attributes: &HashMap<String, String>) -> StorageResult<Self> {
        attributes.get(REDRIVE_ALLOW_ATTRIBUTE).map_or_else(
            || Ok(Self::default()),
            |value| {
                value
                    .parse()
                    .map_err(|_| StorageError::internal("stored redrive allow policy is invalid"))
            },
        )
    }

    pub(crate) fn allows(&self, source: &QueueArn) -> bool {
        match &self.permission {
            RedrivePermission::AllowAll => true,
            RedrivePermission::DenyAll => false,
            RedrivePermission::ByQueue(sources) => sources.contains(source),
        }
    }

    pub(crate) fn check_identity(&self, identity: &MessagingIdentity) -> Result<(), &'static str> {
        let RedrivePermission::ByQueue(sources) = &self.permission else {
            return Ok(());
        };
        for source in sources {
            if !source.is_owned_by(identity) {
                return Err("Source queues must be in the same account as the dead-letter queue.");
            }
            if !source.is_in_region(identity) {
                return Err("Source queues must be in the same region as the dead-letter queue.");
            }
        }
        Ok(())
    }
}

impl FromStr for RedriveAllowPolicy {
    type Err = HttpApiError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let Ok(serde_json::Value::Object(fields)) = serde_json::from_str(value) else {
            return Err(unsupported_format());
        };
        if fields
            .keys()
            .any(|name| !matches!(name.as_str(), "redrivePermission" | "sourceQueueArns"))
        {
            return Err(unsupported_format());
        }
        let named_permission = fields
            .get("redrivePermission")
            .and_then(serde_json::Value::as_str);
        if matches!(named_permission, Some("allowAll" | "denyAll"))
            && fields.contains_key("sourceQueueArns")
        {
            return Err(invalid_parameter(
                value,
                "Amazon SQS can't create the redrive allow policy. To specify one or more source \
                 queue ARNs, you must set redrivePermission to byQueue.",
            ));
        }
        let permission = match named_permission {
            Some("allowAll") if fields.len() == 1 => RedrivePermission::AllowAll,
            Some("denyAll") if fields.len() == 1 => RedrivePermission::DenyAll,
            Some("byQueue") => {
                let Some(sources) = fields
                    .get("sourceQueueArns")
                    .and_then(serde_json::Value::as_array)
                    .filter(|sources| !sources.is_empty())
                else {
                    return Err(invalid_parameter(
                        value,
                        "Amazon SQS can't create the redrive allow policy. When you specify the \
                         byQueue permission type, you must also specify one or more \
                         sourceQueueArns values.",
                    ));
                };
                if sources.len() > 10 {
                    return Err(invalid_parameter(
                        value,
                        "Amazon SQS can't create the redrive allow policy. The maximum number of \
                         source queue ARNs you can specify is 10.",
                    ));
                }
                let mut parsed = sources
                    .iter()
                    .map(|source| {
                        source
                            .as_str()
                            .ok_or_else(unsupported_format)?
                            .parse::<QueueArn>()
                            .map_err(|_| {
                                invalid_parameter(value, "Invalid value for sourceQueueArns.")
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                parsed.sort_by_key(ToString::to_string);
                parsed.dedup();
                RedrivePermission::ByQueue(parsed)
            }
            _ => return Err(unsupported_format()),
        };
        Ok(Self { permission })
    }
}

impl fmt::Display for RedriveAllowPolicy {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match &self.permission {
            RedrivePermission::AllowAll => serde_json::json!({"redrivePermission": "allowAll"}),
            RedrivePermission::DenyAll => serde_json::json!({"redrivePermission": "denyAll"}),
            RedrivePermission::ByQueue(sources) => {
                serde_json::json!({"redrivePermission": "byQueue", "sourceQueueArns": sources.iter().map(ToString::to_string).collect::<Vec<_>>()})
            }
        };
        write!(formatter, "{value}")
    }
}

pub(crate) fn normalize_redrive_allow_policy(
    attributes: &mut HashMap<String, String>,
) -> QueueResult<Option<RedriveAllowPolicy>> {
    let Some(value) = attributes.get_mut(REDRIVE_ALLOW_ATTRIBUTE) else {
        return Ok(None);
    };
    let policy: RedriveAllowPolicy = value
        .parse()
        .map_err(crate::request_validation::queue_validation_error)?;
    *value = policy.to_string();
    Ok(Some(policy))
}

fn invalid_parameter(value: &str, reason: &str) -> HttpApiError {
    HttpApiError::validation_error(format!(
        "Value {value} for parameter RedriveAllowPolicy is invalid. Reason: {reason}"
    ))
}

fn unsupported_format() -> HttpApiError {
    HttpApiError::aws_query_error(
        crate::constants::SQS_INVALID_ATTRIBUTE_VALUE_ERROR_TYPE,
        "Invalid value for the parameter RedriveAllowPolicy. Reason: Amazon SQS can't create the \
         redrive allow policy, as it’s in an unsupported format.",
        400,
    )
}
