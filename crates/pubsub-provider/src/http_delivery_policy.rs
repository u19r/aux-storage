//! Configured HTTP policies and the effective policy captured at publish time.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use storage_types::TimestampMillis;

use crate::{PubsubError, PubsubResult, PubsubValidationKind};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HttpRetryPolicy {
    #[serde(default = "default_delay")]
    pub min_delay_target: u32,
    #[serde(default = "default_delay")]
    pub max_delay_target: u32,
    #[serde(default = "default_retries")]
    pub num_retries: u32,
    #[serde(default)]
    pub num_no_delay_retries: u32,
    #[serde(default)]
    pub num_min_delay_retries: u32,
    #[serde(default)]
    pub num_max_delay_retries: u32,
    #[serde(default)]
    pub backoff_function: HttpBackoffFunction,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HttpBackoffFunction {
    #[default]
    Linear,
    Arithmetic,
    Geometric,
    Exponential,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpDeliveryPolicy {
    pub retry: Option<HttpRetryPolicy>,
    pub max_receives_per_second: Option<u32>,
    pub content_type: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicHttpDeliveryPolicy {
    pub defaults: HttpDeliveryPolicy,
    pub disable_subscription_overrides: bool,
    pub configured: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpDeliveryWindow {
    pub started_at: Option<TimestampMillis>,
    pub deliveries: u32,
}

impl HttpDeliveryWindow {
    pub(crate) fn is_expired(&self, now: TimestampMillis) -> bool {
        self.started_at
            .is_none_or(|started| crate::after(started, Duration::from_secs(1)) <= now)
    }
}

pub struct HttpDeliveryWindowPage {
    pub rows: Vec<(crate::SubscriptionArn, HttpDeliveryWindow)>,
    pub more: bool,
}

pub struct HttpDeliveryWindowChange {
    pub subscription_arn: crate::SubscriptionArn,
    pub previous: Option<HttpDeliveryWindow>,
    pub current: HttpDeliveryWindow,
}

impl HttpRetryPolicy {
    pub fn validate(&self) -> PubsubResult<()> {
        let phases = self
            .num_no_delay_retries
            .checked_add(self.num_min_delay_retries)
            .and_then(|value| value.checked_add(self.num_max_delay_retries));
        if self.min_delay_target == 0
            || self.min_delay_target > self.max_delay_target
            || self.max_delay_target > 3600
            || self.num_retries > 100
            || phases.is_none_or(|phases| phases > self.num_retries)
        {
            return Err(invalid("invalid retry limits or phase counts"));
        }
        let total: u64 = (1..=self.num_retries)
            .map(|retry| self.delay_seconds(retry))
            .sum();
        if total > 3600 {
            return Err(invalid("total retry time exceeds 3600 seconds"));
        }
        Ok(())
    }

    pub fn next_delay(&self, retry: u32, jitter: u32) -> Option<Duration> {
        if retry > self.num_retries {
            return None;
        }
        let full = Duration::from_secs(self.delay_seconds(retry));
        let half = full / 2;
        let spread = u64::try_from((full - half).as_millis()).unwrap_or(u64::MAX);
        Some(half + Duration::from_millis(u64::from(jitter) % spread.saturating_add(1)))
    }

    fn delay_seconds(&self, retry: u32) -> u64 {
        if retry <= self.num_no_delay_retries {
            return 0;
        }
        let retry = retry - self.num_no_delay_retries;
        if retry <= self.num_min_delay_retries {
            return u64::from(self.min_delay_target);
        }
        let backoff_count = self
            .num_retries
            .saturating_sub(self.num_no_delay_retries)
            .saturating_sub(self.num_min_delay_retries)
            .saturating_sub(self.num_max_delay_retries);
        let step = retry - self.num_min_delay_retries;
        if step > backoff_count {
            return u64::from(self.max_delay_target);
        }
        let min = f64::from(self.min_delay_target);
        let max = f64::from(self.max_delay_target);
        if backoff_count <= 1 {
            return u64::from(self.min_delay_target);
        }
        let fraction = f64::from(step - 1) / f64::from(backoff_count - 1);
        // AWS specifies each family's endpoints and illustrates intermediate
        // delays, but does not publish exact interpolation formulas. These
        // intermediate timings still need capture-based parity verification.
        let value = match self.backoff_function {
            HttpBackoffFunction::Linear => min + (max - min) * fraction,
            HttpBackoffFunction::Arithmetic => {
                let step = f64::from(step - 1);
                let last = f64::from(backoff_count - 1);
                min + (max - min) * step * (step + 1.0) / (last * (last + 1.0))
            }
            HttpBackoffFunction::Geometric => min * (max / min).powf(fraction),
            HttpBackoffFunction::Exponential => {
                min + (max - min) * (2_f64.powf(f64::from(step - 1)) - 1.0)
                    / (2_f64.powf(f64::from(backoff_count - 1)) - 1.0)
            }
        };
        value.round() as u64
    }

    fn apply_overrides(mut self, value: &Value) -> PubsubResult<Self> {
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("invalid healthy retry policy"))?;
        // Stored policies use null for omitted fields, which keep inherited
        // values.
        for (name, value) in fields.iter().filter(|(_, value)| !value.is_null()) {
            let field = match name.as_str() {
                "minDelayTarget" => &mut self.min_delay_target,
                "maxDelayTarget" => &mut self.max_delay_target,
                "numRetries" => &mut self.num_retries,
                "numNoDelayRetries" => &mut self.num_no_delay_retries,
                "numMinDelayRetries" => &mut self.num_min_delay_retries,
                "numMaxDelayRetries" => &mut self.num_max_delay_retries,
                "backoffFunction" => {
                    self.backoff_function = HttpBackoffFunction::deserialize(value)
                        .map_err(|_| invalid("invalid healthy retry policy"))?;
                    continue;
                }
                _ => return Err(invalid("invalid healthy retry policy")),
            };
            *field = value
                .as_u64()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| invalid("invalid healthy retry policy"))?;
        }
        Ok(self)
    }
}

impl HttpDeliveryPolicy {
    pub fn parse(raw: &str) -> PubsubResult<Self> {
        let value: Value =
            serde_json::from_str(raw).map_err(|_| invalid("failed to parse JSON"))?;
        Self::parse_value(&value)
    }

    pub(crate) fn parse_value(value: &Value) -> PubsubResult<Self> {
        Self::default().apply_sections(value, false)
    }

    fn apply_sections(mut self, value: &Value, is_topic: bool) -> PubsubResult<Self> {
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("policy must be an object"))?;
        let prefix = if is_topic { "default" } else { "" };
        let retry_name = if is_topic {
            "defaultHealthyRetryPolicy"
        } else {
            "healthyRetryPolicy"
        };
        let throttle_name = if is_topic {
            "defaultThrottlePolicy"
        } else {
            "throttlePolicy"
        };
        let request_name = if is_topic {
            "defaultRequestPolicy"
        } else {
            "requestPolicy"
        };
        if let Some(value) = fields.get(retry_name).filter(|value| !value.is_null()) {
            self.retry = Some(self.retry.unwrap_or_default().apply_overrides(value)?);
        }
        if let Some(value) = fields.get(throttle_name).filter(|value| !value.is_null()) {
            let fields = value
                .as_object()
                .ok_or_else(|| invalid("throttle policy must be an object"))?;
            if fields.keys().any(|name| name != "maxReceivesPerSecond") {
                return Err(invalid("unknown throttle policy field"));
            }
            let rate = value
                .get("maxReceivesPerSecond")
                .filter(|value| !value.is_null());
            if let Some(rate) = rate {
                let rate = rate
                    .as_u64()
                    .and_then(|rate| u32::try_from(rate).ok())
                    .filter(|rate| *rate > 0)
                    .ok_or_else(|| invalid("maxReceivesPerSecond must be a positive integer"))?;
                self.max_receives_per_second = Some(rate);
            }
        }
        if let Some(value) = fields.get(request_name).filter(|value| !value.is_null()) {
            let fields = value
                .as_object()
                .ok_or_else(|| invalid("request policy must be an object"))?;
            if fields.keys().any(|name| name != "headerContentType") {
                return Err(invalid("unknown request policy field"));
            }
            if let Some(value) = value
                .get("headerContentType")
                .filter(|value| !value.is_null())
            {
                let content_type = value
                    .as_str()
                    .ok_or_else(|| invalid("invalid headerContentType"))?;
                if !matches!(
                    content_type,
                    "text/css"
                        | "text/csv"
                        | "text/html"
                        | "text/plain"
                        | "text/xml"
                        | "application/atom+xml"
                        | "application/json"
                        | "application/octet-stream"
                        | "application/soap+xml"
                        | "application/x-www-form-urlencoded"
                        | "application/xhtml+xml"
                        | "application/xml"
                ) {
                    return Err(invalid("unsupported headerContentType"));
                }
                self.content_type = Some(content_type.to_owned());
            }
        }
        for name in fields.keys() {
            if ![
                retry_name,
                throttle_name,
                request_name,
                "sicklyRetryPolicy",
                "defaultSicklyRetryPolicy",
                "guaranteed",
                "disableSubscriptionOverrides",
            ]
            .contains(&name.as_str())
            {
                return Err(invalid(&format!("unknown {prefix}policy section {name}")));
            }
        }
        Ok(self)
    }

    pub fn effective(
        topic: Option<&TopicHttpDeliveryPolicy>,
        subscription: Option<&str>,
    ) -> PubsubResult<Self> {
        let mut effective = topic.map_or_else(Self::default, |policy| policy.defaults.clone());
        if !topic.is_some_and(|policy| policy.disable_subscription_overrides)
            && let Some(raw) = subscription
        {
            let value: Value =
                serde_json::from_str(raw).map_err(|_| invalid("failed to parse JSON"))?;
            effective = effective.apply_sections(&value, false)?;
        }
        if let Some(retry) = &effective.retry {
            retry.validate()?;
        }
        Ok(effective)
    }

    pub fn validate_raw_delivery(&self, is_raw: bool) -> PubsubResult<()> {
        if !is_raw
            && self.content_type.as_deref().is_some_and(|content_type| {
                !matches!(content_type, "text/plain" | "application/json")
            })
        {
            return Err(invalid("content type requires raw message delivery"));
        }
        Ok(())
    }

    pub fn attributes(&self) -> Value {
        json!({"healthyRetryPolicy": self.retry, "throttlePolicy": {"maxReceivesPerSecond": self.max_receives_per_second}, "requestPolicy": {"headerContentType": self.content_type}})
    }
}

impl TopicHttpDeliveryPolicy {
    pub(crate) fn effective_attributes(policy: Option<&Self>) -> Value {
        let defaults = policy
            .map(|policy| &policy.defaults)
            .cloned()
            .unwrap_or_default();
        json!({"http": {"defaultHealthyRetryPolicy": defaults.retry, "defaultThrottlePolicy": {"maxReceivesPerSecond": defaults.max_receives_per_second}, "defaultRequestPolicy": {"headerContentType": defaults.content_type}, "disableSubscriptionOverrides": policy.is_some_and(|policy| policy.disable_subscription_overrides)}})
    }

    pub fn parse(raw: &str) -> PubsubResult<Self> {
        let value: Value =
            serde_json::from_str(raw).map_err(|_| invalid("failed to parse JSON"))?;
        let fields = value
            .as_object()
            .ok_or_else(|| invalid("topic policy must be an object"))?;
        if fields.keys().any(|name| name != "http") {
            return Err(invalid("unsupported topic policy protocol"));
        }
        let http = fields
            .get("http")
            .ok_or_else(|| invalid("missing http policy"))?;
        let disable = http
            .get("disableSubscriptionOverrides")
            .map(|value| {
                value
                    .as_bool()
                    .ok_or_else(|| invalid("disableSubscriptionOverrides must be a boolean"))
            })
            .transpose()?
            .unwrap_or(false);
        let defaults = HttpDeliveryPolicy::default().apply_sections(http, true)?;
        if let Some(retry) = &defaults.retry {
            if retry.num_retries > 100 {
                return Err(invalid(
                    "http.defaultHealthyRetryPolicy.numRetries must be less than or equal to 100",
                ));
            }
            retry.validate()?;
        }
        defaults.validate_raw_delivery(false)?;
        Ok(Self {
            defaults,
            disable_subscription_overrides: disable,
            configured: value.to_string(),
        })
    }
}

fn default_delay() -> u32 {
    20
}
fn default_retries() -> u32 {
    3
}
fn invalid(detail: &str) -> PubsubError {
    PubsubError::validation_with_detail(
        PubsubValidationKind::InvalidAttributeValue,
        format!("DeliveryPolicy: {detail}"),
    )
}

impl Default for HttpRetryPolicy {
    fn default() -> Self {
        Self {
            min_delay_target: 20,
            max_delay_target: 20,
            num_retries: 3,
            num_no_delay_retries: 0,
            num_min_delay_retries: 0,
            num_max_delay_retries: 0,
            backoff_function: HttpBackoffFunction::Linear,
        }
    }
}
