//! SNS selects a protocol override from a JSON publication before transport
//! rendering.
use std::{collections::HashSet, fmt};

use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, MapAccess, Visitor},
};
use serde_json::value::RawValue;

use crate::{PubsubError, PubsubResult, PubsubValidationKind, SubscriptionProtocol};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageStructure {
    #[default]
    String,
    Json,
}

impl MessageStructure {
    pub fn parse(value: Option<&str>) -> PubsubResult<Self> {
        match value {
            None | Some("string") => Ok(Self::String),
            Some("json") => Ok(Self::Json),
            Some(_) => Err(PubsubError::validation_with_detail(
                PubsubValidationKind::UnsupportedAttribute,
                "MessageStructure",
            )),
        }
    }

    pub(crate) fn decode(self, message: &str) -> PubsubResult<Option<ProtocolBodies>> {
        if self == Self::String {
            return Ok(None);
        }
        let parsed: BodyFields = serde_json::from_str(message)
            .map_err(|_| invalid("JSON message body failed to parse"))?;
        Ok(Some(ProtocolBodies {
            default: parsed
                .default
                .ok_or_else(|| invalid("No default entry in JSON message body"))?,
            http: parsed.http,
            https: parsed.https,
            sqs: parsed.sqs,
        }))
    }
}

fn invalid(reason: &str) -> PubsubError {
    PubsubError::validation_with_detail(
        PubsubValidationKind::InvalidAttributeValue,
        format!("Message Structure - {reason}"),
    )
}

pub(crate) struct ProtocolBodies {
    default: String,
    http: Option<String>,
    https: Option<String>,
    sqs: Option<String>,
}

impl ProtocolBodies {
    pub(crate) fn select(&self, protocol: SubscriptionProtocol) -> &str {
        match protocol {
            SubscriptionProtocol::Queue => &self.sqs,
            SubscriptionProtocol::Http => &self.http,
            SubscriptionProtocol::Https => &self.https,
        }
        .as_deref()
        .unwrap_or(&self.default)
    }
}

#[derive(Default)]
struct BodyFields {
    default: Option<String>,
    http: Option<String>,
    https: Option<String>,
    sqs: Option<String>,
}

impl<'de> Deserialize<'de> for BodyFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> Visitor<'de> for Object {
            type Value = BodyFields;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a protocol message object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut seen = HashSet::new();
                let mut fields = BodyFields::default();
                while let Some(key) = map.next_key::<String>()? {
                    let is_default = key == "default";
                    let field = match key.as_str() {
                        "default" => Some(&mut fields.default),
                        "http" => Some(&mut fields.http),
                        "https" => Some(&mut fields.https),
                        "sqs" => Some(&mut fields.sqs),
                        _ => None,
                    };
                    if !seen.insert(key) {
                        return Err(A::Error::custom("duplicate protocol key"));
                    }
                    if let Some(field) = field {
                        let raw = map.next_value::<&RawValue>()?.get();
                        *field = match raw.as_bytes().first() {
                            Some(b'"') => {
                                Some(serde_json::from_str(raw).map_err(A::Error::custom)?)
                            }
                            Some(b'{' | b'[') => None,
                            _ if raw == "null" && !is_default => None,
                            _ => Some(raw.to_owned()),
                        };
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(fields)
            }
        }
        deserializer.deserialize_map(Object)
    }
}
