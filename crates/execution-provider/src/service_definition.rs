use std::time::Duration;

use crate::errors::InvalidName;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceKind {
    Stateless,
    Keyed,
    Workflow,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerAccess {
    Exclusive,
    Shared,
    WorkflowRun,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryLimitAction {
    Pause,
    Kill,
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RetryPolicy {
    pub initial_interval: Option<Duration>,
    pub max_interval: Option<Duration>,
    pub max_attempts: Option<u32>,
    pub exponentiation_factor: Option<f64>,
    pub on_max_attempts: Option<RetryLimitAction>,
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ServiceOptions {
    pub inactivity_timeout: Option<Duration>,
    pub abort_timeout: Option<Duration>,
    pub journal_retention: Option<Duration>,
    pub idempotency_retention: Option<Duration>,
    pub workflow_retention: Option<Duration>,
    pub lazy_state: Option<bool>,
    pub retry: Option<RetryPolicy>,
}
#[derive(Clone, PartialEq)]
pub struct ServiceDefinition {
    pub name: ServiceName,
    pub kind: ServiceKind,
    pub handlers: Vec<HandlerDefinition>,
    pub options: ServiceOptions,
    pub ingress_private: bool,
}
#[derive(Clone, PartialEq)]
pub struct HandlerDefinition {
    pub name: HandlerName,
    pub access: Option<HandlerAccess>,
    pub input: Option<HandlerInput>,
    pub output: Option<HandlerOutput>,
    pub options: ServiceOptions,
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ServiceName(String);

impl ServiceName {
    pub fn parse(value: String) -> Result<Self, InvalidName> {
        check_name(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct HandlerName(String);

impl HandlerName {
    pub fn parse(value: String) -> Result<Self, InvalidName> {
        check_name(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub(crate) fn check_name(value: &str) -> Result<(), InvalidName> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
    {
        return Err(InvalidName);
    }
    Ok(())
}

#[derive(Clone, PartialEq)]
pub struct HandlerInput {
    pub required: bool,
    pub content_type: Option<String>,
    pub json_schema: Option<Box<str>>,
}

#[derive(Clone, PartialEq)]
pub struct HandlerOutput {
    pub set_content_type_if_empty: bool,
    pub content_type: Option<String>,
    pub json_schema: Option<Box<str>>,
}

use bytes::{BufMut, BytesMut};

use crate::{
    codec::{self, Record},
    errors::CodecError,
    execution_id::EndpointId,
};

#[derive(Clone, PartialEq)]
pub struct ServiceRecord {
    pub endpoint: EndpointId,
    pub revision: u32,
    pub definition: ServiceDefinition,
}

impl Record for ServiceRecord {
    fn encode_fields(&self, out: &mut BytesMut) {
        out.put_slice(&self.endpoint.0);
        out.put_u32(self.revision);
        self.definition.encode_fields(out);
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            endpoint: EndpointId(codec::fixed(input)?),
            revision: codec::number(input)?,
            definition: ServiceDefinition::decode_fields(input)?,
        })
    }
}

impl ServiceDefinition {
    pub fn find_handler(&self, name: &HandlerName) -> Option<&HandlerDefinition> {
        self.handlers.iter().find(|handler| &handler.name == name)
    }

    pub(crate) fn encode_fields(&self, out: &mut BytesMut) {
        codec::put_bytes(out, self.name.as_str().as_bytes());
        out.put_u8(match self.kind {
            ServiceKind::Stateless => 0,
            ServiceKind::Keyed => 1,
            ServiceKind::Workflow => 2,
        });
        codec::put_list(out, &self.handlers, |out, handler| {
            handler.encode_fields(out)
        });
        self.options.encode_fields(out);
        out.put_u8(u8::from(self.ingress_private));
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            name: ServiceName::parse(codec::text(input)?).map_err(|_| CodecError::Invalid)?,
            kind: match codec::byte(input)? {
                0 => ServiceKind::Stateless,
                1 => ServiceKind::Keyed,
                2 => ServiceKind::Workflow,
                _ => return Err(CodecError::Invalid),
            },
            handlers: codec::list(input, HandlerDefinition::decode_fields)?,
            options: ServiceOptions::decode_fields(input)?,
            ingress_private: codec::flag(input)?,
        })
    }
}

impl HandlerDefinition {
    fn encode_fields(&self, out: &mut BytesMut) {
        codec::put_bytes(out, self.name.as_str().as_bytes());
        out.put_u8(match self.access {
            None => 0,
            Some(HandlerAccess::Exclusive) => 1,
            Some(HandlerAccess::Shared) => 2,
            Some(HandlerAccess::WorkflowRun) => 3,
        });
        codec::put_optional(out, self.input.as_ref(), |out, input| {
            out.put_u8(u8::from(input.required));
            put_contract(
                out,
                input.content_type.as_deref(),
                input.json_schema.as_deref(),
            );
        });
        codec::put_optional(out, self.output.as_ref(), |out, output| {
            out.put_u8(u8::from(output.set_content_type_if_empty));
            put_contract(
                out,
                output.content_type.as_deref(),
                output.json_schema.as_deref(),
            );
        });
        self.options.encode_fields(out);
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            name: HandlerName::parse(codec::text(input)?).map_err(|_| CodecError::Invalid)?,
            access: match codec::byte(input)? {
                0 => None,
                1 => Some(HandlerAccess::Exclusive),
                2 => Some(HandlerAccess::Shared),
                3 => Some(HandlerAccess::WorkflowRun),
                _ => return Err(CodecError::Invalid),
            },
            input: codec::optional(input, |input| {
                Ok(HandlerInput {
                    required: codec::flag(input)?,
                    content_type: codec::optional(input, codec::text)?,
                    json_schema: codec::optional(input, codec::text)?.map(String::into_boxed_str),
                })
            })?,
            output: codec::optional(input, |input| {
                Ok(HandlerOutput {
                    set_content_type_if_empty: codec::flag(input)?,
                    content_type: codec::optional(input, codec::text)?,
                    json_schema: codec::optional(input, codec::text)?.map(String::into_boxed_str),
                })
            })?,
            options: ServiceOptions::decode_fields(input)?,
        })
    }
}

fn put_contract(out: &mut BytesMut, content_type: Option<&str>, schema: Option<&str>) {
    for value in [content_type, schema] {
        codec::put_optional(out, value, |out, text| {
            codec::put_bytes(out, text.as_bytes())
        });
    }
}

fn put_duration(out: &mut BytesMut, value: Duration) {
    out.put_u64(value.as_secs());
    out.put_u32(value.subsec_nanos());
}

fn duration(input: &mut &[u8]) -> Result<Duration, CodecError> {
    let seconds = u64::from_be_bytes(codec::fixed(input)?);
    let nanos = codec::number(input)?;
    if nanos >= 1_000_000_000 {
        return Err(CodecError::Invalid);
    }
    Ok(Duration::new(seconds, nanos))
}

impl ServiceOptions {
    fn encode_fields(&self, out: &mut BytesMut) {
        for value in [
            self.inactivity_timeout,
            self.abort_timeout,
            self.journal_retention,
            self.idempotency_retention,
            self.workflow_retention,
        ] {
            codec::put_optional(out, value, put_duration);
        }
        codec::put_optional(out, self.lazy_state, |out, flag| out.put_u8(u8::from(flag)));
        codec::put_optional(out, self.retry.as_ref(), |out, retry| {
            codec::put_optional(out, retry.initial_interval, put_duration);
            codec::put_optional(out, retry.max_interval, put_duration);
            codec::put_optional(out, retry.max_attempts, BufMut::put_u32);
            codec::put_optional(out, retry.exponentiation_factor, BufMut::put_f64);
            codec::put_optional(out, retry.on_max_attempts, |out, action| {
                out.put_u8(u8::from(action == RetryLimitAction::Kill));
            });
        });
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            inactivity_timeout: codec::optional(input, duration)?,
            abort_timeout: codec::optional(input, duration)?,
            journal_retention: codec::optional(input, duration)?,
            idempotency_retention: codec::optional(input, duration)?,
            workflow_retention: codec::optional(input, duration)?,
            lazy_state: codec::optional(input, codec::flag)?,
            retry: codec::optional(input, |input| {
                Ok(RetryPolicy {
                    initial_interval: codec::optional(input, duration)?,
                    max_interval: codec::optional(input, duration)?,
                    max_attempts: codec::optional(input, codec::number)?,
                    exponentiation_factor: codec::optional(input, |input| {
                        Ok(f64::from_be_bytes(codec::fixed(input)?))
                    })?,
                    on_max_attempts: codec::optional(input, |input| {
                        Ok(if codec::flag(input)? {
                            RetryLimitAction::Kill
                        } else {
                            RetryLimitAction::Pause
                        })
                    })?,
                })
            })?,
        })
    }
}
