use std::{collections::BTreeMap, time::Duration};

use axum::http::{HeaderName, HeaderValue};
use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, EndpointRecord, TransportKind},
    errors::InvalidRequest,
    execution_store::{RegisterFlags, Registered},
    service_definition::{HandlerDefinition, RetryLimitAction, ServiceKind, ServiceRecord},
    wire::ProtocolMode,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub(crate) struct RegisterDeploymentBody {
    uri: String,
    #[serde(default)]
    additional_headers: BTreeMap<String, String>,
    #[serde(default)]
    use_http_11: bool,
    #[serde(default)]
    use_http_3: bool,
    #[serde(default)]
    force: bool,
    #[serde(default)]
    breaking: bool,
    #[serde(default)]
    dry_run: bool,
}

impl RegisterDeploymentBody {
    pub(crate) fn into_request(
        self,
    ) -> Result<(EndpointConnection, RegisterFlags), InvalidRequest> {
        let address = EndpointAddress::parse(&self.uri)?;
        if (self.use_http_11 && self.use_http_3)
            || (self.use_http_3 && !address.as_str().starts_with("https://"))
        {
            return Err(InvalidRequest::Address);
        }
        let transport = if self.use_http_3 {
            TransportKind::Http3
        } else if self.use_http_11 {
            TransportKind::Http1
        } else {
            TransportKind::Http2
        };
        let headers = self
            .additional_headers
            .into_iter()
            .map(|(name, value)| {
                let name =
                    HeaderName::from_bytes(name.as_bytes()).map_err(|_| InvalidRequest::Headers)?;
                if matches!(
                    name.as_str(),
                    "host"
                        | "content-length"
                        | "content-type"
                        | "accept"
                        | "connection"
                        | "transfer-encoding"
                        | "upgrade"
                        | "te"
                        | "trailer"
                ) || name.as_str().starts_with("x-restate-")
                {
                    return Err(InvalidRequest::Headers);
                }
                let value = HeaderValue::from_str(&value).map_err(|_| InvalidRequest::Headers)?;
                Ok((name, value))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok((
            EndpointConnection {
                address,
                transport,
                headers,
            },
            RegisterFlags {
                force: self.force,
                breaking: self.breaking,
                dry_run: self.dry_run,
            },
        ))
    }
}

#[derive(Serialize)]
pub(crate) struct RegisterDeploymentResponse {
    pub(crate) id: String,
    services: Vec<ServiceResponse>,
    min_protocol_version: u32,
    max_protocol_version: u32,
    sdk_version: Option<String>,
}
impl From<Registered> for RegisterDeploymentResponse {
    fn from(value: Registered) -> Self {
        Self {
            id: value.id.to_string(),
            services: value.services.into_iter().map(Into::into).collect(),
            min_protocol_version: value.min_protocol_version,
            max_protocol_version: value.max_protocol_version,
            sdk_version: value.sdk_version,
        }
    }
}
#[derive(Serialize)]
pub(crate) struct ServicesResponse {
    services: Vec<ServiceResponse>,
}
impl From<Vec<ServiceRecord>> for ServicesResponse {
    fn from(value: Vec<ServiceRecord>) -> Self {
        Self {
            services: value.into_iter().map(Into::into).collect(),
        }
    }
}
#[derive(Serialize)]
struct ServiceResponse {
    name: String,
    ty: &'static str,
    handlers: Vec<HandlerResponse>,
    deployment_id: String,
    revision: u32,
    public: bool,
    idempotency_retention: String,
    journal_retention: String,
    inactivity_timeout: String,
    abort_timeout: String,
    enable_lazy_state: bool,
    state_preload_policy: &'static str,
    preemptable: bool,
    retry_policy: RetryResponse,
}
#[derive(Serialize)]
struct RetryResponse {
    initial_interval: String,
    exponentiation_factor: f64,
    max_attempts: u32,
    max_interval: String,
    on_max_attempts: &'static str,
}
impl From<ServiceRecord> for ServiceResponse {
    fn from(value: ServiceRecord) -> Self {
        let definition = value.definition;
        let options = definition.options;
        let retry = options.retry.unwrap_or_default();
        Self {
            name: definition.name.as_str().to_owned(),
            ty: match definition.kind {
                ServiceKind::Stateless => "Service",
                ServiceKind::Keyed => "VirtualObject",
                ServiceKind::Workflow => "Workflow",
            },
            handlers: definition.handlers.into_iter().map(Into::into).collect(),
            deployment_id: value.endpoint.to_string(),
            revision: value.revision,
            public: !definition.ingress_private,
            idempotency_retention: duration(options.idempotency_retention, 86400000),
            journal_retention: duration(options.journal_retention, 86400000),
            inactivity_timeout: duration(options.inactivity_timeout, 60000),
            abort_timeout: duration(options.abort_timeout, 600000),
            enable_lazy_state: options.lazy_state.unwrap_or(false),
            state_preload_policy: "All",
            preemptable: true,
            retry_policy: RetryResponse {
                initial_interval: duration(retry.initial_interval, 500),
                exponentiation_factor: retry.exponentiation_factor.unwrap_or(2.0),
                max_attempts: retry.max_attempts.unwrap_or(70),
                max_interval: duration(retry.max_interval, 60000),
                on_max_attempts: if retry.on_max_attempts == Some(RetryLimitAction::Kill) {
                    "Kill"
                } else {
                    "Pause"
                },
            },
        }
    }
}
fn duration(value: Option<Duration>, default_ms: u64) -> String {
    let ms = value
        .unwrap_or(Duration::from_millis(default_ms))
        .as_millis();
    for (unit, divisor) in [("d", 86400000), ("h", 3600000), ("m", 60000), ("s", 1000)] {
        if ms > 0 && ms.is_multiple_of(divisor) {
            return format!("{}{unit}", ms / divisor);
        }
    }
    format!("{ms}ms")
}
#[derive(Serialize)]
struct HandlerResponse {
    name: String,
    preemptable: bool,
    public: bool,
    input_description: String,
    output_description: String,
    retry_policy: HandlerRetryResponse,
}
#[derive(Serialize)]
struct HandlerRetryResponse {
    max_attempts: Option<u32>,
}
impl From<HandlerDefinition> for HandlerResponse {
    fn from(value: HandlerDefinition) -> Self {
        Self {
            name: value.name.as_str().to_owned(),
            preemptable: true,
            public: true,
            input_description: value
                .input
                .and_then(|input| input.content_type)
                .unwrap_or_default(),
            output_description: value
                .output
                .and_then(|output| output.content_type)
                .unwrap_or_default(),
            retry_policy: HandlerRetryResponse {
                max_attempts: value.options.retry.and_then(|retry| retry.max_attempts),
            },
        }
    }
}
#[derive(Serialize)]
pub(crate) struct DeploymentsResponse {
    deployments: Vec<DeploymentResponse>,
}
#[derive(Serialize)]
struct DeploymentResponse {
    #[serde(rename = "type")]
    kind: &'static str,
    id: String,
    uri: String,
    protocol_type: &'static str,
    http_version: &'static str,
    created_at: String,
    min_protocol_version: u32,
    max_protocol_version: u32,
    sdk_version: Option<String>,
    services: Vec<DeploymentServiceResponse>,
}
#[derive(Serialize)]
struct DeploymentServiceResponse {
    name: String,
    revision: u32,
}
impl From<Vec<EndpointRecord>> for DeploymentsResponse {
    fn from(value: Vec<EndpointRecord>) -> Self {
        Self {
            deployments: value
                .into_iter()
                .map(|record| DeploymentResponse {
                    kind: match record.connection.transport {
                        TransportKind::Local => "local",
                        TransportKind::Http1 | TransportKind::Http2 | TransportKind::Http3 => {
                            "http"
                        }
                    },
                    id: record.id.to_string(),
                    uri: record.connection.address.as_str().to_owned(),
                    protocol_type: if record.mode == ProtocolMode::BidiStream {
                        "BidiStream"
                    } else {
                        "RequestResponse"
                    },
                    http_version: match record.connection.transport {
                        TransportKind::Http1 => "HTTP/1.1",
                        TransportKind::Http2 => "HTTP/2.0",
                        TransportKind::Http3 => "HTTP/3.0",
                        TransportKind::Local => "none",
                    },
                    created_at: record.created_at.to_rfc3339(),
                    min_protocol_version: record.min_protocol_version,
                    max_protocol_version: record.max_protocol_version,
                    sdk_version: record.sdk_version,
                    services: record
                        .services
                        .into_iter()
                        .map(|service| DeploymentServiceResponse {
                            name: service.definition.name.as_str().to_owned(),
                            revision: service.revision,
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

#[derive(Serialize)]
pub(super) struct RestartResponse {
    pub new_invocation_id: String,
}
