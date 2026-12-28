//! The JSON of the ingress and admin routes.
use std::collections::BTreeMap;

use execution_provider::{
    endpoint::{EndpointAddress, TransportKind},
    errors::ExecutionError,
    execution_id::EndpointId,
    service_definition::{HandlerName, ServiceKind, ServiceName},
    wire::Failure,
};
use execution_sdk::{EndpointSummary, ServiceSummary};
use serde::{Deserialize, Serialize};
use storage_types::TimestampMillis;

/// The service sent JSON that this client does not understand.
pub(crate) fn unreadable() -> ExecutionError {
    ExecutionError::Codec(execution_provider::errors::CodecError::Invalid)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Accepted {
    pub invocation_id: String,
    pub execution_time: Option<String>,
    pub status: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct FailureBody {
    pub code: u32,
    pub message: String,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl From<Failure> for FailureBody {
    fn from(failure: Failure) -> Self {
        Self {
            code: failure.code,
            message: failure.message,
            metadata: failure.metadata.into_iter().collect(),
        }
    }
}

impl From<FailureBody> for Failure {
    fn from(body: FailureBody) -> Self {
        Self {
            code: body.code,
            message: body.message,
            metadata: body.metadata.into_iter().collect(),
        }
    }
}

#[derive(Serialize)]
pub(crate) struct RegisterDeployment<'a> {
    pub uri: &'a str,
    pub additional_headers: BTreeMap<&'a str, &'a str>,
    pub use_http_11: bool,
    pub use_http_3: bool,
    pub force: bool,
    pub breaking: bool,
    pub dry_run: bool,
}

#[derive(Deserialize)]
pub(crate) struct Deployment {
    pub id: String,
    pub services: Vec<Service>,
}

#[derive(Deserialize)]
pub(crate) struct Services {
    pub services: Vec<Service>,
}

#[derive(Deserialize)]
pub(crate) struct Service {
    name: String,
    ty: String,
    handlers: Vec<Handler>,
    deployment_id: String,
    revision: u32,
    public: bool,
}

#[derive(Deserialize)]
struct Handler {
    name: String,
}

#[derive(Deserialize)]
pub(crate) struct Deployments {
    pub deployments: Vec<ListedDeployment>,
}

#[derive(Deserialize)]
pub(crate) struct ListedDeployment {
    id: String,
    uri: String,
    http_version: String,
    created_at: String,
    services: Vec<ListedService>,
}

#[derive(Deserialize)]
struct ListedService {
    name: String,
    revision: u32,
}

#[derive(Deserialize)]
pub(crate) struct Restarted {
    pub new_invocation_id: String,
}

#[derive(Serialize)]
pub(crate) struct Rule {
    pub capacity: u32,
}

pub(crate) fn parse_time(text: &str) -> Result<TimestampMillis, ExecutionError> {
    TimestampMillis::from_rfc3339(text).ok_or_else(unreadable)
}

impl TryFrom<Service> for ServiceSummary {
    type Error = ExecutionError;

    fn try_from(service: Service) -> Result<Self, ExecutionError> {
        Ok(Self {
            name: ServiceName::parse(service.name).map_err(|_| unreadable())?,
            kind: match service.ty.as_str() {
                "Service" => ServiceKind::Stateless,
                "VirtualObject" => ServiceKind::Keyed,
                "Workflow" => ServiceKind::Workflow,
                _ => return Err(unreadable()),
            },
            endpoint: EndpointId::parse_text(&service.deployment_id)?,
            revision: service.revision,
            handlers: service
                .handlers
                .into_iter()
                .map(|handler| HandlerName::parse(handler.name).map_err(|_| unreadable()))
                .collect::<Result<_, _>>()?,
            ingress_private: !service.public,
        })
    }
}

impl TryFrom<ListedDeployment> for EndpointSummary {
    type Error = ExecutionError;

    fn try_from(deployment: ListedDeployment) -> Result<Self, ExecutionError> {
        Ok(Self {
            id: EndpointId::parse_text(&deployment.id)?,
            address: EndpointAddress::parse_listed(&deployment.uri)?,
            transport: match deployment.http_version.as_str() {
                "HTTP/1.1" => TransportKind::Http1,
                "HTTP/2.0" => TransportKind::Http2,
                "HTTP/3.0" => TransportKind::Http3,
                _ => TransportKind::Local,
            },
            created_at: parse_time(&deployment.created_at)?,
            services: deployment
                .services
                .into_iter()
                .map(|service| {
                    ServiceName::parse(service.name)
                        .map(|name| (name, service.revision))
                        .map_err(|_| unreadable())
                })
                .collect::<Result<_, _>>()?,
        })
    }
}
