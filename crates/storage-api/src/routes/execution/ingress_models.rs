use std::time::Duration;

use serde::{Deserialize, Serialize};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Accepted {
    pub invocation_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_time: Option<String>,
    pub status: &'static str,
}

#[derive(Serialize, Deserialize)]
pub(super) struct FailureBody {
    pub code: u32,
    pub message: String,
    #[serde(default)]
    pub metadata: std::collections::BTreeMap<String, String>,
}

pub(super) fn parse_delay(value: &str) -> Option<Duration> {
    let delay = value.parse::<jiff::SignedDuration>().ok()?;
    Duration::try_from(delay).ok()
}

use axum::{
    body::Bytes,
    http::{HeaderMap, Uri},
};
use execution::StartRequest;
use execution_provider::{
    constants::FAILURE_CONTENT_TYPE,
    errors::{ExecutionError, InvalidRequest},
    execution_id::{ExecutionId, IdOrigin, PendingId, RoutingKey},
    namespace::NamespaceName,
    service_definition::{HandlerName, ServiceName},
    wire::Failure,
};

pub(super) enum Target {
    Callback {
        id: execution_provider::execution_id::CallbackId,
        reject: bool,
    },
    Invocation {
        id: ExecutionId,
        attach: bool,
    },
    Collection {
        attach: bool,
    },
    Handler {
        service: ServiceName,
        handler: HandlerName,
        key: Option<String>,
        send: bool,
    },
}

pub(super) struct IngressPath {
    pub namespace: NamespaceName,
    pub target: Target,
    pub scope: Option<String>,
}

impl IngressPath {
    pub async fn parse(
        uri: &Uri,
        service: &execution::ExecutionService,
    ) -> Result<Self, ExecutionError> {
        // Split first. An encoded slash belongs to the key, and '+' is literal
        // in a path.
        let parts = uri
            .path()
            .trim_start_matches('/')
            .split('/')
            .take(9)
            .map(|part| {
                percent_encoding::percent_decode_str(part)
                    .decode_utf8()
                    .map_err(|_| InvalidRequest::Path)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let names = parts
            .iter()
            .map(|part| part.as_ref())
            .collect::<Vec<&str>>();
        let default = service.default_namespace();
        let explicit = if names.len() >= 3
            && !matches!(
                names.as_slice(),
                [
                    "restate",
                    "attach"
                        | "output"
                        | "invocation"
                        | "workflow"
                        | "awakeables"
                        | "a"
                        | "scope"
                        | "call"
                        | "send",
                    ..
                ]
            ) {
            if let Ok(name) = NamespaceName::try_new(names[0].to_owned()) {
                match service.namespace_id(name.clone()).await {
                    Ok(_) => Some(name),
                    Err(ExecutionError::NamespaceNotFound) => None,
                    Err(error) => return Err(error),
                }
            } else {
                None
            }
        } else {
            None
        };
        let (namespace, rest) = if let Some(namespace) = explicit {
            (namespace, &names[1..])
        } else if let Some(namespace) = default {
            (namespace, names.as_slice())
        } else {
            let name = names.first().ok_or(ExecutionError::NotFound)?;
            (
                NamespaceName::try_new((*name).to_owned())
                    .map_err(|_| InvalidRequest::Namespace)?,
                &names[1..],
            )
        };
        let (scope, verb, rest) = match rest {
            [
                "restate",
                "scope",
                scope,
                verb @ ("call" | "send"),
                rest @ ..,
            ] => (Some((*scope).to_owned()), Some(*verb), rest),
            ["restate", "scope", ..] => return Err(InvalidRequest::Path.into()),
            ["restate", verb @ ("call" | "send"), rest @ ..] => (None, Some(*verb), rest),
            _ => (None, None, rest),
        };
        if let Some(verb) = verb {
            let (service, key, handler) = match rest {
                [service, handler] => (service, None, handler),
                [service, key, handler] => (service, Some((*key).to_owned()), handler),
                _ => return Err(InvalidRequest::Path.into()),
            };
            let target = Target::Handler {
                service: ServiceName::parse((*service).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                handler: HandlerName::parse((*handler).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                key,
                send: verb == "send",
            };
            return Ok(Self {
                namespace,
                scope,
                target,
            });
        }
        let target = match rest {
            ["restate", operation @ ("attach" | "output")] => Target::Collection {
                attach: *operation == "attach",
            },
            ["restate", operation @ ("attach" | "output"), id] => Target::Invocation {
                id: id.parse().map_err(|_| InvalidRequest::Path)?,
                attach: *operation == "attach",
            },
            [
                "restate",
                "awakeables" | "a",
                id,
                operation @ ("resolve" | "reject"),
            ] => Target::Callback {
                id: id.parse().map_err(|_| InvalidRequest::Path)?,
                reject: *operation == "reject",
            },
            [
                "restate",
                "workflow",
                service,
                key,
                operation @ ("attach" | "output"),
            ] => {
                let origin = IdOrigin::WorkflowRun {
                    scope: None,
                    service,
                    key,
                };
                let PendingId::Known(id) = ExecutionId::derive(origin, RoutingKey(0)) else {
                    return Err(InvalidRequest::Path.into());
                };
                Target::Invocation {
                    id,
                    attach: *operation == "attach",
                }
            }
            [
                "restate",
                "invocation",
                id,
                operation @ ("attach" | "output"),
            ] => Target::Invocation {
                id: id.parse().map_err(|_| InvalidRequest::Path)?,
                attach: *operation == "attach",
            },
            [
                "restate",
                "invocation",
                service,
                keys @ ..,
                handler,
                idempotency_key,
                operation @ ("attach" | "output"),
            ] if keys.len() <= 1 => {
                let origin = IdOrigin::Idempotent {
                    scope: None,
                    service,
                    key: keys.first().copied(),
                    handler,
                    idempotency_key,
                };
                let PendingId::Known(id) = ExecutionId::derive(origin, RoutingKey(0)) else {
                    return Err(InvalidRequest::Path.into());
                };
                Target::Invocation {
                    id,
                    attach: *operation == "attach",
                }
            }
            [service, handler] | [service, handler, "send"] => Target::Handler {
                service: ServiceName::parse((*service).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                handler: HandlerName::parse((*handler).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                key: None,
                send: rest.len() == 3,
            },
            [service, key, handler] | [service, key, handler, "send"] => Target::Handler {
                service: ServiceName::parse((*service).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                handler: HandlerName::parse((*handler).to_owned())
                    .map_err(|_| InvalidRequest::Path)?,
                key: Some((*key).to_owned()),
                send: rest.len() == 4,
            },
            _ => return Err(ExecutionError::NotFound),
        };
        Ok(Self {
            namespace,
            target,
            scope,
        })
    }
}

pub(super) struct InvocationInput {
    pub uri: Uri,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl InvocationInput {
    /// A plain rejection carries only its message.
    pub fn rejection(&self) -> Result<Failure, InvalidRequest> {
        let complete = self
            .headers
            .get("content-type")
            .is_some_and(|value| value == FAILURE_CONTENT_TYPE);
        if complete {
            let body: FailureBody =
                serde_json::from_slice(&self.body).map_err(|_| InvalidRequest::Body)?;
            return Ok(Failure {
                code: body.code,
                message: body.message,
                metadata: body.metadata.into_iter().collect(),
            });
        }
        let message = std::str::from_utf8(&self.body).map_err(|_| InvalidRequest::Body)?;
        Ok(Failure::new(500, message))
    }

    pub fn request(
        self,
        namespace: NamespaceName,
        service: ServiceName,
        handler: HandlerName,
        key: Option<String>,
        scope: Option<String>,
        send: bool,
    ) -> Result<StartRequest, InvalidRequest> {
        let delay = url::form_urlencoded::parse(self.uri.query().unwrap_or_default().as_bytes())
            .find(|(name, _)| name == "delay")
            .map(|(_, value)| parse_delay(&value).ok_or(InvalidRequest::Delay))
            .transpose()?;
        if delay.is_some() && !send {
            return Err(InvalidRequest::DelayOnCall);
        }
        let idempotency_key = self
            .headers
            .get("idempotency-key")
            .map(|value| {
                value
                    .to_str()
                    .map(str::to_owned)
                    .map_err(|_| InvalidRequest::Headers)
            })
            .transpose()?;
        let limit_key =
            match url::form_urlencoded::parse(self.uri.query().unwrap_or_default().as_bytes())
                .find(|(name, _)| name == "limit-key")
            {
                Some((_, value)) => Some(value.into_owned()),
                None => self
                    .headers
                    .get("x-restate-limit-key")
                    .map(|value| {
                        value
                            .to_str()
                            .map(str::to_owned)
                            .map_err(|_| InvalidRequest::Headers)
                    })
                    .transpose()?,
            };
        let mut headers = self
            .headers
            .iter()
            .filter(|(name, _)| !name.as_str().starts_with("x-restate-"))
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    Bytes::copy_from_slice(value.as_bytes()),
                )
            })
            .collect::<Vec<_>>();
        headers.push((
            "x-restate-ingress-path".into(),
            Bytes::copy_from_slice(self.uri.path().as_bytes()),
        ));
        Ok(StartRequest {
            namespace,
            service,
            handler,
            key,
            scope,
            limit_key,
            idempotency_key,
            headers,
            body: self.body,
            delay,
        })
    }
}

#[derive(serde::Deserialize)]
#[serde(tag = "target", rename_all = "camelCase", deny_unknown_fields)]
pub(super) enum CollectionTarget {
    IdempotentInvocation {
        service: String,
        handler: String,
        key: Option<String>,
        #[serde(rename = "idempotencyKey")]
        idempotency_key: String,
        scope: Option<String>,
    },
}

impl CollectionTarget {
    pub(super) fn execution_id(self) -> Result<ExecutionId, InvalidRequest> {
        match self {
            Self::IdempotentInvocation {
                service,
                handler,
                key,
                idempotency_key,
                scope,
            } => {
                let service = ServiceName::parse(service).map_err(|_| InvalidRequest::Body)?;
                let handler = HandlerName::parse(handler).map_err(|_| InvalidRequest::Body)?;
                let scope = scope
                    .map(execution_provider::execution_id::Scope::try_new)
                    .transpose()
                    .map_err(|_| InvalidRequest::Body)?;
                let PendingId::Known(id) = ExecutionId::derive(
                    IdOrigin::Idempotent {
                        scope: scope.as_ref(),
                        service: service.as_str(),
                        key: key.as_deref(),
                        handler: handler.as_str(),
                        idempotency_key: &idempotency_key,
                    },
                    RoutingKey(0),
                ) else {
                    return Err(InvalidRequest::Body);
                };
                Ok(id)
            }
        }
    }
}
