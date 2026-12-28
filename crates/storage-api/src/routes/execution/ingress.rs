use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::any,
};
use execution::{CompletedResult, ExecutionService};
use execution_provider::{errors::ExecutionError, execution_id::ExecutionId};

use super::{
    errors::{ingress_error, ingress_failure, with_error_code},
    ingress_models::{
        Accepted, CollectionTarget, FailureBody, IngressPath, InvocationInput, Target,
    },
};

pub(super) fn router(service: Arc<ExecutionService>) -> Router {
    Router::new()
        .route("/health", axum::routing::get(|| async { StatusCode::OK }))
        .route(
            "/restate/health",
            axum::routing::get(|| async { StatusCode::OK }),
        )
        .route("/{*path}", any(dispatch))
        .with_state(service)
}

async fn dispatch(
    State(service): State<Arc<ExecutionService>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let input = InvocationInput { uri, headers, body };
    invoke(&service, method, input)
        .await
        .unwrap_or_else(ingress_failure)
}

async fn invoke(
    service: &ExecutionService,
    method: Method,
    input: InvocationInput,
) -> Result<Response, ExecutionError> {
    let path = IngressPath::parse(&input.uri, service).await?;
    match path.target {
        Target::Callback { id, reject } if method == Method::POST => {
            let result = if reject {
                Err(input.rejection()?)
            } else {
                Ok(input.body)
            };
            service
                .complete_callback(path.namespace, id, result)
                .await?;
            Ok(StatusCode::ACCEPTED.into_response())
        }
        Target::Invocation { id, attach } if method == Method::GET => {
            collect(service, path.namespace, id, attach).await
        }
        Target::Collection { attach } if method == Method::POST => {
            let target: CollectionTarget = serde_json::from_slice(&input.body)
                .map_err(|_| execution_provider::errors::InvalidRequest::Body)?;
            collect(service, path.namespace, target.execution_id()?, attach).await
        }
        Target::Handler {
            service: name,
            handler,
            key,
            send,
        } if method == Method::POST => {
            let request = input.request(
                path.namespace,
                name.clone(),
                handler.clone(),
                key,
                path.scope,
                send,
            )?;
            let response = async {
                if !send {
                    let (id, mut result) = service.call(request).await?;
                    result.idempotency_expires = None;
                    return Ok(completed(result, id));
                }
                let started = service.start(request).await?;
                let accepted = Accepted {
                    invocation_id: started.id.to_string(),
                    execution_time: started.scheduled_at.map(|time| time.to_rfc3339()),
                    status: if started.existing {
                        "PreviouslyAccepted"
                    } else {
                        "Accepted"
                    },
                };
                Ok((
                    StatusCode::ACCEPTED,
                    [("x-restate-id", accepted.invocation_id.clone())],
                    Json(accepted),
                )
                    .into_response())
            }
            .await;
            match response {
                Err(error @ ExecutionError::ServiceNotFound) => Ok(with_error_code(
                    ingress_error(
                        StatusCode::NOT_FOUND,
                        format!(
                            "service '{}' not found, make sure to register the service before \
                             calling it.",
                            name.as_str()
                        ),
                    ),
                    error.code(),
                )),
                Err(error @ ExecutionError::HandlerNotFound) => Ok(with_error_code(
                    ingress_error(
                        StatusCode::NOT_FOUND,
                        format!(
                            "the service '{}' exists, but the handler '{}' was not found, check \
                             that the handler exists in the latest registered service version.",
                            name.as_str(),
                            handler.as_str()
                        ),
                    ),
                    error.code(),
                )),
                result => result,
            }
        }
        _ => Ok(StatusCode::METHOD_NOT_ALLOWED.into_response()),
    }
}

async fn collect(
    service: &ExecutionService,
    namespace: execution_provider::namespace::NamespaceName,
    id: ExecutionId,
    attach: bool,
) -> Result<Response, ExecutionError> {
    let namespace = service.namespace_id(namespace).await?;
    if attach {
        return Ok(completed(service.await_result(namespace, id).await?, id));
    }
    Ok(match service.find_output(namespace, id).await? {
        Some(result) => completed(result, id),
        None => ingress_error(
            StatusCode::from_u16(470).map_err(|_| ExecutionError::Capacity)?,
            "the invocation exists but has not completed yet",
        ),
    })
}

fn completed(result: CompletedResult, id: ExecutionId) -> Response {
    let mut response = match result.result {
        Ok(body) => {
            let mut response = body.into_response();
            if let Some(content_type) = result.content_type.and_then(|value| value.parse().ok()) {
                response.headers_mut().insert("content-type", content_type);
            }
            response
        }
        Err(failure) => (
            StatusCode::from_u16(failure.code as u16)
                .ok()
                .filter(|code| code.is_client_error() || code.is_server_error())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(FailureBody {
                code: failure.code,
                message: failure.message,
                metadata: failure.metadata.into_iter().collect(),
            }),
        )
            .into_response(),
    };
    if let Ok(value) = id.to_string().parse() {
        response.headers_mut().insert("x-restate-id", value);
    }
    if let Some(expires) = result.idempotency_expires
        && let Ok(value) = expires.to_rfc3339().parse()
    {
        response.headers_mut().insert("idempotency-expires", value);
    }
    response
}
