use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, put},
};
use execution::{ExecutionService, ResumeOn};
use execution_provider::{
    errors::{ExecutionError, InvalidRequest},
    execution_id::EndpointId,
    namespace::NamespaceName,
};
use serde::Deserialize;

use super::{
    errors::ExecutionApiError,
    models::{
        DeploymentsResponse, RegisterDeploymentBody, RegisterDeploymentResponse, ServicesResponse,
    },
};

type Service = Arc<ExecutionService>;

pub(super) fn router(service: Service) -> Router {
    let catalog = Router::new()
        .route(
            "/deployments",
            get(list_deployments).post(register_deployment),
        )
        .route("/deployments/{id}", delete(retire_deployment))
        .route("/services", get(list_services))
        .route("/limits/{*pattern}", put(put_rule).delete(delete_rule))
        .route("/invocations/{id}", delete(delete_invocation))
        .route("/invocations/{id}/{action}", patch(control_invocation));
    Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route(
            "/namespaces/{name}",
            put(create_namespace).delete(delete_namespace),
        )
        .nest("/{namespace}", catalog.clone())
        .merge(catalog)
        .with_state(service)
}

#[derive(Deserialize)]
struct AdminPath {
    namespace: Option<String>,
    id: Option<String>,
    action: Option<String>,
    pattern: Option<String>,
}

impl AdminPath {
    fn namespace(self, service: &ExecutionService) -> Result<NamespaceName, ExecutionApiError> {
        match self.namespace {
            Some(name) => namespace(name),
            None => service
                .default_namespace()
                .ok_or(ExecutionError::NamespaceNotFound.into()),
        }
    }
}

fn namespace(name: String) -> Result<NamespaceName, ExecutionApiError> {
    NamespaceName::try_new(name).map_err(|_| InvalidRequest::Namespace.into())
}

async fn create_namespace(
    State(service): State<Service>,
    Path(name): Path<String>,
) -> Result<StatusCode, ExecutionApiError> {
    service.create_namespace(namespace(name)?).await?;
    Ok(StatusCode::CREATED)
}

async fn delete_namespace(
    State(service): State<Service>,
    Path(name): Path<String>,
) -> Result<StatusCode, ExecutionApiError> {
    service.delete_namespace(namespace(name)?).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn register_deployment(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
    Json(body): Json<RegisterDeploymentBody>,
) -> Result<Response, ExecutionApiError> {
    let namespace = path.namespace(&service)?;
    let (connection, flags) = body.into_request()?;
    let registered = service
        .register_endpoint(namespace, connection, flags)
        .await?;
    let status = if registered.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let response = RegisterDeploymentResponse::from(registered);
    Ok((
        status,
        [(header::LOCATION, format!("deployments/{}", response.id))],
        Json(response),
    )
        .into_response())
}

async fn retire_deployment(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
) -> Result<StatusCode, ExecutionApiError> {
    let id = EndpointId::parse_text(path.id.as_deref().unwrap_or_default())
        .map_err(|_| ExecutionError::EndpointNotFound)?;
    service
        .retire_endpoint(path.namespace(&service)?, id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_deployments(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
) -> Result<Json<DeploymentsResponse>, ExecutionApiError> {
    let records = service.list_endpoints(path.namespace(&service)?).await?;
    Ok(Json(records.into()))
}

async fn list_services(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
) -> Result<Json<ServicesResponse>, ExecutionApiError> {
    let records = service.list_services(path.namespace(&service)?).await?;
    Ok(Json(records.into()))
}

#[derive(Default, Deserialize)]
struct ControlQuery {
    mode: Option<String>,
    deployment: Option<String>,
}

fn invocation_id(
    path: &AdminPath,
) -> Result<execution_provider::execution_id::ExecutionId, ExecutionApiError> {
    execution_provider::execution_id::ExecutionId::parse_text(
        path.id.as_deref().unwrap_or_default(),
    )
    .map_err(|_| execution_provider::errors::InvalidRequest::Body.into())
}

async fn delete_invocation(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
    Query(query): Query<ControlQuery>,
) -> Result<StatusCode, ExecutionApiError> {
    use execution_provider::execution_store::Control;
    let id = invocation_id(&path)?;
    let action = match query.mode.as_deref().unwrap_or("cancel") {
        "cancel" | "Cancel" => Control::Cancel,
        "kill" | "Kill" => Control::Kill,
        "purge" | "Purge" => Control::Purge,
        _ => return Err(InvalidRequest::Body.into()),
    };
    let result = service
        .control_execution(path.namespace(&service)?, id, action)
        .await?;
    Ok(match result {
        execution_provider::execution_store::ControlOutcome::Conflict => StatusCode::CONFLICT,
        _ => StatusCode::ACCEPTED,
    })
}

async fn control_invocation(
    State(service): State<Service>,
    Path(path): Path<AdminPath>,
    Query(query): Query<ControlQuery>,
) -> Result<Response, ExecutionApiError> {
    use execution_provider::execution_store::{Control, ControlOutcome};
    let id = invocation_id(&path)?;
    let action = path.action.clone().unwrap_or_default();
    let namespace = path.namespace(&service)?;
    if action == "restart-as-new" {
        let started = service.restart_execution(namespace, id).await?;
        return Ok(Json(super::models::RestartResponse {
            new_invocation_id: started.id.to_string(),
        })
        .into_response());
    }
    let result = match action.as_str() {
        "resume" => {
            let on = match query.deployment.as_deref() {
                None | Some("keep") => ResumeOn::Pinned,
                Some("latest") => ResumeOn::Latest,
                Some(id) => ResumeOn::Endpoint(
                    EndpointId::parse_text(id).map_err(|_| InvalidRequest::Body)?,
                ),
            };
            service.resume_execution(namespace, id, on).await?
        }
        "kill" => {
            service
                .control_execution(namespace, id, Control::Kill)
                .await?
        }
        "cancel" => {
            service
                .control_execution(namespace, id, Control::Cancel)
                .await?
        }
        "pause" => {
            service
                .control_execution(namespace, id, Control::Pause)
                .await?
        }
        "purge" => {
            service
                .control_execution(namespace, id, Control::Purge)
                .await?
        }
        _ => return Ok(StatusCode::NOT_FOUND.into_response()),
    };
    Ok(match result {
        ControlOutcome::Done => StatusCode::OK,
        ControlOutcome::Accepted => StatusCode::ACCEPTED,
        ControlOutcome::Conflict => StatusCode::CONFLICT,
    }
    .into_response())
}

#[derive(Deserialize)]
struct RuleBody {
    capacity: u32,
}

async fn put_rule(
    State(service): State<Service>,
    Path(mut path): Path<AdminPath>,
    Json(body): Json<RuleBody>,
) -> Result<StatusCode, ExecutionApiError> {
    let pattern = path.pattern.take().ok_or(InvalidRequest::Body)?;
    service
        .put_rule(
            path.namespace(&service)?,
            execution_provider::rules::ConcurrencyRule {
                pattern,
                capacity: body.capacity,
            },
        )
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_rule(
    State(service): State<Service>,
    Path(mut path): Path<AdminPath>,
) -> Result<StatusCode, ExecutionApiError> {
    let pattern = path.pattern.take().ok_or(InvalidRequest::Body)?;
    service
        .delete_rule(path.namespace(&service)?, pattern)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
