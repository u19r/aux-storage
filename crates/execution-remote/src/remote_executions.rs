use std::{collections::BTreeMap, net::SocketAddr, sync::Arc, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
use execution_provider::{
    constants::FAILURE_CONTENT_TYPE,
    endpoint::{EndpointAddress, EndpointConnection, EndpointDefinition, TransportKind},
    errors::{ExecutionError, InvalidRequest},
    execution_id::{CallbackId, EndpointId, ExecutionId},
    execution_store::{CompletedResult, Control, ControlOutcome, RegisterFlags},
    namespace::NamespaceName,
    rules::ConcurrencyRule,
    wire::Failure,
};
use execution_sdk::{
    EndpointSummary, Executions, HandlerEndpoint, RegisteredEndpoint, ResumeOn, ServiceSummary,
    StartRequest, Started,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use tokio::time::Instant;

use crate::{
    handler_listener::HandlerListener,
    models::{
        Accepted, Deployment, Deployments, FailureBody, RegisterDeployment, Restarted, Rule,
        Services, parse_time,
    },
    service_client::{Reply, RequestKind, ServiceClient, encode, json_headers, unavailable},
};

pub struct RemoteExecutionSettings {
    /// The base URL of the ingress routes, with any mount path.
    pub ingress_url: String,
    /// The base URL of the admin routes, with any mount path.
    pub admin_url: String,
    /// Needed only to host handlers.
    pub handlers: Option<HandlerListenerSettings>,
}

/// Where the service calls the handlers of this process.
///
/// The listener does not authenticate the service. Use a private network.
pub struct HandlerListenerSettings {
    pub bind: SocketAddr,
    /// The URL that reaches `bind` from the service. The default is the bound
    /// address itself.
    pub public_url: Option<String>,
}

/// How long a caller tolerates a service that does not answer.
const ATTACH_PATIENCE: Duration = Duration::from_secs(60);
const MAX_ATTACH_DELAY: Duration = Duration::from_secs(2);

pub struct RemoteExecutions {
    client: ServiceClient,
    ingress: String,
    admin: String,
    listener: Option<HandlerListener>,
}

impl RemoteExecutions {
    pub async fn connect(settings: RemoteExecutionSettings) -> Result<Self, ExecutionError> {
        let base =
            |url: &str| EndpointAddress::parse(url).map(|address| address.as_str().to_owned());
        Ok(Self {
            client: ServiceClient::try_new()?,
            ingress: base(&settings.ingress_url)?,
            admin: base(&settings.admin_url)?,
            listener: match settings.handlers {
                Some(handlers) => Some(HandlerListener::bind(handlers).await?),
                None => None,
            },
        })
    }

    fn admin_url(&self, namespace: &NamespaceName, path: &str) -> String {
        format!("{}/{}/{path}", self.admin, namespace.as_str())
    }

    async fn admin(
        &self,
        method: Method,
        url: &str,
        body: Bytes,
        kind: RequestKind,
    ) -> Result<Reply, ExecutionError> {
        self.client
            .send(method, url, json_headers(), body, kind)
            .await
    }

    async fn list(&self, namespace: &NamespaceName, path: &str) -> Result<Reply, ExecutionError> {
        let url = self.admin_url(namespace, path);
        self.admin(Method::GET, &url, Bytes::new(), RequestKind::Repeatable)
            .await?
            .success()
    }

    async fn invocation_action(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        action: &str,
    ) -> Result<Reply, ExecutionError> {
        let url = self.admin_url(namespace, &format!("invocations/{id}/{action}"));
        self.admin(Method::PATCH, &url, Bytes::new(), RequestKind::Once)
            .await
    }

    async fn register(
        &self,
        namespace: &NamespaceName,
        connection: &EndpointConnection,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError> {
        let additional_headers = connection
            .headers
            .iter()
            .map(|(name, value)| {
                Ok((
                    name.as_str(),
                    value.to_str().map_err(|_| InvalidRequest::Headers)?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>, InvalidRequest>>()?;
        let body = to_json(&RegisterDeployment {
            uri: connection.address.as_str(),
            additional_headers,
            use_http_11: connection.transport == TransportKind::Http1,
            use_http_3: connection.transport == TransportKind::Http3,
            force: flags.force,
            breaking: flags.breaking,
            dry_run: flags.dry_run,
        })?;
        let url = self.admin_url(namespace, "deployments");
        let reply = self
            .admin(Method::POST, &url, body, RequestKind::Register)
            .await?
            .success()?;
        let deployment: Deployment = reply.json()?;
        Ok(RegisteredEndpoint {
            id: EndpointId::parse_text(&deployment.id)?,
            created: reply.status == StatusCode::CREATED,
            services: deployment
                .services
                .into_iter()
                .map(ServiceSummary::try_from)
                .collect::<Result<_, _>>()?,
        })
    }
}

fn to_json(value: &impl serde::Serialize) -> Result<Bytes, ExecutionError> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(|_| InvalidRequest::Body.into())
}

fn outcome(reply: Reply) -> Result<ControlOutcome, ExecutionError> {
    if let Some(error) = reply.error() {
        return Err(error);
    }
    match reply.status {
        StatusCode::OK => Ok(ControlOutcome::Done),
        StatusCode::ACCEPTED => Ok(ControlOutcome::Accepted),
        StatusCode::CONFLICT => Ok(ControlOutcome::Conflict),
        _ => Err(unavailable()),
    }
}

fn completed(reply: Reply) -> Result<CompletedResult, ExecutionError> {
    if let Some(error) = reply.error() {
        return Err(error);
    }
    let text = |name: &HeaderName| {
        reply
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    // Only the service itself marks a result with its execution.
    if text(&HeaderName::from_static("x-restate-id")).is_none() {
        return Err(unavailable());
    }
    let idempotency_expires = text(&HeaderName::from_static("idempotency-expires"))
        .map(parse_time)
        .transpose()?;
    if reply.status.is_success() {
        return Ok(CompletedResult {
            // The service sends this for a result without a content type.
            content_type: text(&header::CONTENT_TYPE)
                .filter(|value| *value != "application/octet-stream")
                .map(str::to_owned),
            idempotency_expires,
            result: Ok(reply.body),
        });
    }
    Ok(CompletedResult {
        result: Err(reply.json::<FailureBody>()?.into()),
        content_type: None,
        idempotency_expires,
    })
}

fn handler_url(ingress: &str, request: &StartRequest) -> String {
    use std::fmt::Write;
    let mut url = format!("{ingress}/{}/restate", request.namespace.as_str());
    // Writing to a string cannot fail.
    if let Some(scope) = &request.scope {
        let _ = write!(url, "/scope/{}", encode(scope));
    }
    let _ = write!(url, "/send/{}", request.service.as_str());
    if let Some(key) = &request.key {
        let _ = write!(url, "/{}", encode(key));
    }
    let _ = write!(url, "/{}", request.handler.as_str());
    let mut separator = '?';
    if let Some(delay) = request.delay {
        let (seconds, nanos) = (delay.as_secs(), delay.subsec_nanos());
        let _ = write!(url, "{separator}delay=PT{seconds}.{nanos:09}S");
        separator = '&';
    }
    if let Some(limit_key) = &request.limit_key {
        let _ = write!(url, "{separator}limit-key={}", encode(limit_key));
    }
    url
}

fn start_headers(request: &StartRequest) -> Result<HeaderMap, InvalidRequest> {
    let mut headers = HeaderMap::with_capacity(request.headers.len() + 1);
    for (name, value) in &request.headers {
        headers.append(
            HeaderName::from_bytes(name.as_bytes()).map_err(|_| InvalidRequest::Headers)?,
            HeaderValue::from_bytes(value).map_err(|_| InvalidRequest::Headers)?,
        );
    }
    if let Some(key) = &request.idempotency_key {
        let key = HeaderValue::from_str(key).map_err(|_| InvalidRequest::Headers)?;
        headers.insert("idempotency-key", key);
    }
    Ok(headers)
}

#[async_trait]
impl Executions for RemoteExecutions {
    async fn create_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError> {
        let url = format!("{}/namespaces/{}", self.admin, name.as_str());
        self.admin(Method::PUT, &url, Bytes::new(), RequestKind::Repeatable)
            .await?
            .success()
            .map(|_| ())
    }

    async fn delete_namespace(&self, name: &NamespaceName) -> Result<(), ExecutionError> {
        let url = format!("{}/namespaces/{}", self.admin, name.as_str());
        self.admin(Method::DELETE, &url, Bytes::new(), RequestKind::Once)
            .await?
            .success()
            .map(|_| ())
    }

    async fn start(&self, request: StartRequest) -> Result<Started, ExecutionError> {
        let url = handler_url(&self.ingress, &request);
        let headers = start_headers(&request)?;
        // Without a key, a repeated start would create a second execution.
        let kind = if request.idempotency_key.is_some() {
            RequestKind::Repeatable
        } else {
            RequestKind::Once
        };
        let reply = self
            .client
            .send(Method::POST, &url, headers, request.body, kind)
            .await?
            .success()?;
        let accepted: Accepted = reply.json()?;
        Ok(Started {
            id: ExecutionId::parse_text(&accepted.invocation_id)?,
            existing: accepted.status == "PreviouslyAccepted",
            scheduled_at: accepted
                .execution_time
                .as_deref()
                .map(parse_time)
                .transpose()?,
        })
    }

    async fn call(
        &self,
        request: StartRequest,
    ) -> Result<(ExecutionId, CompletedResult), ExecutionError> {
        let namespace = request.namespace.clone();
        // The id is known before the wait, so a broken connection cannot lose
        // an accepted execution.
        let started = self.start(request).await?;
        let mut result = self.await_result(&namespace, started.id).await?;
        result.idempotency_expires = None;
        Ok((started.id, result))
    }

    async fn restart(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Started, ExecutionError> {
        let restarted: Restarted = self
            .invocation_action(namespace, id, "restart-as-new")
            .await?
            .success()?
            .json()?;
        Ok(Started {
            id: ExecutionId::parse_text(&restarted.new_invocation_id)?,
            existing: false,
            scheduled_at: None,
        })
    }

    async fn await_result(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<CompletedResult, ExecutionError> {
        let url = format!(
            "{}/{}/restate/attach/{id}",
            self.ingress,
            namespace.as_str()
        );
        let mut delay = Duration::from_millis(50);
        let mut answered = Instant::now();
        loop {
            let sent = Instant::now();
            let reply = self
                .client
                .send_once(Method::GET, &url, HeaderMap::new(), Bytes::new())
                .await;
            // A node that shuts down ends the wait, not the execution.
            let error = match reply.map(completed) {
                Ok(Err(
                    error @ (ExecutionError::Capacity
                    | ExecutionError::Fenced
                    | ExecutionError::Storage(_)
                    | ExecutionError::UnknownOutcome),
                )) => error,
                Ok(result) => return result,
                Err(_) => unavailable(),
            };
            // An attach that lasted was a live connection.
            if sent.elapsed() > MAX_ATTACH_DELAY {
                answered = Instant::now();
                delay = Duration::from_millis(50);
            }
            if answered.elapsed() > ATTACH_PATIENCE {
                return Err(error);
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(MAX_ATTACH_DELAY);
        }
    }

    async fn find_output(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
    ) -> Result<Option<CompletedResult>, ExecutionError> {
        const NOT_COMPLETED: u16 = 470;
        let url = format!(
            "{}/{}/restate/output/{id}",
            self.ingress,
            namespace.as_str()
        );
        let reply = self
            .client
            .send(
                Method::GET,
                &url,
                HeaderMap::new(),
                Bytes::new(),
                RequestKind::Repeatable,
            )
            .await?;
        if reply.status.as_u16() == NOT_COMPLETED && reply.headers.get("x-restate-id").is_none() {
            return Ok(None);
        }
        completed(reply).map(Some)
    }

    async fn complete_callback(
        &self,
        namespace: &NamespaceName,
        id: CallbackId,
        result: Result<Bytes, Failure>,
    ) -> Result<(), ExecutionError> {
        let mut headers = HeaderMap::new();
        let (operation, body) = match result {
            Ok(value) => ("resolve", value),
            Err(failure) => {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(FAILURE_CONTENT_TYPE),
                );
                ("reject", to_json(&FailureBody::from(failure))?)
            }
        };
        let url = format!(
            "{}/{}/restate/awakeables/{id}/{operation}",
            self.ingress,
            namespace.as_str()
        );
        // The first completion wins, so repeating one is harmless.
        self.client
            .send(Method::POST, &url, headers, body, RequestKind::Repeatable)
            .await?
            .success()
            .map(|_| ())
    }

    async fn control(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        action: Control,
    ) -> Result<ControlOutcome, ExecutionError> {
        let action = match action {
            Control::Kill => "kill",
            Control::Cancel => "cancel",
            Control::Pause => "pause",
            Control::Purge => "purge",
            Control::Resume(None) => "resume",
            // Only the engine chooses a protocol version.
            Control::Resume(Some(pin)) => {
                return self
                    .resume(namespace, id, ResumeOn::Endpoint(pin.endpoint))
                    .await;
            }
        };
        outcome(self.invocation_action(namespace, id, action).await?)
    }

    async fn resume(
        &self,
        namespace: &NamespaceName,
        id: ExecutionId,
        on: ResumeOn,
    ) -> Result<ControlOutcome, ExecutionError> {
        let action = match on {
            ResumeOn::Pinned => "resume".to_owned(),
            ResumeOn::Latest => "resume?deployment=latest".to_owned(),
            ResumeOn::Endpoint(endpoint) => format!("resume?deployment={endpoint}"),
        };
        outcome(self.invocation_action(namespace, id, &action).await?)
    }

    async fn serve(
        &self,
        namespace: &NamespaceName,
        endpoint: Arc<HandlerEndpoint>,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError> {
        let listener = self.listener.as_ref().ok_or(InvalidRequest::Address)?;
        let hosted = EndpointDefinition::hosted(endpoint.name(), endpoint.definitions().to_vec())?;
        let path = hosted
            .connection
            .address
            .hosted_path()
            .ok_or(InvalidRequest::Address)?;
        let connection = EndpointConnection {
            address: EndpointAddress::parse(&format!("{}/{path}", listener.public_url()))?,
            transport: TransportKind::Http2,
            headers: Vec::new(),
        };
        // The service discovers the endpoint before it answers.
        listener.host(&endpoint)?;
        self.register(namespace, &connection, flags).await
    }

    async fn register_endpoint(
        &self,
        namespace: &NamespaceName,
        connection: EndpointConnection,
        flags: RegisterFlags,
    ) -> Result<RegisteredEndpoint, ExecutionError> {
        self.register(namespace, &connection, flags).await
    }

    async fn list_endpoints(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<EndpointSummary>, ExecutionError> {
        let listed: Deployments = self.list(namespace, "deployments").await?.json()?;
        listed
            .deployments
            .into_iter()
            .map(EndpointSummary::try_from)
            .collect()
    }

    async fn list_services(
        &self,
        namespace: &NamespaceName,
    ) -> Result<Vec<ServiceSummary>, ExecutionError> {
        let listed: Services = self.list(namespace, "services").await?.json()?;
        listed
            .services
            .into_iter()
            .map(ServiceSummary::try_from)
            .collect()
    }

    async fn retire_endpoint(
        &self,
        namespace: &NamespaceName,
        id: EndpointId,
    ) -> Result<(), ExecutionError> {
        let url = self.admin_url(namespace, &format!("deployments/{id}"));
        self.admin(Method::DELETE, &url, Bytes::new(), RequestKind::Once)
            .await?
            .success()
            .map(|_| ())
    }

    async fn put_rule(
        &self,
        namespace: &NamespaceName,
        rule: ConcurrencyRule,
    ) -> Result<(), ExecutionError> {
        let body = to_json(&Rule {
            capacity: rule.capacity,
        })?;
        let url = self.admin_url(namespace, &rule_path(&rule.pattern));
        self.admin(Method::PUT, &url, body, RequestKind::Repeatable)
            .await?
            .success()
            .map(|_| ())
    }

    async fn delete_rule(
        &self,
        namespace: &NamespaceName,
        pattern: String,
    ) -> Result<(), ExecutionError> {
        let url = self.admin_url(namespace, &rule_path(&pattern));
        self.admin(Method::DELETE, &url, Bytes::new(), RequestKind::Repeatable)
            .await?
            .success()
            .map(|_| ())
    }

    async fn shutdown(&self) {
        if let Some(listener) = &self.listener {
            listener.shutdown().await;
        }
    }
}

fn rule_path(pattern: &str) -> String {
    let components = pattern.split('/').map(|part| encode(part).to_string());
    format!("limits/{}", components.collect::<Vec<_>>().join("/"))
}
