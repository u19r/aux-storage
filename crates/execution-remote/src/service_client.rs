//! Requests to one Aux Storage service, and what their failures mean.
use std::time::Duration;

use bytes::Bytes;
use execution_provider::{constants::ERROR_CODE_HEADER, errors::ExecutionError};
use http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use storage_types::StorageError;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const KEEPALIVE: Duration = Duration::from_secs(15);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Registration waits for the service to discover the endpoint.
const REGISTER_TIMEOUT: Duration = Duration::from_secs(70);
const READ_ATTEMPTS: u32 = 3;
const RETRY_DELAY: Duration = Duration::from_millis(50);

/// Everything that a path segment or query value must encode.
const COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

pub(crate) fn encode(component: &str) -> impl std::fmt::Display + '_ {
    utf8_percent_encode(component, COMPONENT)
}

/// Whether the service can have acted on a request that failed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Dispatch {
    NotSent,
    Unknown,
}

/// How long a request may take, and whether repeating it is harmless.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestKind {
    Repeatable,
    Once,
    Register,
}

pub(crate) struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Reply {
    /// The error that the service named, or that its status implies. A failed
    /// execution is a result, not an error.
    pub(crate) fn error(&self) -> Option<ExecutionError> {
        if let Some(code) = self.headers.get(ERROR_CODE_HEADER) {
            let error = code.to_str().ok().and_then(ExecutionError::from_code);
            return Some(error.unwrap_or_else(unavailable));
        }
        None
    }

    pub(crate) fn success(self) -> Result<Self, ExecutionError> {
        match self.error() {
            Some(error) => Err(error),
            None if self.status.is_success() => Ok(self),
            None => Err(unavailable()),
        }
    }

    pub(crate) fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T, ExecutionError> {
        serde_json::from_slice(&self.body).map_err(|_| crate::models::unreadable())
    }
}

pub(crate) fn unavailable() -> ExecutionError {
    ExecutionError::Storage(StorageError::service_unavailable(1))
}

pub(crate) struct ServiceClient(Client<HttpsConnector<HttpConnector>, Full<Bytes>>);

impl ServiceClient {
    pub(crate) fn try_new() -> Result<Self, ExecutionError> {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_connect_timeout(Some(CONNECT_TIMEOUT));
        // An attach waits without a limit. This ends it when the peer is gone.
        http.set_keepalive(Some(KEEPALIVE));
        http.set_keepalive_interval(Some(KEEPALIVE));
        let connector = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .map_err(|_| unavailable())?
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
        Ok(Self(Client::builder(TokioExecutor::new()).build(connector)))
    }

    pub(crate) async fn send(
        &self,
        method: Method,
        url: &str,
        headers: HeaderMap,
        body: Bytes,
        kind: RequestKind,
    ) -> Result<Reply, ExecutionError> {
        let limit = if kind == RequestKind::Register {
            REGISTER_TIMEOUT
        } else {
            REQUEST_TIMEOUT
        };
        let mut attempts = 0;
        loop {
            attempts += 1;
            let request = self.send_once(method.clone(), url, headers.clone(), body.clone());
            let failure = match tokio::time::timeout(limit, request).await {
                Ok(Ok(reply)) => return Ok(reply),
                Ok(Err(failure)) => failure,
                Err(_) => Dispatch::Unknown,
            };
            let repeatable = kind == RequestKind::Repeatable || failure == Dispatch::NotSent;
            if repeatable && attempts < READ_ATTEMPTS {
                tokio::time::sleep(RETRY_DELAY * attempts).await;
                continue;
            }
            return Err(if repeatable {
                unavailable()
            } else {
                ExecutionError::UnknownOutcome
            });
        }
    }

    /// Has no time limit, so a caller can wait for a result.
    pub(crate) async fn send_once(
        &self,
        method: Method,
        url: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<Reply, Dispatch> {
        let mut request = Request::builder()
            .method(method)
            .uri(url)
            .body(Full::new(body))
            .map_err(|_| Dispatch::NotSent)?;
        *request.headers_mut() = headers;
        let response = self.0.request(request).await.map_err(|error| {
            if error.is_connect() {
                Dispatch::NotSent
            } else {
                Dispatch::Unknown
            }
        })?;
        let (parts, body) = response.into_parts();
        let body = body.collect().await.map_err(|_| Dispatch::Unknown)?;
        Ok(Reply {
            status: parts.status,
            headers: parts.headers,
            body: body.to_bytes(),
        })
    }
}

pub(crate) fn json_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    headers
}
