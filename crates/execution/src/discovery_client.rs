use execution_provider::{
    endpoint::{EndpointConnection, TransportKind},
    errors::{EndpointFault, ExecutionError},
    wire::{DISCOVERY_ACCEPT, EndpointManifest},
};
use hyper_client::Request;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::{Client, connect::HttpConnector};

use crate::{
    endpoint_stream::{RequestBody, ResponseBody},
    request_signer::RequestSigner,
};

type HttpClient = Client<HttpsConnector<HttpConnector>, RequestBody>;

pub struct DiscoveryClient {
    http1: HttpClient,
    http2: HttpClient,
}

impl DiscoveryClient {
    pub fn try_new() -> Result<Self, ExecutionError> {
        Ok(Self {
            http1: crate::endpoint_pool::build_client(TransportKind::Http1)?,
            http2: crate::endpoint_pool::build_client(TransportKind::Http2)?,
        })
    }

    pub async fn fetch(
        &self,
        connection: &EndpointConnection,
        signer: &RequestSigner,
    ) -> Result<EndpointManifest, ExecutionError> {
        let mut request =
            Request::builder().uri(format!("{}/discover", connection.address.as_str()));
        for (name, value) in &connection.headers {
            request = request.header(name, value);
        }
        let mut request = request
            .header(http::header::ACCEPT, DISCOVERY_ACCEPT)
            .body(RequestBody {
                initial: Default::default(),
                input: None,
            })
            .map_err(|_| EndpointFault::Transport)?;
        request.headers_mut().extend(signer.headers("/discover")?);
        let (headers, mut stream) = match connection.transport {
            TransportKind::Http3 => {
                let client = crate::quic_client::QuicClient::try_new(1)?;
                let mut response = client.request(request).await?;
                let headers = response
                    .headers
                    .take()
                    .ok_or(EndpointFault::InvalidResponse)?;
                (headers, ResponseBody::Quic(response))
            }
            transport => {
                let client = if transport == TransportKind::Http1 {
                    &self.http1
                } else {
                    &self.http2
                };
                let response = client
                    .request(request)
                    .await
                    .map_err(|_| EndpointFault::Transport)?;
                let (parts, incoming) = response.into_parts();
                (
                    http::Response::from_parts(parts, ()),
                    ResponseBody::Hyper(incoming),
                )
            }
        };
        if !headers.status().is_success() {
            return Err(EndpointFault::Status(headers.status().as_u16()).into());
        }
        let sdk_version = headers
            .headers()
            .get("x-restate-server")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let mut body = Vec::new();
        while let Some(chunk) = stream.next_chunk().await? {
            if body.len().saturating_add(chunk.len()) > 4 * 1024 * 1024 {
                return Err(EndpointFault::ManifestTooLarge.into());
            }
            body.extend_from_slice(&chunk);
        }
        let mut manifest = EndpointManifest::parse(&body)?;
        manifest.sdk_version = sdk_version;
        Ok(manifest)
    }
}
