use std::{
    collections::HashMap,
    num::NonZeroU8,
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
};

use execution_provider::{
    endpoint::{EndpointConnection, EndpointRecord, TransportKind},
    errors::EndpointFault,
    execution_id::EndpointId,
    wire::{Frame, ProtocolMode, ProtocolVersion},
};
use execution_sdk::{HandlerEndpoint, HostedEndpoints};
use hyper_client::Request;
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc};

use crate::{
    endpoint_stream::{EndpointStream, RequestBody, ResponseBody},
    request_signer::RequestSigner,
};

pub(crate) fn build_client<B>(
    transport: TransportKind,
) -> Result<Client<HttpsConnector<HttpConnector>, B>, EndpointFault>
where
    B: hyper_client::body::Body + Send + Unpin + 'static,
    B::Data: Send,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let connector = HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
        .map_err(|_| EndpointFault::Transport)?
        .https_or_http();
    let mut builder = Client::builder(TokioExecutor::new());
    Ok(match transport {
        TransportKind::Http1 => builder.build(connector.enable_http1().build()),
        TransportKind::Http2 => builder
            .http2_only(true)
            .build(connector.enable_http2().build()),
        TransportKind::Http3 | TransportKind::Local => {
            return Err(EndpointFault::UnsupportedTransport);
        }
    })
}

type EndpointClient = Client<HttpsConnector<HttpConnector>, RequestBody>;

enum EndpointTransport {
    Hyper {
        clients: Box<[EndpointClient]>,
        next: AtomicUsize,
    },
    Http3(Arc<crate::quic_client::QuicClient>),
    Hosted(Arc<HandlerEndpoint>),
}
pub(crate) struct EndpointPools {
    clients: RwLock<HashMap<EndpointId, Arc<EndpointPool>>>,
    pub(crate) hosted: HostedEndpoints,
    signer: Arc<RequestSigner>,
    limit: usize,
    http2_connections: NonZeroU8,
}

impl EndpointPools {
    pub(crate) fn new(
        signer: Arc<RequestSigner>,
        limit: usize,
        http2_connections: NonZeroU8,
    ) -> Self {
        Self {
            clients: RwLock::default(),
            hosted: HostedEndpoints::default(),
            signer,
            limit,
            http2_connections,
        }
    }

    pub(crate) fn reserve(
        &self,
        record: &EndpointRecord,
        local: OwnedSemaphorePermit,
    ) -> Result<Option<Permit>, EndpointFault> {
        let Some(pool) = self.pool(record)? else {
            return Ok(None);
        };
        // Endpoint admission never waits. The local permit already owns the
        // task slot. This counter only bounds active calls on this client.
        if pool
            .available
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_err()
        {
            return Ok(None);
        }
        Ok(Some(Permit {
            pool,
            _local: local,
        }))
    }

    /// Returns nothing for handlers that only other processes host.
    fn pool(&self, record: &EndpointRecord) -> Result<Option<Arc<EndpointPool>>, EndpointFault> {
        if let Some(pool) = self
            .clients
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&record.id)
            .filter(|pool| pool.serves(record))
        {
            return Ok(Some(pool.clone()));
        }
        let hosted = record
            .connection
            .address
            .hosted_name()
            .and_then(|name| self.hosted.find(name));
        if hosted.is_none() && record.connection.transport == TransportKind::Local {
            return Ok(None);
        }
        let mut clients = self
            .clients
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Another task can publish a pool while we switch locks. All
        // requests for an endpoint must charge the same counter.
        if let Some(pool) = clients.get(&record.id).filter(|pool| pool.serves(record)) {
            return Ok(Some(pool.clone()));
        }
        if clients.len() >= 1000 {
            clients.retain(|_, pool| Arc::strong_count(pool) > 1);
        }
        let pool = Arc::new(match hosted {
            // The invoker's own permits bound handlers in this process.
            Some(endpoint) => EndpointPool {
                client: EndpointTransport::Hosted(endpoint),
                connection: record.connection.clone(),
                mode: record.mode,
                signer: self.signer.clone(),
                available: AtomicUsize::new(usize::MAX),
            },
            None => EndpointPool::try_new(
                record.connection.clone(),
                record.mode,
                self.signer.clone(),
                self.limit,
                self.http2_connections,
            )?,
        });
        clients.insert(record.id, pool.clone());
        Ok(Some(pool))
    }
}

pub(crate) struct Permit {
    pool: Arc<EndpointPool>,
    _local: OwnedSemaphorePermit,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.pool.available.fetch_add(1, Ordering::Relaxed);
    }
}

struct EndpointPool {
    client: EndpointTransport,
    connection: EndpointConnection,
    mode: ProtocolMode,
    signer: Arc<RequestSigner>,
    available: AtomicUsize,
}
impl EndpointPool {
    /// A forced registration can change an endpoint's connection. Calls already
    /// open keep the pool they reserved.
    fn serves(&self, record: &EndpointRecord) -> bool {
        self.connection == record.connection && self.mode == record.mode
    }

    fn try_new(
        connection: EndpointConnection,
        mode: ProtocolMode,
        signer: Arc<RequestSigner>,
        limit: usize,
        http2_connections: NonZeroU8,
    ) -> Result<Self, EndpointFault> {
        Ok(Self {
            client: if connection.transport == TransportKind::Http3 {
                EndpointTransport::Http3(Arc::new(crate::quic_client::QuicClient::try_new(limit)?))
            } else {
                // Hyper multiplexes all streams for one authority on one
                // socket. Cloning a client shares that socket, so build
                // independent pools.
                let count = if connection.transport == TransportKind::Http2 {
                    limit.min(usize::from(http2_connections.get()))
                } else {
                    1
                };
                let clients = (0..count)
                    .map(|_| build_client(connection.transport))
                    .collect::<Result<_, _>>()?;
                EndpointTransport::Hyper {
                    clients,
                    next: AtomicUsize::new(0),
                }
            },
            connection,
            mode,
            signer,
            available: AtomicUsize::new(limit),
        })
    }
}
impl Permit {
    pub(crate) fn hosted(&self) -> Option<&HandlerEndpoint> {
        match &self.pool.client {
            EndpointTransport::Hosted(endpoint) => Some(endpoint),
            EndpointTransport::Hyper { .. } | EndpointTransport::Http3(_) => None,
        }
    }

    pub async fn open(
        &self,
        path: &str,
        protocol: ProtocolVersion,
        frames: Vec<Frame>,
    ) -> Result<EndpointStream, EndpointFault> {
        let (input, receiver) = if self.pool.mode == ProtocolMode::BidiStream {
            let (sender, receiver) = mpsc::channel(1);
            (Some(sender), Some(receiver))
        } else {
            (None, None)
        };
        // Initial replay is polled directly by Hyper, so even a large replay
        // cannot block waiting for response headers. Request/response closes at
        // its end.
        let body = RequestBody {
            initial: frames.into(),
            input: receiver,
        };
        let mut request = Request::builder()
            .method(http::Method::POST)
            .uri(format!("{}{path}", self.pool.connection.address.as_str()));
        for (name, value) in &self.pool.connection.headers {
            request = request.header(name, value);
        }
        let mut request = request
            .header(http::header::CONTENT_TYPE, protocol.content_type())
            .header(http::header::ACCEPT, protocol.content_type())
            .body(body)
            .map_err(|_| EndpointFault::Transport)?;
        request.headers_mut().extend(
            self.pool
                .signer
                .headers(path)
                .map_err(|_| EndpointFault::SigningKey)?,
        );
        let response = match &self.pool.client {
            EndpointTransport::Hyper { clients, next } => {
                let client = if clients.len() == 1 {
                    &clients[0]
                } else {
                    &clients[next.fetch_add(1, Ordering::Relaxed) % clients.len()]
                };
                ResponseBody::Opening(client.request(request), protocol)
            }
            EndpointTransport::Http3(client) => {
                let client = client.clone();
                ResponseBody::QuicOpening(
                    Box::pin(async move { client.request(request).await }),
                    protocol,
                )
            }
            EndpointTransport::Hosted(_) => return Err(EndpointFault::UnsupportedTransport),
        };
        let mut stream = EndpointStream::accept(response, input);
        // A finite request can run for minutes before the first response byte.
        // Keep that wait inside drive so lease renewal and shutdown remain
        // live.
        if self.pool.mode == ProtocolMode::BidiStream {
            stream.receive_headers().await?;
        }
        Ok(stream)
    }
}
