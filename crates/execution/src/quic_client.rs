use std::{sync::Arc, time::Duration};

use bytes::{Buf, Bytes};
use execution_provider::errors::EndpointFault;
use http_body_util::BodyExt;
use tokio::sync::{Mutex, mpsc};

use crate::endpoint_stream::RequestBody;

type Sender = h3::client::SendRequest<ReservedStreams, Bytes>;

#[derive(Clone)]
struct ReservedStreams {
    inner: h3_quinn::OpenStreams,
    reserved: Arc<std::sync::Mutex<Option<h3_quinn::BidiStream<Bytes>>>>,
}

impl h3::quic::OpenStreams<Bytes> for ReservedStreams {
    type BidiStream = h3_quinn::BidiStream<Bytes>;
    type SendStream = h3_quinn::SendStream<Bytes>;
    fn poll_open_bidi(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::BidiStream, h3::quic::StreamErrorIncoming>> {
        std::task::Poll::Ready(
            self.reserved
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .ok_or_else(|| {
                    h3::quic::StreamErrorIncoming::Unknown("missing reserved request stream".into())
                }),
        )
    }
    fn poll_open_send(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::SendStream, h3::quic::StreamErrorIncoming>> {
        h3::quic::OpenStreams::<Bytes>::poll_open_send(&mut self.inner, cx)
    }
    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        h3::quic::OpenStreams::<Bytes>::close(&mut self.inner, code, reason);
    }
}

struct ReservedConnection {
    inner: h3_quinn::Connection,
    streams: ReservedStreams,
}
impl h3::quic::OpenStreams<Bytes> for ReservedConnection {
    type BidiStream = h3_quinn::BidiStream<Bytes>;
    type SendStream = h3_quinn::SendStream<Bytes>;
    fn poll_open_bidi(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::BidiStream, h3::quic::StreamErrorIncoming>> {
        self.streams.poll_open_bidi(cx)
    }
    fn poll_open_send(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::SendStream, h3::quic::StreamErrorIncoming>> {
        self.streams.poll_open_send(cx)
    }
    fn close(&mut self, code: h3::error::Code, reason: &[u8]) {
        self.streams.close(code, reason);
    }
}
impl h3::quic::Connection<Bytes> for ReservedConnection {
    type RecvStream = h3_quinn::RecvStream;
    type OpenStreams = ReservedStreams;
    fn poll_accept_recv(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::RecvStream, h3::quic::ConnectionErrorIncoming>> {
        h3::quic::Connection::<Bytes>::poll_accept_recv(&mut self.inner, cx)
    }
    fn poll_accept_bidi(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<Self::BidiStream, h3::quic::ConnectionErrorIncoming>> {
        h3::quic::Connection::<Bytes>::poll_accept_bidi(&mut self.inner, cx)
    }
    fn opener(&self) -> Self::OpenStreams {
        self.streams.clone()
    }
}

struct PooledConnection {
    connection: quinn::Connection,
    sender: Sender,
    streams: ReservedStreams,
}

pub(crate) struct QuicClient {
    pub(crate) endpoint: quinn::Endpoint,
    connections: Mutex<Vec<PooledConnection>>,
    limit: usize,
}

pub(crate) struct QuicResponse {
    pub(crate) headers: Option<http::Response<()>>,
    pub(crate) chunks: mpsc::Receiver<Result<Bytes, EndpointFault>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for QuicResponse {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl QuicClient {
    pub(crate) fn try_new(limit: usize) -> Result<Self, EndpointFault> {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| EndpointFault::Transport)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"h3".to_vec()];
        tls.enable_early_data = false;
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
            .map_err(|_| EndpointFault::Transport)?;
        let mut config = quinn::ClientConfig::new(Arc::new(crypto));
        let mut transport = quinn::TransportConfig::default();
        transport.keep_alive_interval(Some(Duration::from_secs(10)));
        transport.max_idle_timeout(Some(
            Duration::from_secs(30)
                .try_into()
                .map_err(|_| EndpointFault::Transport)?,
        ));
        config.transport_config(Arc::new(transport));
        let mut endpoint =
            quinn::Endpoint::client("[::]:0".parse().map_err(|_| EndpointFault::Transport)?)
                .map_err(|_| EndpointFault::Transport)?;
        endpoint.set_default_client_config(config);
        Ok(Self {
            endpoint,
            connections: Mutex::new(Vec::new()),
            limit: limit.max(1),
        })
    }

    pub(crate) async fn request(
        &self,
        request: http::Request<RequestBody>,
    ) -> Result<QuicResponse, EndpointFault> {
        let uri = request.uri();
        if uri.scheme_str() != Some("https") {
            return Err(EndpointFault::Transport);
        }
        let host = uri.host().ok_or(EndpointFault::Transport)?.to_owned();
        let port = uri.port_u16().unwrap_or(443);
        // Each client belongs to one registered endpoint. A discovery
        // request gets a short-lived client and cannot grow a global cache.
        let mut connections = self.connections.lock().await;
        connections.retain(|entry| entry.connection.close_reason().is_none());
        let mut selected = None;
        for (index, entry) in connections.iter_mut().enumerate() {
            let opened = std::future::poll_fn(|cx| {
                std::task::Poll::Ready(h3::quic::OpenStreams::<Bytes>::poll_open_bidi(
                    &mut entry.streams.inner,
                    cx,
                ))
            })
            .await;
            if let std::task::Poll::Ready(result) = opened {
                *entry
                    .streams
                    .reserved
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some(result.map_err(|_| EndpointFault::Transport)?);
                selected = Some(index);
                break;
            }
        }
        if selected.is_none() && connections.len() < self.limit {
            let name = host.trim_start_matches('[').trim_end_matches(']');
            let address = tokio::net::lookup_host((name, port))
                .await
                .map_err(|_| EndpointFault::Transport)?
                .next()
                .ok_or(EndpointFault::Transport)?;
            let connection = self
                .endpoint
                .connect(address, name)
                .map_err(|_| EndpointFault::Transport)?
                .await
                .map_err(|_| EndpointFault::Transport)?;
            let inner = h3_quinn::Connection::new(connection.clone());
            let streams = ReservedStreams {
                inner: h3::quic::Connection::<Bytes>::opener(&inner),
                reserved: Arc::new(std::sync::Mutex::new(None)),
            };
            let (mut driver, sender) = h3::client::new(ReservedConnection {
                inner,
                streams: streams.clone(),
            })
            .await
            .map_err(|_| EndpointFault::Transport)?;
            tokio::spawn(async move { driver.wait_idle().await });
            connections.push(PooledConnection {
                connection,
                sender,
                streams,
            });
        }
        let index = selected.unwrap_or(connections.len() - 1);
        let entry = connections.get_mut(index).ok_or(EndpointFault::Transport)?;
        if selected.is_none() {
            let opened = std::future::poll_fn(|cx| {
                h3::quic::OpenStreams::<Bytes>::poll_open_bidi(&mut entry.streams.inner, cx)
            })
            .await
            .map_err(|_| EndpointFault::Transport)?;
            *entry
                .streams
                .reserved
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(opened);
        }
        // Reservation consumes the exact stream used by this request. No probe
        // request or replay is sent when another connection is needed.
        let (parts, mut body) = request.into_parts();
        let stream = entry
            .sender
            .send_request(http::Request::from_parts(parts, ()))
            .await
            .map_err(|_| EndpointFault::Transport)?;
        drop(connections);
        let (mut send, mut recv) = stream.split();
        let (headers_tx, headers_rx) = tokio::sync::oneshot::channel();
        let (chunks_tx, chunks) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let bidi = body.input.is_some();
            let upload = async {
                while let Some(frame) = body.frame().await {
                    if let Ok(chunk) = frame.map_err(|_| EndpointFault::Transport)?.into_data() {
                        send.send_data(chunk)
                            .await
                            .map_err(|_| EndpointFault::Transport)?;
                    }
                }
                send.finish().await.map_err(|_| EndpointFault::Transport)
            };
            let download = async {
                let response = recv
                    .recv_response()
                    .await
                    .map_err(|_| EndpointFault::Transport)?;
                headers_tx
                    .send(response)
                    .map_err(|_| EndpointFault::Closed)?;
                while let Some(mut data) = recv
                    .recv_data()
                    .await
                    .map_err(|_| EndpointFault::Transport)?
                {
                    let chunk = data.copy_to_bytes(data.remaining());
                    chunks_tx
                        .send(Ok(chunk))
                        .await
                        .map_err(|_| EndpointFault::Closed)?;
                }
                Ok::<_, EndpointFault>(())
            };
            let result = if bidi {
                // EOF on an SDK response terminates its attempt. An open
                // notification channel must not keep that stream alive.
                tokio::pin!(download);
                let (result, stop_input) = tokio::select! {
                    result = &mut download => (result, true),
                    result = upload => (match result {
                        Ok(()) => download.await,
                        Err(error) => Err(error),
                    }, false),
                };
                if stop_input {
                    send.stop_stream(h3::error::Code::H3_REQUEST_CANCELLED);
                }
                result
            } else {
                tokio::try_join!(upload, download).map(|_| ())
            };
            if let Err(error) = result {
                let _ = chunks_tx.send(Err(error)).await;
            }
        });
        let mut response = QuicResponse {
            headers: None,
            chunks,
            task,
        };
        response.headers = Some(headers_rx.await.map_err(|_| EndpointFault::Transport)?);
        Ok(response)
    }
}
