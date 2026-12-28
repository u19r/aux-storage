//! HTTP/3 transport for the same router served by TCP listeners.
use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{Router, body::Body};
use bytes::Buf;
use http_body_util::BodyExt;
use rustls::pki_types::pem::PemObject;
use storage_types::{StorageError, StorageResult};
use tokio::{
    sync::{Semaphore, oneshot, watch},
    task::JoinSet,
};
use tower::ServiceExt;

pub(crate) fn bind(
    address: SocketAddr,
    certificate: &str,
    key: &str,
) -> StorageResult<quinn::Endpoint> {
    let certificates = rustls::pki_types::CertificateDer::pem_file_iter(certificate)
        .map_err(|_| StorageError::validation("cannot open QUIC certificate"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| StorageError::validation("invalid QUIC certificate"))?;
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(key)
        .map_err(|_| StorageError::validation("invalid QUIC private key"))?;
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| StorageError::internal("QUIC TLS versions unavailable"))?
    .with_no_client_auth()
    .with_single_cert(certificates, key)
    .map_err(|_| StorageError::validation("invalid QUIC TLS configuration"))?;
    tls.alpn_protocols = vec![b"h3".to_vec()];
    tls.max_early_data_size = 0;
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .map_err(|_| StorageError::validation("invalid QUIC TLS configuration"))?;
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_bidi_streams(128_u32.into());
    transport.max_concurrent_uni_streams(16_u32.into());
    transport.keep_alive_interval(Some(Duration::from_secs(10)));
    transport.max_idle_timeout(Some(quinn::IdleTimeout::from(quinn::VarInt::from_u32(
        30_000,
    ))));
    config.transport_config(Arc::new(transport));
    quinn::Endpoint::server(config, address)
        .map_err(|_| StorageError::internal("failed to bind QUIC listener"))
}

pub(crate) async fn serve(
    endpoint: quinn::Endpoint,
    router: Router,
    mut stop: oneshot::Receiver<()>,
) -> std::io::Result<()> {
    let permits = Arc::new(Semaphore::new(256));
    let (shutdown, _) = watch::channel(false);
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut stop => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                let Ok(permit) = permits.clone().try_acquire_owned() else { incoming.refuse(); continue };
                let router = router.clone();
                let stop = shutdown.subscribe();
                connections.spawn(async move {
                    let _permit = permit;
                    serve_connection(incoming, router, stop).await;
                });
            }
        }
    }
    let _ = shutdown.send(true);
    // Bound draining even when a peer stops reading or a route never completes.
    if tokio::time::timeout(Duration::from_secs(10), async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
    endpoint.close(0_u32.into(), b"shutdown");
    Ok(())
}

async fn serve_connection(
    incoming: quinn::Incoming,
    router: Router,
    mut stop: watch::Receiver<bool>,
) {
    let connection = tokio::select! {
        result = incoming => match result { Ok(value) => value, Err(_) => return },
        _ = stop.changed() => return,
    };
    let Ok(mut h3) =
        h3::server::Connection::new(h3_quinn::Connection::new(connection.clone())).await
    else {
        return;
    };
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            _ = stop.changed() => { let _ = h3.shutdown(0).await; break },
            Some(_) = requests.join_next(), if !requests.is_empty() => {},
            request = h3.accept() => {
                let Ok(Some(resolver)) = request else { break };
                let router = router.clone();
                requests.spawn(async move {
                    serve_request(resolver, router).await
                });
            }
        }
    }
    while requests.join_next().await.is_some() {}
    connection.close(0_u32.into(), b"shutdown");
}

async fn serve_request(
    resolver: h3::server::RequestResolver<h3_quinn::Connection, bytes::Bytes>,
    router: Router,
) -> Result<(), h3::error::StreamError> {
    let (request, stream) = resolver.resolve_request().await?;
    let (mut sender, receiver) = stream.split();
    let body = futures_util::stream::try_unfold(receiver, |mut receiver| async move {
        match receiver.recv_data().await? {
            Some(mut data) => Ok(Some((data.copy_to_bytes(data.remaining()), receiver))),
            None => Ok::<_, h3::error::StreamError>(None),
        }
    });
    let response = match router
        .oneshot(request.map(|()| Body::from_stream(body)))
        .await
    {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let (parts, mut body) = response.into_parts();
    sender
        .send_response(axum::http::Response::from_parts(parts, ()))
        .await?;
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            sender.stop_stream(h3::error::Code::H3_INTERNAL_ERROR);
            return Ok(());
        };
        match frame.into_data() {
            Ok(data) => sender.send_data(data).await?,
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers() {
                    sender.send_trailers(trailers).await?;
                }
            }
        }
    }
    sender.finish().await
}
