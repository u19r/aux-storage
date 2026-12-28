use execution_provider::errors::EndpointFault;

use crate::{endpoint_stream::RequestBody, quic_client::QuicClient};

#[tokio::test]
async fn given_plain_http_when_opening_quic_request_then_rejects_before_network_io() {
    let client = QuicClient::try_new(1).expect("verified TLS client");
    let body = RequestBody {
        initial: Default::default(),
        input: None,
    };
    let request = http::Request::builder()
        .uri("http://127.0.0.1:1/discover")
        .body(body)
        .expect("request");
    assert!(matches!(
        client.request(request).await,
        Err(EndpointFault::Transport)
    ));
}

/// A server that allows one open request per connection, and a client that
/// trusts it.
fn loopback(limit: usize) -> (quinn::Endpoint, QuicClient) {
    use std::sync::Arc;

    let certificate =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let cert = certificate.cert.der().clone();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
    let mut tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.clone()], key.into())
    .unwrap();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let mut config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap(),
    ));
    let mut transport = quinn::TransportConfig::default();
    transport.max_concurrent_bidi_streams(1_u32.into());
    config.transport_config(Arc::new(transport));
    let server = quinn::Endpoint::server(config, "127.0.0.1:0".parse().unwrap()).unwrap();
    let mut client = QuicClient::try_new(limit).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    client
        .endpoint
        .set_default_client_config(quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
        )));
    (server, client)
}

#[tokio::test]
async fn given_duplex_http3_when_stream_finishes_then_peer_ends_its_response() {
    use std::{sync::Arc, time::Duration};

    use execution_provider::wire::{MessageKind, ProtocolVersion};

    use crate::endpoint_stream::{EndpointStream, ResponseBody};

    let (server, client) = loopback(1);
    let address = server.local_addr().unwrap();
    let (finished, peer) = tokio::sync::oneshot::channel();
    let server_task = tokio::spawn(async move {
        let connection = server.accept().await.unwrap().await.unwrap();
        let mut connection: h3::server::Connection<_, bytes::Bytes> =
            h3::server::Connection::new(h3_quinn::Connection::new(connection))
                .await
                .unwrap();
        let resolver = connection.accept().await.unwrap().unwrap();
        let (_, mut stream) = resolver.resolve_request().await.unwrap();
        tokio::spawn(async move { while let Ok(Some(_)) = connection.accept().await {} });
        let response = http::Response::builder()
            .header(
                http::header::CONTENT_TYPE,
                ProtocolVersion::V7.content_type(),
            )
            .body(())
            .unwrap();
        stream.send_response(response).await.unwrap();
        // The SDK sends End, waits for request EOF, then ends its response.
        let end = bytes::Bytes::from_static(&[0, 3, 0, 0, 0, 0, 0, 0]);
        stream.send_data(end).await.unwrap();
        while stream.recv_data().await.unwrap().is_some() {}
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(finished.send(stream.finish().await.is_ok()).is_ok());
    });
    let (sender, input) = tokio::sync::mpsc::channel(1);
    let request = http::Request::builder()
        .uri(format!("https://127.0.0.1:{}/invoke", address.port()))
        .body(RequestBody {
            initial: Default::default(),
            input: Some(input),
        })
        .unwrap();
    let client = Arc::new(client);
    let opening = client.clone();
    let mut stream = EndpointStream::accept(
        ResponseBody::QuicOpening(
            Box::pin(async move { opening.request(request).await }),
            ProtocolVersion::V7,
        ),
        Some(sender),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        let end = stream.next_frame().await.ok().flatten().unwrap();
        assert_eq!(end.header().kind(), MessageKind::End);
        stream.finish().await;
        drop(stream);
        assert!(
            peer.await.unwrap(),
            "the peer must not see its response stopped"
        );
        server_task.await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn given_one_peer_stream_when_requests_overlap_then_grows_and_reuses_connections() {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    let (server, client) = loopback(2);
    let address = server.local_addr().unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Notify::new());
    let server_task = tokio::spawn({
        let connections = connections.clone();
        let requests = requests.clone();
        let release = release.clone();
        async move {
            while let Some(incoming) = server.accept().await {
                let connection = incoming.await.unwrap();
                connections.fetch_add(1, Ordering::SeqCst);
                let requests = requests.clone();
                let release = release.clone();
                tokio::spawn(async move {
                    let mut connection: h3::server::Connection<_, bytes::Bytes> =
                        h3::server::Connection::new(h3_quinn::Connection::new(connection))
                            .await
                            .unwrap();
                    while let Some(resolver) = connection.accept().await.unwrap() {
                        let (_, mut stream) = resolver.resolve_request().await.unwrap();
                        let number = requests.fetch_add(1, Ordering::SeqCst);
                        let release = release.clone();
                        tokio::spawn(async move {
                            stream.send_response(http::Response::new(())).await.unwrap();
                            if number == 0 {
                                release.notified().await;
                            }
                            stream.finish().await.unwrap();
                        });
                    }
                });
            }
        }
    });
    let request = || {
        http::Request::builder()
            .uri(format!("https://127.0.0.1:{}/invoke", address.port()))
            .body(RequestBody {
                initial: Default::default(),
                input: None,
            })
            .unwrap()
    };
    let mut first = tokio::time::timeout(Duration::from_secs(5), client.request(request()))
        .await
        .unwrap()
        .unwrap();
    let mut second = tokio::time::timeout(Duration::from_secs(5), client.request(request()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), second.chunks.recv())
            .await
            .unwrap()
            .is_none()
    );
    let mut third = tokio::time::timeout(Duration::from_secs(5), client.request(request()))
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), third.chunks.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(connections.load(Ordering::SeqCst), 2);
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    release.notify_one();
    assert!(
        tokio::time::timeout(Duration::from_secs(5), first.chunks.recv())
            .await
            .unwrap()
            .is_none()
    );
    server_task.abort();
}
