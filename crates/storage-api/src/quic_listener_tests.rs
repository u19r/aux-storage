use std::{sync::Arc, time::Duration};

use axum::{Router, body::Body, http, routing::post};
use bytes::{Buf, Bytes};

async fn stream_request(request: axum::extract::Request) -> Body {
    Body::from_stream(request.into_body().into_data_stream())
}

#[tokio::test]
async fn given_quic_listener_when_request_is_open_then_response_streams_and_resumption_rejects_early_data()
 {
    tokio::time::timeout(Duration::from_secs(15), async {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let certificate_path = directory.path().join("certificate.pem");
        let key_path = directory.path().join("key.pem");
        std::fs::write(&certificate_path, certificate.cert.pem()).unwrap();
        std::fs::write(&key_path, certificate.signing_key.serialize_pem()).unwrap();
        let server = super::quic_listener::bind(
            "127.0.0.1:0".parse().unwrap(),
            certificate_path.to_str().unwrap(),
            key_path.to_str().unwrap(),
        )
        .unwrap();
        let address = server.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let serving = tokio::spawn(super::quic_listener::serve(
            server,
            Router::new().route("/stream", post(stream_request)),
            stopped,
        ));
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate.cert.der().clone()).unwrap();
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"h3".to_vec()];
        tls.enable_early_data = true;
        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(quinn::ClientConfig::new(Arc::new(crypto)));
        let connection = client.connect(address, "localhost").unwrap().await.unwrap();
        let (mut driver, mut requests) =
            h3::client::new(h3_quinn::Connection::new(connection.clone()))
                .await
                .unwrap();
        let driving = tokio::spawn(async move { driver.wait_idle().await });
        let request = http::Request::post("https://localhost/stream")
            .body(())
            .unwrap();
        let stream = requests.send_request(request).await.unwrap();
        let (mut sending, mut receiving) = stream.split();
        sending
            .send_data(Bytes::from_static(b"first"))
            .await
            .unwrap();
        assert_eq!(
            receiving.recv_response().await.unwrap().status(),
            http::StatusCode::OK
        );
        let mut first = receiving.recv_data().await.unwrap().unwrap();
        assert_eq!(
            first.copy_to_bytes(first.remaining()),
            Bytes::from_static(b"first")
        );
        // The second request chunk is sent only after the first response chunk
        // arrives.
        sending
            .send_data(Bytes::from_static(b"second"))
            .await
            .unwrap();
        sending.finish().await.unwrap();
        let mut second = receiving.recv_data().await.unwrap().unwrap();
        assert_eq!(
            second.copy_to_bytes(second.remaining()),
            Bytes::from_static(b"second")
        );
        assert!(receiving.recv_data().await.unwrap().is_none());
        connection.close(0_u32.into(), b"resume");
        let _ = driving.await;
        let resumed = client.connect(address, "localhost").unwrap();
        let resumed = match resumed.into_0rtt() {
            Ok(_) => panic!("server must not permit early data on a resumed connection"),
            Err(connecting) => connecting.await.unwrap(),
        };
        resumed.close(0_u32.into(), b"done");
        stop.send(()).unwrap();
        serving.await.unwrap().unwrap();
        client.wait_idle().await;
    })
    .await
    .expect("loopback HTTP/3 test timed out");
}
