use std::{num::NonZeroU8, sync::Arc};

use execution_provider::{
    endpoint::{EndpointAddress, EndpointConnection, EndpointRecord, TransportKind},
    execution_id::EndpointId,
    wire::{ProtocolMode, ProtocolVersion},
};
use storage_types::TimestampMillis;
use tokio::sync::Semaphore;

use crate::{endpoint_pool::EndpointPools, request_signer::RequestSigner};

fn endpoint(id: u8) -> EndpointRecord {
    EndpointRecord {
        id: EndpointId([id; 16]),
        min_protocol_version: 7,
        max_protocol_version: 7,
        sdk_version: None,
        connection: EndpointConnection {
            address: EndpointAddress::parse("http://localhost").unwrap(),
            transport: TransportKind::Http1,
            headers: vec![],
        },
        version: ProtocolVersion::V7,
        mode: ProtocolMode::RequestResponse,
        services: vec![],
        retired: false,
        created_at: TimestampMillis::from_timestamp(1),
    }
}

#[tokio::test]
async fn endpoint_limit_is_shared_and_cancellation_returns_both_slots() {
    let pools = EndpointPools::new(Arc::new(RequestSigner::new(None)), 1, NonZeroU8::MIN);
    let local = Arc::new(Semaphore::new(2));
    let reserve = |record: &EndpointRecord| {
        pools
            .reserve(record, local.clone().try_acquire_owned().unwrap())
            .unwrap()
    };
    let first = endpoint(1);
    let permit = reserve(&first).unwrap();
    assert!(reserve(&first).is_none());
    assert_eq!(local.available_permits(), 1);
    let second = reserve(&endpoint(2)).unwrap();
    assert_eq!(local.available_permits(), 0);
    let task = tokio::spawn(async move {
        let _permit = permit;
        std::future::pending::<()>().await;
    });
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "reserve_existing_endpoint",
        file!(),
        line!(),
        Some("existing_endpoint"),
    );
    let replacement = reserve(&first).unwrap();
    let report = guard.finish();
    alloc_counter::emit_report(&report).unwrap();
    assert_eq!(report.allocation_count, 0);
    drop((replacement, second));
    assert_eq!(local.available_permits(), 2);
}

#[tokio::test]
async fn given_cached_pool_when_connection_changes_then_new_calls_use_a_new_pool() {
    let pools = EndpointPools::new(Arc::new(RequestSigner::new(None)), 1, NonZeroU8::MIN);
    let local = Arc::new(Semaphore::new(3));
    let reserve = |record: &EndpointRecord| {
        pools
            .reserve(record, local.clone().try_acquire_owned().unwrap())
            .unwrap()
    };
    let mut record = endpoint(1);
    let open = reserve(&record).unwrap();
    record.connection.headers = vec![(
        http::HeaderName::from_static("x-revision"),
        http::HeaderValue::from_static("2"),
    )];
    // The only slot of the first pool is taken, so this permit is from another.
    let replaced = reserve(&record).expect("a changed connection gets its own pool");
    assert!(reserve(&record).is_none(), "the replacement is cached");
    drop((open, replaced));
}

#[tokio::test]
async fn duplex_http2_finishes_the_request_before_waiting_for_response_eof() {
    use std::{convert::Infallible, time::Duration};

    use bytes::Bytes;
    use futures::{FutureExt, StreamExt, stream};
    use http_body_util::{BodyExt, StreamBody};
    use hyper_client::{
        Request, Response,
        body::{Frame, Incoming},
        server::conn::http2,
        service::service_fn,
    };
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{net::TcpListener, time::timeout};

    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut record = endpoint(1);
    record.mode = ProtocolMode::BidiStream;
    record.connection.transport = TransportKind::Http2;
    record.connection.address =
        EndpointAddress::parse(&format!("http://{}", socket.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
        let (connection, _) = socket.accept().await.unwrap();
        let handler = service_fn(|request: Request<Incoming>| async move {
            // The SDK sends End and waits for input EOF before closing output.
            let end = Bytes::from_static(&[0, 3, 0, 0, 0, 0, 0, 0]);
            let frames = stream::iter([Ok::<_, Infallible>(Frame::data(end))]).chain(stream::once(
                async move {
                    let stalled = request.uri().path() == "/invoke/test/stall";
                    request.into_body().collect().await.unwrap();
                    if stalled {
                        std::future::pending::<()>().await;
                    }
                    Ok(Frame::data(Bytes::new()))
                },
            ));
            Ok::<_, Infallible>(
                Response::builder()
                    .header(
                        http::header::CONTENT_TYPE,
                        ProtocolVersion::V7.content_type(),
                    )
                    .body(StreamBody::new(frames))
                    .unwrap(),
            )
        });
        http2::Builder::new(TokioExecutor::new())
            .serve_connection(TokioIo::new(connection), handler)
            .await
            .unwrap();
    });
    let pools = EndpointPools::new(Arc::new(RequestSigner::new(None)), 1, NonZeroU8::MIN);
    let local = Arc::new(Semaphore::new(1));
    let permit = pools
        .reserve(&record, local.clone().try_acquire_owned().unwrap())
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(5), async {
        for _ in 0..2 {
            let mut stream = permit
                .open("/invoke/test/end", record.version, vec![])
                .await
                .unwrap();
            assert!(stream.next_frame().await.unwrap().is_some());
            stream.finish().await;
            assert!(matches!(stream.next_frame().now_or_never(), Some(Ok(None))));
        }
        let mut stalled = permit
            .open("/invoke/test/stall", record.version, vec![])
            .await
            .unwrap();
        assert!(stalled.next_frame().await.unwrap().is_some());
        stalled.finish().await;
        assert!(stalled.next_frame().now_or_never().is_none());
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn http2_connections_rotate_and_share_one_endpoint_limit() {
    use std::{convert::Infallible, time::Duration};

    use hyper_client::{Response, server::conn::http2, service::service_fn};
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tokio::{net::TcpListener, sync::mpsc, task::JoinSet, time::timeout};

    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut record = endpoint(1);
    record.connection.transport = TransportKind::Http2;
    record.connection.address =
        EndpointAddress::parse(&format!("http://{}", socket.local_addr().unwrap())).unwrap();
    let (seen, mut received) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        for id in 0..2 {
            let (connection, _) = socket.accept().await.unwrap();
            let seen = seen.clone();
            connections.spawn(async move {
                let handler = service_fn(move |_| {
                    seen.send(id).unwrap();
                    async {
                        Ok::<_, Infallible>(
                            Response::builder()
                                .header(
                                    http::header::CONTENT_TYPE,
                                    ProtocolVersion::V7.content_type(),
                                )
                                .body(http_body_util::Empty::<bytes::Bytes>::new())
                                .unwrap(),
                        )
                    }
                });
                http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(connection), handler)
                    .await
                    .unwrap();
            });
        }
        connections.join_all().await;
    });
    let pools = EndpointPools::new(
        Arc::new(RequestSigner::new(None)),
        2,
        NonZeroU8::new(3).unwrap(),
    );
    let local = Arc::new(Semaphore::new(3));
    let reserve = || {
        pools
            .reserve(&record, local.clone().try_acquire_owned().unwrap())
            .unwrap()
    };
    let first = reserve().unwrap();
    let second = reserve().unwrap();
    assert!(reserve().is_none());
    timeout(Duration::from_secs(5), async {
        for (permit, expected) in [(&first, 0), (&second, 1), (&first, 0)] {
            let mut stream = permit
                .open("/invoke/test/end", record.version, vec![])
                .await
                .unwrap();
            stream.receive_headers().await.unwrap();
            assert_eq!(received.recv().await, Some(expected));
            assert!(stream.next_frame().await.unwrap().is_none());
        }
    })
    .await
    .unwrap();
    server.abort();
}
