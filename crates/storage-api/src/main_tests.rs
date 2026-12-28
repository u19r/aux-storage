use axum::{Router, routing::get};
use storage_types::{StorageEnum, context::WrappedError as _};
use tokio::net::TcpListener;

use crate::{
    service::runtime_worker_threads,
    service_host::{
        ListenerSpec, ListenerTransport, bind_listeners, poll_server_with_readiness, serve,
        wait_for_listener,
    },
};

fn listener(router: Router) -> ListenerSpec {
    ListenerSpec {
        address: "127.0.0.1:0".parse().unwrap(),
        router,
        transport: ListenerTransport::Tcp,
    }
}

#[tokio::test]
async fn dedicated_listener_serves_only_its_router_and_both_drain() {
    let listeners = bind_listeners(vec![
        listener(Router::new().route("/primary", get(|| async { "primary" }))),
        listener(Router::new().route("/admin", get(|| async { "admin" }))),
    ])
    .await
    .unwrap();
    let primary = listeners[0].address;
    let admin = listeners[1].address;
    let startup = async {
        let client = reqwest::Client::new();
        for (address, own, other) in [(primary, "primary", "admin"), (admin, "admin", "primary")] {
            let response = client
                .get(format!("http://{address}/{own}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.text().await.unwrap(), own);
            let response = client
                .get(format!("http://{address}/{other}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        }
        Ok(())
    };
    serve(listeners, startup, std::time::Duration::ZERO, None)
        .await
        .unwrap();
    for address in [primary, admin] {
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
    }
}

#[tokio::test]
async fn failed_deferred_startup_stops_every_server_before_returning_error() {
    let listeners = bind_listeners(vec![listener(Router::new()), listener(Router::new())])
        .await
        .unwrap();
    let addresses = [listeners[0].address, listeners[1].address];
    let startup = async {
        for address in addresses {
            tokio::net::TcpStream::connect(address).await.unwrap();
        }
        Err(storage_types::StorageError::internal(
            "readiness check failed",
        ))
    };
    let error = serve(listeners, startup, std::time::Duration::ZERO, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("readiness check failed"));
    for address in addresses {
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
    }
}

#[tokio::test]
async fn failed_dedicated_bind_releases_the_primary_socket() {
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = primary.local_addr().unwrap();
    drop(primary);
    let specs = vec![
        ListenerSpec {
            address,
            ..listener(Router::new())
        },
        ListenerSpec {
            address: occupied.local_addr().unwrap(),
            ..listener(Router::new())
        },
    ];
    assert!(bind_listeners(specs).await.is_err());
    let _rebound = TcpListener::bind(address).await.unwrap();
}

#[tokio::test]
async fn failed_server_does_not_signal_listener_readiness() {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let server_task = tokio::spawn(async move {
        let mut server =
            Box::pin(async { Err::<(), std::io::Error>(std::io::Error::other("server failed")) });
        let mut ready_tx = Some(ready_tx);
        std::future::poll_fn(move |cx| {
            poll_server_with_readiness(server.as_mut(), &mut ready_tx, cx)
        })
        .await
    });

    let error = wait_for_listener(ready_rx)
        .await
        .expect_err("failed server must be reported before startup action");
    let StorageEnum::InternalServerError { message } = error.to_enum() else {
        panic!("unexpected readiness error: {error:?}");
    };
    assert!(
        message.contains("stopped before listener readiness"),
        "unexpected readiness error: {message}"
    );
    assert!(server_task.await.expect("server task join").is_err());
}

#[test]
fn given_configured_worker_threads_when_runtime_is_sized_then_the_setting_wins() {
    assert_eq!(runtime_worker_threads(std::num::NonZeroUsize::new(3)), 3);
    assert_eq!(
        runtime_worker_threads(None),
        std::thread::available_parallelism().map_or(1, usize::from)
    );
}

#[cfg(not(feature = "tokio-console"))]
#[test]
fn given_tokio_console_without_its_feature_when_starting_then_rejected() {
    let error = crate::service::require_tokio_console_build(&config::RuntimeFeatures {
        tokio_console: true,
        ..Default::default()
    })
    .expect_err("console needs its build feature");

    assert!(
        error
            .to_string()
            .contains("features.runtime.tokio_console requires the tokio-console build feature"),
        "{error}"
    );
    assert!(
        crate::service::require_tokio_console_build(&config::RuntimeFeatures::default()).is_ok()
    );
}
