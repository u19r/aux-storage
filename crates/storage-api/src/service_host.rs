//! Bind all configured sockets before accepting traffic. A failure stops the
//! entire set.

use std::{
    future::{Future, IntoFuture, poll_fn},
    net::SocketAddr,
    time::Duration,
};

use axum::Router;
use storage_types::{StorageError, StorageResult};
use tokio::{
    net::TcpListener,
    sync::oneshot,
    task::{JoinError, JoinSet},
};

use crate::service::await_shutdown_signal;

pub(crate) enum ListenerTransport {
    Tcp,
    Quic {
        certificate_file: String,
        private_key_file: String,
    },
}

pub(crate) struct ListenerSpec {
    pub address: SocketAddr,
    pub router: Router,
    pub transport: ListenerTransport,
}

pub(crate) struct BoundListener {
    #[cfg(test)]
    pub address: SocketAddr,
    server: std::pin::Pin<Box<dyn Future<Output = std::io::Result<()>> + Send>>,
    shutdown: oneshot::Sender<()>,
}

impl BoundListener {
    async fn tcp(address: SocketAddr, router: Router) -> StorageResult<Self> {
        let socket = TcpListener::bind(address)
            .await
            .map_err(|_| StorageError::internal("failed to bind HTTP listener"))?;
        #[cfg(test)]
        let address = socket
            .local_addr()
            .map_err(|_| StorageError::internal("cannot read HTTP listener address"))?;
        let (shutdown, stop) = oneshot::channel();
        let server = axum::serve(socket, router)
            .with_graceful_shutdown(async move {
                let _ = stop.await;
            })
            .into_future();
        Ok(Self {
            #[cfg(test)]
            address,
            server: Box::pin(server),
            shutdown,
        })
    }
}

pub(crate) async fn bind_listeners(specs: Vec<ListenerSpec>) -> StorageResult<Vec<BoundListener>> {
    if specs.is_empty() {
        return Err(StorageError::validation("missing primary HTTP listener"));
    }
    let mut listeners = Vec::with_capacity(specs.len());
    for spec in specs {
        listeners.push(match spec.transport {
            ListenerTransport::Tcp => BoundListener::tcp(spec.address, spec.router).await?,
            ListenerTransport::Quic {
                certificate_file,
                private_key_file,
            } => {
                let endpoint =
                    crate::quic_listener::bind(spec.address, &certificate_file, &private_key_file)?;
                let (shutdown, stop) = oneshot::channel();
                BoundListener {
                    #[cfg(test)]
                    address: endpoint
                        .local_addr()
                        .map_err(|_| StorageError::internal("cannot read QUIC listener address"))?,
                    server: Box::pin(crate::quic_listener::serve(endpoint, spec.router, stop)),
                    shutdown,
                }
            }
        });
    }
    Ok(listeners)
}

pub(super) async fn serve(
    listeners: Vec<BoundListener>,
    run_services: impl Future<Output = StorageResult<()>>,
    shutdown_grace: Duration,
    execution: Option<std::sync::Arc<execution::ExecutionService>>,
) -> StorageResult<()> {
    let mut servers = Servers::start(listeners);
    let result = tokio::select! {
        () = await_shutdown_signal(shutdown_grace) => Ok(()),
        Some(result) = servers.tasks.join_next() => server_result(result),
        result = async {
            for ready in servers.ready.drain(..) {
                wait_for_listener(ready).await?;
            }
            run_services.await
        } => result,
    };
    // Stop accepting requests before yielding owned executions. Existing HTTP
    // requests may wait for those executions, so drain them after yielding.
    servers.shutdown.clear();
    if let Some(service) = execution {
        service.shutdown().await;
    }
    let drained = servers.stop().await;
    result.and(drained)
}

struct Servers {
    tasks: JoinSet<std::io::Result<()>>,
    ready: Vec<oneshot::Receiver<()>>,
    shutdown: Vec<oneshot::Sender<()>>,
}

impl Servers {
    fn start(listeners: Vec<BoundListener>) -> Self {
        let mut shutdown = Vec::with_capacity(listeners.len());
        let mut tasks = JoinSet::new();
        let mut ready = Vec::with_capacity(listeners.len());
        for listener in listeners {
            let (ready_tx, ready_rx) = oneshot::channel();
            ready.push(ready_rx);
            shutdown.push(listener.shutdown);
            let mut server = listener.server;
            tasks.spawn(async move {
                let mut ready_tx = Some(ready_tx);
                poll_fn(move |cx| poll_server_with_readiness(server.as_mut(), &mut ready_tx, cx))
                    .await
            });
        }
        Self {
            tasks,
            ready,
            shutdown,
        }
    }

    async fn stop(mut self) -> StorageResult<()> {
        drop(self.shutdown);
        let mut result = Ok(());
        while let Some(joined) = self.tasks.join_next().await {
            result = result.and(server_result(joined));
        }
        result
    }
}

fn server_result(result: Result<std::io::Result<()>, JoinError>) -> StorageResult<()> {
    result
        .map_err(|_| StorageError::internal("HTTP server task failed"))?
        .map_err(|_| StorageError::internal("HTTP server failed"))
}

pub(crate) async fn wait_for_listener(ready: oneshot::Receiver<()>) -> StorageResult<()> {
    ready
        .await
        .map_err(|_| StorageError::internal("storage-api server stopped before listener readiness"))
}

pub(crate) fn poll_server_with_readiness<F>(
    mut server: std::pin::Pin<&mut F>,
    ready_tx: &mut Option<oneshot::Sender<()>>,
    cx: &mut std::task::Context<'_>,
) -> std::task::Poll<F::Output>
where
    F: Future + ?Sized,
{
    let result = server.as_mut().poll(cx);
    if result.is_pending() {
        if let Some(ready_tx) = ready_tx.take() {
            let _ = ready_tx.send(());
        }
    } else {
        let _ = ready_tx.take();
    }
    result
}
