//! Serves this process's handlers to the service over its endpoint protocol.
use std::{
    convert::Infallible,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use bytes::Bytes;
use execution_provider::{
    errors::{EndpointFault, ExecutionError, InvalidRequest},
    wire::{
        AttemptInput, EndpointManifest, Frame, FrameReader, MessageKind, ProtocolFault,
        ProtocolVersion, WireMessage,
    },
};
use execution_sdk::{HandlerEndpoint, HostedEndpoints};
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Either, Full, StreamBody};
use hyper::body::{Frame as BodyFrame, Incoming};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    task::JoinSet,
};

use crate::HandlerListenerSettings;

/// Time for running steps to finish after shutdown starts.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);
const MANIFEST_CONTENT_TYPE: &str = "application/vnd.restate.endpointmanifest.v4+json";

pub(crate) struct HandlerListener {
    public_url: String,
    shared: Arc<Shared>,
    accepting: Mutex<JoinSet<()>>,
}

struct Shared {
    endpoints: HostedEndpoints,
    stopping: watch::Sender<bool>,
    attempts: Mutex<JoinSet<()>>,
}

impl HandlerListener {
    pub(crate) async fn bind(settings: HandlerListenerSettings) -> Result<Self, ExecutionError> {
        let listener = TcpListener::bind(settings.bind)
            .await
            .map_err(|_| InvalidRequest::Address)?;
        let address = listener.local_addr().map_err(|_| InvalidRequest::Address)?;
        let shared = Arc::new(Shared {
            endpoints: HostedEndpoints::default(),
            stopping: watch::channel(false).0,
            attempts: Mutex::default(),
        });
        let mut accepting = JoinSet::new();
        accepting.spawn(accept(listener, shared.clone()));
        Ok(Self {
            public_url: settings.public_url.map_or_else(
                || format!("http://{address}"),
                |url| url.trim_end_matches('/').to_owned(),
            ),
            shared,
            accepting: Mutex::new(accepting),
        })
    }

    pub(crate) fn public_url(&self) -> &str {
        &self.public_url
    }

    pub(crate) fn host(&self, endpoint: &Arc<HandlerEndpoint>) -> Result<(), InvalidRequest> {
        self.shared.endpoints.host(endpoint)
    }

    /// Asks waiting handlers to suspend and gives running steps a short time.
    pub(crate) async fn shutdown(&self) {
        let mut attempts = {
            let mut attempts = self
                .shared
                .attempts
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            self.shared.stopping.send_replace(true);
            std::mem::take(&mut *attempts)
        };
        let drained = tokio::time::timeout(SHUTDOWN_GRACE, async {
            while attempts.join_next().await.is_some() {}
        });
        let _ = drained.await;
        let mut accepting = std::mem::take(
            &mut *self
                .accepting
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        accepting.shutdown().await;
    }
}

async fn accept(listener: TcpListener, shared: Arc<Shared>) {
    // Dropping this task drops its connections.
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let shared = shared.clone();
        connections.spawn(async move {
            let service = hyper::service::service_fn(move |request| {
                let shared = shared.clone();
                async move { Ok::<_, Infallible>(respond(&shared, request).await) }
            });
            let server = auto::Builder::new(TokioExecutor::new());
            let _ = server.serve_connection(TokioIo::new(stream), service).await;
        });
    }
}

type Chunks = futures::stream::BoxStream<'static, Result<BodyFrame<Bytes>, Infallible>>;
type Body = Either<Full<Bytes>, StreamBody<Chunks>>;

fn status(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(Either::Left(Full::default()));
    *response.status_mut() = status;
    response
}

async fn respond(shared: &Arc<Shared>, request: Request<Incoming>) -> Response<Body> {
    let path = request.uri().path().to_owned();
    // The hash distinguishes registrations. Any build serves its name.
    let mut parts = path.trim_start_matches('/').splitn(3, '/');
    let (Some(name), Some(_hash), Some(operation)) = (parts.next(), parts.next(), parts.next())
    else {
        return status(StatusCode::NOT_FOUND);
    };
    let Some(endpoint) = shared.endpoints.find(name) else {
        return status(StatusCode::NOT_FOUND);
    };
    let operation = operation.split('/').collect::<Vec<_>>();
    match (request.method(), operation.as_slice()) {
        (&Method::GET, ["discover"]) => discover(&endpoint),
        (&Method::GET, ["health"]) => status(StatusCode::OK),
        (&Method::POST, ["invoke", service, handler]) => {
            let (service, handler) = ((*service).to_owned(), (*handler).to_owned());
            invoke(shared, endpoint, service, handler, request)
        }
        _ => status(StatusCode::NOT_FOUND),
    }
}

fn discover(endpoint: &HandlerEndpoint) -> Response<Body> {
    let Ok(manifest) = EndpointManifest::encode(endpoint.definitions()) else {
        return status(StatusCode::INTERNAL_SERVER_ERROR);
    };
    let mut response = Response::new(Either::Left(Full::new(manifest.into())));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static(MANIFEST_CONTENT_TYPE),
    );
    headers.insert(
        "x-restate-server",
        http::HeaderValue::from_static(concat!("aux-execution-sdk/", env!("CARGO_PKG_VERSION"))),
    );
    response
}

fn invoke(
    shared: &Shared,
    endpoint: Arc<HandlerEndpoint>,
    service: String,
    handler: String,
    request: Request<Incoming>,
) -> Response<Body> {
    let version = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(ProtocolVersion::from_content_type);
    let Some(version) = version else {
        return status(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    };
    if !endpoint.hosts(&service, &handler) {
        return status(StatusCode::NOT_FOUND);
    }
    let (output, mut chunks) = mpsc::unbounded_channel::<Bytes>();
    {
        let mut attempts = shared
            .attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if *shared.stopping.borrow() {
            return status(StatusCode::SERVICE_UNAVAILABLE);
        }
        while attempts.try_join_next().is_some() {}
        let attempt = Attempt {
            endpoint,
            service,
            handler,
            version,
            stopping: shared.stopping.subscribe(),
            frames: RequestFrames {
                body: request.into_body(),
                reader: FrameReader::default(),
            },
            output,
        };
        attempts.spawn(async move {
            // The service retries an attempt whose stream ends early.
            if attempt.run().await.is_err() {
                tracing::debug!("a handler attempt lost its stream");
            }
        });
    }
    // The service waits for these headers before it sends more frames.
    let chunks: Chunks = Box::pin(futures::stream::poll_fn(move |cx| {
        chunks
            .poll_recv(cx)
            .map(|chunk| chunk.map(|chunk| Ok(BodyFrame::data(chunk))))
    }));
    let mut response = Response::new(Either::Right(StreamBody::new(chunks)));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static(version.content_type()),
    );
    response
}

struct RequestFrames {
    body: Incoming,
    reader: FrameReader,
}

impl RequestFrames {
    /// Safe to cancel: a chunk is stored before the next wait.
    async fn next(&mut self) -> Result<Option<Frame>, EndpointFault> {
        loop {
            let frame = self
                .reader
                .take_frame()
                .map_err(|_| EndpointFault::InvalidResponse)?;
            if frame.is_some() {
                return Ok(frame);
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(chunk) = frame.into_data() {
                        self.reader.push(chunk);
                    }
                }
                Some(Err(_)) => return Err(EndpointFault::Transport),
                None => return Ok(None),
            }
        }
    }

    async fn read_input(
        &mut self,
        version: ProtocolVersion,
    ) -> Result<AttemptInput, EndpointFault> {
        let start = self.next().await?.ok_or(EndpointFault::Closed)?;
        let (mut input, entries) = start
            .attempt_input(version)
            .map_err(|_| EndpointFault::InvalidResponse)?;
        for _ in 0..entries {
            let entry = self.next().await?.ok_or(EndpointFault::Closed)?;
            input.entries.push(entry);
        }
        Ok(input)
    }
}

struct Attempt {
    endpoint: Arc<HandlerEndpoint>,
    service: String,
    handler: String,
    version: ProtocolVersion,
    stopping: watch::Receiver<bool>,
    frames: RequestFrames,
    output: mpsc::UnboundedSender<Bytes>,
}

impl Attempt {
    async fn run(mut self) -> Result<(), EndpointFault> {
        let input = self.frames.read_input(self.version).await?;
        let (sender, frames) = mpsc::unbounded_channel();
        let (messages, mut produced) = mpsc::unbounded_channel();
        let handler = self
            .endpoint
            .attempt(&self.service, &self.handler, input, frames, messages)
            .map_err(|_| EndpointFault::InvalidResponse)?
            .ok_or(EndpointFault::Closed)?;
        let mut sender = Some(sender);
        let mut request_open = true;
        // This drops the handler if the service closes the stream.
        let mut handler = std::pin::pin!(handler);
        let mut running = true;
        loop {
            tokio::select! {
                biased;
                message = produced.recv() => match message {
                    Some(message) => write(&self.output, &message)?,
                    None => break,
                },
                () = &mut handler, if running => running = false,
                frame = self.frames.next(), if request_open => match (frame?, &sender) {
                    (Some(frame), Some(sender)) => {
                        // The handler can end before it reads this.
                        let _ = sender.send(vec![frame]);
                    }
                    (Some(_), None) => {}
                    (None, _) => {
                        request_open = false;
                        sender = None;
                    }
                },
                _ = self.stopping.wait_for(|stopping| *stopping), if sender.is_some() => {
                    sender = None;
                }
            }
        }
        // End the response only after the request. Ending first would reset the
        // stream before the service reads the last message.
        while request_open && self.frames.next().await?.is_some() {}
        Ok(())
    }
}

fn write(
    output: &mpsc::UnboundedSender<Bytes>,
    message: &WireMessage,
) -> Result<(), EndpointFault> {
    let encode = || -> Result<Frame, ProtocolFault> {
        let frame = message.encode_frame()?;
        // The handler already has the value of its own step.
        if message.kind() == MessageKind::ProposeRunCompletion {
            return frame.with_ack_request();
        }
        Ok(frame)
    };
    let frame = encode().map_err(|_| EndpointFault::EntryTooLarge)?;
    output
        .send(frame.into_bytes())
        .map_err(|_| EndpointFault::Closed)
}
