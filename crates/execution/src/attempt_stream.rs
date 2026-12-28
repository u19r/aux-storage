use execution_provider::{
    errors::EndpointFault,
    execution_run::RunEvent,
    wire::{Frame, HandlerMessage, WireMessage},
};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender},
    task::JoinHandle,
};

use crate::endpoint_stream::{EndpointStream, frame_fault};

/// The two directions of one attempt.
pub(crate) enum AttemptStream {
    Endpoint(Box<EndpointStream>),
    Hosted(HostedStream),
}

/// A handler in this process. Its task keeps a slow poll away from the lease.
pub(crate) struct HostedStream {
    pub(crate) messages: UnboundedReceiver<WireMessage>,
    /// Dropping this asks the handler to suspend.
    pub(crate) input: Option<UnboundedSender<Vec<Frame>>>,
    pub(crate) task: JoinHandle<()>,
}

impl Drop for HostedStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl From<EndpointStream> for AttemptStream {
    fn from(stream: EndpointStream) -> Self {
        Self::Endpoint(Box::new(stream))
    }
}

impl AttemptStream {
    pub(crate) async fn next_event(&mut self) -> RunEvent {
        match self {
            Self::Endpoint(stream) => RunEvent::Frame(stream.next_frame().await),
            Self::Hosted(stream) => match stream.messages.recv().await {
                Some(message) => match HandlerMessage::try_from(message) {
                    Ok(message) => RunEvent::Message(Box::new(message)),
                    Err(fault) => RunEvent::Frame(Err(frame_fault(fault))),
                },
                None => RunEvent::Frame(Ok(None)),
            },
        }
    }

    pub(crate) async fn send(&mut self, frames: Vec<Frame>) -> Result<(), EndpointFault> {
        match self {
            Self::Endpoint(stream) => stream.send(frames).await,
            Self::Hosted(stream) => match &stream.input {
                Some(input) => input.send(frames).map_err(|_| EndpointFault::Closed),
                None => Ok(()),
            },
        }
    }

    pub(crate) fn close_input(&mut self) {
        match self {
            Self::Endpoint(stream) => stream.close_input(),
            Self::Hosted(stream) => stream.input = None,
        }
    }

    pub(crate) async fn finish(&mut self) {
        if let Self::Endpoint(stream) = self {
            stream.finish().await;
        }
    }
}
