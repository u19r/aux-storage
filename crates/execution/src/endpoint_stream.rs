use std::{
    collections::VecDeque,
    convert::Infallible,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use execution_provider::{
    errors::EndpointFault,
    wire::{Frame, FrameReader, ProtocolVersion},
};
use http_body_util::BodyExt;
use hyper_client::body::{Body, Frame as BodyFrame, Incoming};
use tokio::sync::mpsc;

pub(crate) struct RequestBody {
    pub(crate) initial: VecDeque<Frame>,
    pub(crate) input: Option<mpsc::Receiver<Bytes>>,
}
impl Body for RequestBody {
    type Data = Bytes;
    type Error = Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<BodyFrame<Bytes>, Infallible>>> {
        if let Some(frame) = self.initial.pop_front() {
            return Poll::Ready(Some(Ok(BodyFrame::data(frame.into_bytes()))));
        }
        match &mut self.input {
            Some(input) => input
                .poll_recv(cx)
                .map(|chunk| chunk.map(|chunk| Ok(BodyFrame::data(chunk)))),
            None => Poll::Ready(None),
        }
    }
}

pub(crate) enum ResponseBody {
    #[cfg(test)]
    Test(mpsc::Receiver<Result<Bytes, EndpointFault>>),
    Opening(hyper_util::client::legacy::ResponseFuture, ProtocolVersion),
    Hyper(Incoming),
    QuicOpening(
        Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<crate::quic_client::QuicResponse, EndpointFault>,
                    > + Send,
            >,
        >,
        ProtocolVersion,
    ),
    Quic(crate::quic_client::QuicResponse),
}

impl ResponseBody {
    pub(crate) async fn next_chunk(&mut self) -> Result<Option<Bytes>, EndpointFault> {
        match self {
            #[cfg(test)]
            Self::Test(chunks) => chunks.recv().await.transpose(),
            Self::Quic(body) => body.chunks.recv().await.transpose(),
            Self::Hyper(body) => {
                while let Some(frame) = body.frame().await {
                    if let Ok(chunk) = frame.map_err(|_| EndpointFault::Transport)?.into_data() {
                        return Ok(Some(chunk));
                    }
                }
                Ok(None)
            }
            Self::Opening(..) | Self::QuicOpening(..) => Err(EndpointFault::InvalidResponse),
        }
    }
}

pub struct EndpointStream {
    body: ResponseBody,
    reader: FrameReader,
    input: Option<mpsc::Sender<Bytes>>,
    /// Closing the request early would reset the peer's stream.
    multiplexed_duplex: bool,
}
impl EndpointStream {
    pub(crate) fn accept(body: ResponseBody, input: Option<mpsc::Sender<Bytes>>) -> Self {
        Self {
            body,
            reader: FrameReader::default(),
            input,
            multiplexed_duplex: false,
        }
    }
    pub(crate) async fn receive_headers(&mut self) -> Result<(), EndpointFault> {
        if let ResponseBody::Opening(future, protocol) = &mut self.body {
            let response = future.await.map_err(|_| EndpointFault::Transport)?;
            if !response.status().is_success() {
                return Err(EndpointFault::Status(response.status().as_u16()));
            }
            if response
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                != Some(protocol.content_type())
            {
                return Err(EndpointFault::InvalidResponse);
            }
            self.multiplexed_duplex =
                self.input.is_some() && response.version() == http::Version::HTTP_2;
            self.body = ResponseBody::Hyper(response.into_body());
        }
        if let ResponseBody::QuicOpening(future, protocol) = &mut self.body {
            let mut response = future.await?;
            let headers = response
                .headers
                .take()
                .ok_or(EndpointFault::InvalidResponse)?;
            if !headers.status().is_success() {
                return Err(EndpointFault::Status(headers.status().as_u16()));
            }
            if headers
                .headers()
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                != Some(protocol.content_type())
            {
                return Err(EndpointFault::InvalidResponse);
            }
            self.multiplexed_duplex = self.input.is_some();
            self.body = ResponseBody::Quic(response);
        }
        Ok(())
    }
    pub async fn next_frame(&mut self) -> Result<Option<Frame>, EndpointFault> {
        self.receive_headers().await?;

        loop {
            if let Some(frame) = self.reader.take_frame().map_err(frame_fault)? {
                return Ok(Some(frame));
            }
            let chunk = self.body.next_chunk().await?;
            match chunk {
                Some(chunk) => self.reader.push(chunk),
                None => {
                    return self.reader.finish().map_err(frame_fault);
                }
            }
        }
    }
    pub async fn send(&mut self, frames: Vec<Frame>) -> Result<(), EndpointFault> {
        if let Some(input) = &self.input {
            // One channel handoff for small replies from the same commit.
            // Keep single frames and large payloads zero-copy.
            if frames.len() > 1 {
                let size = frames
                    .iter()
                    .map(|frame| frame.bytes().len())
                    .sum::<usize>();
                if size <= 16 * 1024 {
                    let mut chunk = Vec::with_capacity(size);
                    for frame in frames {
                        chunk.extend_from_slice(frame.bytes());
                    }
                    return input
                        .send(chunk.into())
                        .await
                        .map_err(|_| EndpointFault::Closed);
                }
            }
            for frame in frames {
                input
                    .send(frame.into_bytes())
                    .await
                    .map_err(|_| EndpointFault::Closed)?;
            }
        }
        Ok(())
    }
    // The SDK writes its terminal message, waits for request EOF, then ends
    // the response. Dropping that response early cancels the HTTP/2 or HTTP/3
    // stream.
    pub(crate) async fn finish(&mut self) {
        if !self.multiplexed_duplex {
            return;
        }
        self.close_input();
        // The result is already durable. Never retry it on a close error or
        // let a broken peer keep an invocation slot indefinitely.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Ok(Some(chunk)) = self.body.next_chunk().await {
                if !chunk.is_empty() {
                    break;
                }
            }
        })
        .await;
    }

    pub fn close_input(&mut self) {
        self.input = None;
    }
}

pub(crate) fn frame_fault(fault: execution_provider::wire::ProtocolFault) -> EndpointFault {
    match fault {
        execution_provider::wire::ProtocolFault::OversizedFrame => EndpointFault::EntryTooLarge,
        _ => EndpointFault::InvalidResponse,
    }
}
