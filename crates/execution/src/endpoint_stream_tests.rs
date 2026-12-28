use std::{collections::VecDeque, future::poll_fn, pin::Pin};

use bytes::Bytes;
use hyper_client::body::Body;

use super::endpoint_stream::RequestBody;

#[tokio::test]
async fn given_request_response_when_initial_frames_end_then_body_closes() {
    let mut body = RequestBody {
        initial: VecDeque::new(),
        input: None,
    };
    assert!(
        poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn given_duplex_when_sender_closes_then_pending_body_finishes() {
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let mut body = RequestBody {
        initial: VecDeque::new(),
        input: Some(receiver),
    };
    sender.send(Bytes::from_static(b"reply")).await.unwrap();
    let chunk = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(chunk, Bytes::from_static(b"reply"));
    drop(sender);
    assert!(
        poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .is_none()
    );
}

#[tokio::test]
async fn one_receipt_sends_small_replies_together_and_keeps_large_payloads_separate() {
    use execution_provider::wire::{Frame, FrameReader};

    use crate::endpoint_stream::{EndpointStream, ResponseBody};

    let (sender, mut body) = tokio::sync::mpsc::channel(2);
    let mut stream = EndpointStream::accept(
        ResponseBody::Test(tokio::sync::mpsc::channel(1).1),
        Some(sender),
    );
    let first = Frame::run_completion_ack(1).unwrap();
    let second = Frame::run_completion_ack(2).unwrap();
    stream
        .send(vec![first.clone(), second.clone()])
        .await
        .unwrap();
    let mut reader = FrameReader::default();
    reader.push(body.try_recv().unwrap());
    for expected in [&first, &second] {
        assert_eq!(
            reader.take_frame().unwrap().unwrap().bytes(),
            expected.bytes()
        );
    }
    assert!(reader.finish().unwrap().is_none());
    let large = Frame::run_completion(3, Ok(Bytes::from(vec![0; 16384]))).unwrap();
    stream
        .send(vec![first.clone(), large.clone()])
        .await
        .unwrap();
    let single = body.try_recv().unwrap();
    let payload = body.try_recv().unwrap();
    assert_eq!(single.as_ptr(), first.bytes().as_ptr());
    assert_eq!(payload.as_ptr(), large.bytes().as_ptr());
}
