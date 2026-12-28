use bytes::Bytes;

use super::{subscribers::Subscribers, workflow::PromiseKey};
use crate::{
    constants::{FLUSH_MAX_BYTES, NOTIFY_FANOUT_LIMIT},
    execution_address::ExecutionAddress,
    execution_id::ExecutionId,
    limiter::ObjectAddress,
    namespace::NamespaceId,
    service_definition::ServiceName,
    wire::{Failure, Frame},
};

#[test]
fn given_large_failure_metadata_when_completion_is_paged_then_pages_advance() {
    assert_pages_advance(false);
}

#[test]
fn given_large_failure_metadata_when_promise_is_paged_then_pages_advance() {
    assert_pages_advance(true);
}

fn assert_pages_advance(is_promise: bool) {
    let source = ExecutionAddress {
        namespace: NamespaceId(1),
        id: ExecutionId::from_bytes([1; 24]),
    };
    let promise = is_promise.then(|| {
        PromiseKey(
            ObjectAddress {
                namespace: source.namespace,
                scope: None,
                service: ServiceName::parse("service".into()).unwrap(),
                key: "object".into(),
            },
            "promise".into(),
        )
    });
    let result = Err(Failure {
        code: 500,
        message: "failed".into(),
        metadata: vec![("detail".into(), "x".repeat(1024 * 1024))],
    });
    let size = Frame::call_result(u32::MAX, result.clone())
        .unwrap()
        .bytes()
        .len();
    for frame in [
        Frame::attached(u32::MAX, result.clone()).unwrap(),
        Frame::promise_value(u32::MAX, result.clone()).unwrap(),
    ] {
        assert_eq!(frame.bytes().len(), size);
    }
    let mut remaining = NOTIFY_FANOUT_LIMIT;
    while remaining > 0 {
        let rows = (0..remaining)
            .map(|index| {
                let mut row = vec![index as u8; 24];
                row.extend_from_slice(&u32::MAX.to_be_bytes());
                if !is_promise {
                    row.push(0);
                }
                row.extend_from_slice(&1u64.to_be_bytes());
                Bytes::from(row)
            })
            .collect();
        let mut wave = Vec::new();
        let (_, more) =
            Subscribers::recipients(source, promise.clone(), &result, rows, &mut wave).unwrap();
        let delivered = wave.len();
        assert!(delivered > 0);
        assert!(delivered * size <= FLUSH_MAX_BYTES);
        assert_eq!(more, delivered < remaining);
        remaining -= delivered;
    }
}
