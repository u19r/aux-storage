use super::workflow::*;
use crate::{codec::Record, wire::Failure};

#[test]
fn promise_record_preserves_failure_metadata() {
    let failure = Failure {
        code: 409,
        message: "failed".into(),
        metadata: vec![("reason".into(), "test".into())],
    };
    let bytes = PromiseRecord(Err(failure.clone())).encode();
    assert!(PromiseRecord::decode(&bytes).unwrap().0 == Err(failure));
}
