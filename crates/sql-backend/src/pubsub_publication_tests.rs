use storage_types::{AttemptFailure, ConflictCause, MissExpectation, PhysicalWriteMiss};

use super::pubsub_publication::*;

#[test]
fn given_existing_identity_when_expect_insert_then_absent_miss() {
    let error = expect_insert(0).unwrap_err();
    assert_eq!(
        error.attempt_failure(),
        Some(&AttemptFailure::Conflict(ConflictCause::WriteMiss(
            PhysicalWriteMiss {
                record: "pubsub_publish_identity",
                expected: MissExpectation::Absent,
            }
        )))
    );
}

#[test]
fn given_full_u64_positions_when_encoded_then_order_and_values_are_preserved() {
    let values = [0, 1, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX];
    for value in values {
        assert_eq!(decode_position(position(value)).unwrap(), value);
    }
    let bytes = values.map(|value| match position(value) {
        crate::SqlValue::Blob(bytes) => bytes,
        _ => panic!("position must be bytes"),
    });
    assert!(bytes.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(decode_position(crate::SqlValue::Blob(vec![0])).is_err());
}
