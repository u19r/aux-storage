use storage_types::{StreamItemId, StreamName, TimestampMillis};
use stream_provider::{StreamDataType, StreamItem};

use super::user_stream::{payload, verify_appends};

#[test]
fn given_a_lost_append_reply_then_only_that_record_can_be_absent() {
    let stream = StreamName::new(b"test");
    let first = StreamItemId::default().increment();
    let second = first.increment();
    let item = |id, n| StreamItem {
        id,
        stream_name: Some(stream.clone()),
        data: payload(0, n),
        data_type: StreamDataType::Text,
        created_at: TimestampMillis::from_timestamp(0),
    };
    let calls = [vec![Some(first), None]];
    let audit = |rows: &[_]| verify_appends(&calls, rows, &stream);
    audit(&[item(first, 0)]).unwrap();
    audit(&[item(first, 0), item(second, 1)]).unwrap();
    assert!(audit(&[item(second, 1)]).is_err());
    assert!(audit(&[item(second, 0)]).is_err());
    assert!(audit(&[item(first, 0), item(first, 1)]).is_err());
    assert!(audit(&[item(second, 1), item(first, 0)]).is_err());
    let mut bad = item(second, 1);
    bad.data.pop();
    assert!(audit(&[item(first, 0), bad]).is_err());
}
