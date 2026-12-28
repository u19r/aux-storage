use storage_types::{StreamItemId, StreamName, TimestampMillis};

use crate::{StreamDataType, StreamRowValue, decode_stream_item_row};

#[test]
fn given_opaque_tags_when_user_rows_round_trip_then_payloads_are_never_interpreted_as_history() {
    for tag in [
        StreamDataType::Binary,
        StreamDataType::Json,
        StreamDataType::Text,
        StreamDataType::DynamoDbJson,
        StreamDataType::DeleteMarker,
        StreamDataType::StreamPointer,
    ] {
        let name = StreamName::new(b"opaque");
        let payload = b"arbitrary bytes, not a history record".to_vec();
        let created_at = TimestampMillis::from_timestamp(1_800_000_000_000);
        let row = StreamRowValue::new(name.clone(), payload.clone(), tag, created_at);
        let id = StreamItemId::random();
        let item = decode_stream_item_row(&name, id, &row.to_bytes().unwrap()).unwrap();
        assert_eq!(item.id, id);
        assert_eq!(item.stream_name, Some(name));
        assert_eq!(item.data, payload);
        assert_eq!(item.data_type, tag);
        assert_eq!(item.created_at, created_at);
    }
}

#[test]
fn given_different_stream_addresses_when_encoding_rows_then_only_the_address_selects_identity() {
    let created_at = TimestampMillis::from_timestamp(1_800_000_000_000);
    let first = StreamName::new(b"first");
    let second = StreamName::new(b"a much longer second stream");
    let bytes = StreamRowValue::new(
        first.clone(),
        vec![0, 255, 1],
        StreamDataType::Binary,
        created_at,
    )
    .to_bytes()
    .unwrap();
    let other = StreamRowValue::new(
        second.clone(),
        vec![0, 255, 1],
        StreamDataType::Binary,
        created_at,
    )
    .to_bytes()
    .unwrap();
    assert_eq!(bytes, other);
    assert_eq!(bytes.len(), 17 + 3);
    assert_eq!(&bytes[..4], b"ASR2");
    let id = StreamItemId::random();
    for stream in [first, second] {
        let decoded = decode_stream_item_row(&stream, id, &bytes).unwrap();
        assert_eq!(decoded.stream_name, Some(stream));
        assert_eq!(decoded.id, id);
        assert_eq!(decoded.data, [0, 255, 1]);
    }
}

#[test]
fn given_malformed_stream_rows_when_decoding_then_formats_types_and_lengths_are_rejected() {
    let stream = StreamName::new(b"stream");
    let id = StreamItemId::random();
    let bytes = StreamRowValue::new(
        stream.clone(),
        vec![0, 255],
        StreamDataType::Binary,
        TimestampMillis::from_timestamp(1_800_000_000_000),
    )
    .to_bytes()
    .unwrap();
    for length in 0..17 {
        assert!(decode_stream_item_row(&stream, id, &bytes[..length]).is_err());
    }
    let mut malformed = bytes.clone();
    malformed[..4].copy_from_slice(b"ASR1");
    assert!(decode_stream_item_row(&stream, id, &malformed).is_err());
    malformed = bytes.clone();
    malformed[4] = 255;
    assert!(decode_stream_item_row(&stream, id, &malformed).is_err());
    for length in [0, 1, 3, u32::MAX] {
        malformed = bytes.clone();
        malformed[13..17].copy_from_slice(&length.to_be_bytes());
        assert!(decode_stream_item_row(&stream, id, &malformed).is_err());
    }
    malformed = bytes;
    malformed.push(0);
    assert!(decode_stream_item_row(&stream, id, &malformed).is_err());
}

#[test]
fn given_owned_append_data_when_preparing_retries_then_the_allocation_is_shared() {
    let data = vec![7; 1024];
    let allocation = data.as_ptr();
    let input = crate::UserStreamAppend::try_new(
        data,
        None,
        TimestampMillis::from_timestamp(1_800_000_000_000),
    )
    .unwrap();
    assert_eq!(input.data().as_ptr(), allocation);
    let retry = input.clone();
    drop(input);
    assert_eq!(retry.data().as_ptr(), allocation);
    assert_eq!(retry.data(), vec![7; 1024]);
}
