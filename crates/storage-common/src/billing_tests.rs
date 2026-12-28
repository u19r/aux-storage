use std::collections::HashMap;

use serde::Serializer;
use storage_types::{AttributeMap, AttributeValue, StorageResult, WireItem};

use super::billing::{
    WriteCostTally, attr_map_payload_bytes, serializable_payload_bytes, storage_payload_bytes,
    wire_items_payload_bytes,
};

#[test]
fn given_value_when_payload_is_measured_then_result_matches_json_length() {
    let value = serde_json::json!({"pk": "a"});

    let bytes = serializable_payload_bytes(&value);

    assert_eq!(bytes, serde_json::to_vec(&value).unwrap().len() as u64);
    assert_eq!(attr_map_payload_bytes(&value), bytes);
}

#[test]
fn given_empty_tally_when_subtracted_then_result_is_empty() {
    let tally = WriteCostTally::default();

    let diff = tally.subtract(&WriteCostTally::default());

    assert_eq!(diff.put_ops, 0);
    assert_eq!(diff.put_bytes, 0);
}

#[test]
fn storage_payload_measurement_matches_the_encoded_storage_format() {
    let empty: HashMap<String, AttributeValue> = HashMap::new();
    let mut nested = HashMap::new();
    nested.insert(
        "label".to_string(),
        AttributeValue::S("東京 🐈".to_string()),
    );
    let item = HashMap::from([
        (
            "unicode".to_string(),
            AttributeValue::S("café 🐈".to_string()),
        ),
        (
            "binary".to_string(),
            AttributeValue::B("AAECAw==".to_string()),
        ),
        (
            "number".to_string(),
            AttributeValue::N("1.2300e+4".to_string()),
        ),
        (
            "nested".to_string(),
            AttributeValue::M(AttributeMap::from(nested)),
        ),
        (
            "list".to_string(),
            AttributeValue::L(vec![AttributeValue::BOOL(true), AttributeValue::NULL(true)]),
        ),
    ]);
    let compressible = HashMap::from([(
        "payload".to_string(),
        AttributeValue::S("repetitive-value".repeat(700)),
    )]);
    let mut state = 0x1234_5678_u32;
    let incompressible = HashMap::from([(
        "payload".to_string(),
        AttributeValue::S(
            (0..9_000)
                .map(|_| {
                    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                    char::from(b'!' + (state % 90) as u8)
                })
                .collect(),
        ),
    )]);

    for value in [&empty, &item, &compressible, &incompressible] {
        let encoded = storage_types::storage_serde::to_bytes(value).unwrap();
        assert_eq!(storage_payload_bytes(value).unwrap(), encoded.len());
    }
}

#[test]
fn storage_payload_measurement_propagates_serialization_errors() {
    struct Invalid;

    impl serde::Serialize for Invalid {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where S: Serializer {
            Err(serde::ser::Error::custom(
                "intentional serialization failure",
            ))
        }
    }

    let measured: StorageResult<usize> = storage_payload_bytes(&Invalid);

    assert!(measured.is_err());
}

#[test]
fn wire_payload_measurement_sums_each_item_payload() {
    let items = [
        WireItem::dynamo_json(vec![1, 2]),
        WireItem::dynamo_json(vec![3, 4, 5]),
    ];

    assert_eq!(wire_items_payload_bytes(&[]), 0);
    assert_eq!(wire_items_payload_bytes(&items), 5);
}

#[test]
fn given_unprocessed_batch_members_when_measured_then_their_exact_payloads_are_subtracted() {
    let writes: Vec<storage_types::WriteRequest> = serde_json::from_value(serde_json::json!([
        {"PutRequest": {"Item": {"pk": {"S": "saved"}, "value": {"S": "東京"}}}},
        {"PutRequest": {"Item": {"pk": {"S": "unprocessed"}}}},
        {"DeleteRequest": {"Key": {"pk": {"S": "also-unprocessed"}}}}
    ]))
    .unwrap();
    let submitted = WriteCostTally::batch(writes.iter());
    let pending = WriteCostTally::batch(writes[1..].iter());
    let completed = submitted.subtract(&pending);
    assert_eq!(completed.put_ops, 1);
    assert_eq!(
        completed.put_bytes,
        writes[0].put_request.as_ref().unwrap().item.payload_len() as u64
    );
    assert_eq!((completed.delete_ops, completed.delete_bytes), (0, 0));
}
