use super::primary_key_layout::{decode_suffix, encode_suffix};

#[test]
fn tuple_primary_components_preserve_bytes_and_prefixes() {
    for suffix in [b"\0\x03a\0b".as_slice(), b"\0\x03a\0bsort\0tail"] {
        let mut encoded = encode_suffix(suffix).unwrap();
        encoded.push(0x14);
        assert_eq!(decode_suffix(&encoded, suffix.len() > 5).unwrap(), suffix);
        assert!(decode_suffix(&encoded[..encoded.len() - 1], suffix.len() > 5).is_err());
    }
}

#[test]
fn given_maximum_zero_filled_keys_when_escaped_then_tuple_fits_and_sorts_correctly() {
    let mut suffix = (storage_types::MAX_PARTITION_KEY_BYTES as u16)
        .to_be_bytes()
        .to_vec();
    suffix.resize(2 + storage_types::MAX_PARTITION_KEY_BYTES, 0);
    let mut previous = Vec::new();
    for length in [1, 2, storage_types::MAX_SORT_KEY_BYTES] {
        suffix.resize(2 + storage_types::MAX_PARTITION_KEY_BYTES + length, 0);
        let key = crate::item_read::item_key_from_suffix(1, &suffix).unwrap();
        assert!(key > previous);
        assert!(key.len() < 10_000);
        assert_eq!(
            decode_suffix(
                &key[crate::constants::PRIMARY_ITEM_KEY_PREFIX_BYTES..],
                true
            )
            .unwrap(),
            suffix
        );
        previous = key;
    }
}

fn point_table(partition: &str, sort: Option<&str>) -> storage_types::BoundTableInfo {
    use serde_json::json;

    let mut fields = vec![json!({"AttributeName": "pk", "KeyType": "HASH"})];
    let mut definitions = vec![json!({"AttributeName": "pk", "AttributeType": partition})];
    if let Some(sort) = sort {
        fields.push(json!({"AttributeName": "sk", "KeyType": "RANGE"}));
        definitions.push(json!({"AttributeName": "sk", "AttributeType": sort}));
    }
    let request: storage_types::CreateTableRequest = serde_json::from_value(json!({
        "TableName": "orders",
        "AttributeDefinitions": definitions,
        "KeySchema": fields,
    }))
    .unwrap();
    let info = request
        .stored_table_info_at(storage_types::TimestampMillis::from_timestamp(0))
        .unwrap();
    storage_types::BoundTableInfo {
        history_id: 7_u32.into(),
        info: std::sync::Arc::new(info),
        binding: storage_types::TableBinding::default(),
    }
}

#[test]
fn given_primary_scalars_when_encoded_directly_then_the_write_and_read_keys_match() {
    use storage_types::{AttributeValue, ItemKey, KeyAttributes};

    let values = [
        ("S", AttributeValue::S("a\0b🌏".into())),
        ("N", AttributeValue::N("-1.250e3".into())),
        ("B", AttributeValue::B("AP8A".into())),
    ];
    for (partition_type, partition) in &values {
        for sort in std::iter::once(None).chain(values.iter().map(Some)) {
            let table = point_table(partition_type, sort.map(|(kind, _)| *kind));
            let mut key = KeyAttributes::new();
            if let Some((_, value)) = sort {
                key.insert("sk".to_owned(), value.clone());
            }
            key.insert("pk".to_owned(), partition.clone());
            let suffix =
                ItemKey::from_key_schema(table.table_name.clone(), &table.key_schema, &key)
                    .unwrap()
                    .sorted_storage_suffix()
                    .unwrap();
            let actual = crate::item_read::primary_item_key(7, &table, &key).unwrap();
            assert_eq!(
                actual,
                crate::item_read::item_key_from_suffix(7, &suffix).unwrap()
            );
            assert_eq!(
                decode_suffix(
                    &actual[crate::constants::PRIMARY_ITEM_KEY_PREFIX_BYTES..],
                    sort.is_some()
                )
                .unwrap(),
                suffix
            );
        }
    }
}

#[test]
fn given_an_invalid_key_when_encoding_a_point_read_then_it_is_rejected() {
    use storage_types::{AttributeValue, KeyAttributes};

    let table = point_table("S", Some("N"));
    let mut key = KeyAttributes::new();
    key.insert("pk".to_owned(), AttributeValue::S("partition".into()));
    assert!(crate::item_read::primary_item_key(7, &table, &key).is_err());
    key.insert("sk".to_owned(), AttributeValue::N("bad".into()));
    assert!(crate::item_read::primary_item_key(7, &table, &key).is_err());
    key.insert("sk".to_owned(), AttributeValue::N("1".into()));
    key.insert("pk".to_owned(), AttributeValue::S("x".repeat(65_536)));
    assert!(crate::item_read::primary_item_key(7, &table, &key).is_err());
}
