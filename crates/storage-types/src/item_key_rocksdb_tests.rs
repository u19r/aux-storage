use crate::{AttributeMap, AttributeValue, IndexName, ItemKey, TableKey, TableName};

fn expected_key_part(hash_key: &AttributeValue, range_key: Option<&AttributeValue>) -> Vec<u8> {
    let hash_bytes = ItemKey::serialize_attribute_value_to_bytes(hash_key).expect("hash bytes");
    let mut parts = Vec::with_capacity(2 + hash_bytes.len());
    let length = u16::try_from(hash_bytes.len()).expect("Dynamo key length");
    parts.extend_from_slice(&length.to_be_bytes());
    parts.extend_from_slice(&hash_bytes);
    if let Some(range_key) = range_key {
        let range_bytes =
            ItemKey::serialize_attribute_value_to_bytes(range_key).expect("range bytes");
        parts.extend_from_slice(&range_bytes);
    }
    parts
}

#[test]
fn given_mixed_key_values_when_serialized_then_direct_bytes_match_ordered_shape() {
    let cases = [
        (
            AttributeValue::S("tenant/42".to_string()),
            Some(AttributeValue::N("-1.250E+3".to_string())),
        ),
        (
            AttributeValue::B("AAECAwQF".to_string()),
            Some(AttributeValue::S("partition\0suffix".to_string())),
        ),
        (AttributeValue::N("0".to_string()), None),
    ];

    for (hash_key, range_key) in cases {
        let candidate = TableKey::new(
            TableName::new("orders"),
            hash_key.clone(),
            range_key.clone(),
        )
        .sorted_storage_suffix()
        .expect("candidate key bytes");
        assert_eq!(candidate, expected_key_part(&hash_key, range_key.as_ref()));
    }
}

#[test]
fn given_invalid_rocksdb_key_value_when_serialized_then_validation_error_is_preserved() {
    let invalid = AttributeValue::M(AttributeMap::new());
    let error = TableKey::new(
        TableName::new("orders"),
        AttributeValue::S("tenant/42".to_string()),
        Some(invalid),
    )
    .sorted_storage_suffix()
    .expect_err("maps are not key values");

    assert_eq!(
        error.to_string(),
        "Item key validation error: Only S, N, and B types are supported for keys"
    );
}

#[test]
fn binary_key_bytes_follow_decoded_order_and_preserve_prefixes() {
    let values = ["AA==", "AAA=", "AQAC", "fw==", "gA==", "/w=="];
    let encoded = values
        .iter()
        .map(|value| {
            ItemKey::serialize_attribute_value_to_bytes(&AttributeValue::B((*value).into()))
                .expect("binary key")
        })
        .collect::<Vec<_>>();
    assert_eq!(
        encoded,
        vec![
            vec![0],
            vec![0, 0],
            vec![1, 0, 2],
            vec![127],
            vec![128],
            vec![255]
        ]
    );
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(
        ItemKey::serialize_attribute_value_to_bytes(&AttributeValue::B("not-base64".into()))
            .is_err()
    );
}

#[test]
fn gsi_range_key_terminator_keeps_binary_prefix_before_its_extension() {
    let table = TableName::new("binary-gsi-order");
    let index = IndexName::new("by_binary");
    let table_key = TableKey::new(
        table.clone(),
        AttributeValue::B("AQ==".into()),
        Some(AttributeValue::B("Ag==".into())),
    );
    let suffix = |binary: &str| {
        ItemKey::index_key(
            table.clone(),
            index.clone(),
            AttributeValue::B("Aw==".into()),
            Some(AttributeValue::B(binary.into())),
            table_key.clone(),
        )
        .sorted_storage_suffix()
        .expect("GSI key")
    };
    assert!(suffix("AA==") < suffix("AAA="));
    assert!(suffix("fw==") < suffix("gA=="));
    assert!(suffix("gA==") < suffix("/w=="));
}

fn ordered_table(
    hash: crate::KeyAttributeType,
    range: crate::KeyAttributeType,
) -> crate::StoredTableInfo {
    use crate::{
        AttributeDefinition, GlobalSecondaryIndex, KeySchemaElement, KeyType, MaxIndexers,
        Projection, ProjectionType, TableStatus,
    };
    let schema = |hash: &str, range: &str| {
        vec![
            KeySchemaElement {
                attribute_name: hash.into(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: range.into(),
                key_type: KeyType::Range,
            },
        ]
    };
    crate::StoredTableInfo {
        table_name: TableName::new("ordered-source"),
        table_status: TableStatus::Active,
        created_at: 0.into(),
        max_indexers: MaxIndexers::ZERO,
        key_schema: schema("pk", "sk"),
        attribute_definitions: [("pk", hash), ("sk", range), ("gpk", range), ("gsk", hash)]
            .into_iter()
            .map(|(name, kind)| AttributeDefinition {
                attribute_name: name.into(),
                attribute_type: kind,
            })
            .collect(),
        global_secondary_indexes: Some(vec![GlobalSecondaryIndex {
            index_name: IndexName::new("by-source"),
            key_schema: schema("gpk", "gsk"),
            projection: Projection {
                projection_type: Some(ProjectionType::All),
                non_key_attributes: None,
            },
        }]),
        table_size_bytes: 0,
        item_count: 0,
        stream_specification: None,
        dynamodb_identity: None,
        stream_enabled_at: None,
        table_stream_duration: crate::StreamRetentionDuration::default(),
        deletion_protection_enabled: false,
    }
}

#[test]
fn given_native_ordered_keys_when_decoded_without_an_image_then_table_and_index_addresses_are_preserved()
 {
    use crate::KeyAttributeType;
    let values = [
        (KeyAttributeType::S, AttributeValue::S("tenant\0/é".into())),
        (KeyAttributeType::N, AttributeValue::N("-1.250E+3".into())),
        (KeyAttributeType::B, AttributeValue::B("AAEA/w==".into())),
    ];
    for (hash_kind, hash) in &values {
        for (range_kind, range) in &values {
            let table = ordered_table(*hash_kind, *range_kind);
            let primary =
                TableKey::new(table.table_name.clone(), hash.clone(), Some(range.clone()));
            let keys = [
                ItemKey::Table(primary.clone()),
                ItemKey::index_key(
                    table.table_name.clone(),
                    IndexName::new("by-source"),
                    range.clone(),
                    Some(hash.clone()),
                    primary,
                ),
            ];
            for key in keys {
                let encoded = key.sorted_storage_suffix().unwrap();
                let decoded =
                    ItemKey::from_sorted_storage_suffix(&table, key.index_id(), &encoded).unwrap();
                assert_eq!(decoded.sorted_storage_suffix().unwrap(), encoded);
            }
        }
    }
}

#[test]
fn given_native_hash_only_keys_when_decoded_then_the_table_tie_and_absent_range_are_preserved() {
    let mut table = ordered_table(crate::KeyAttributeType::S, crate::KeyAttributeType::S);
    table.key_schema.truncate(1);
    table.global_secondary_indexes.as_mut().unwrap()[0]
        .key_schema
        .truncate(1);
    let key = ItemKey::index_key(
        table.table_name.clone(),
        IndexName::new("by-source"),
        AttributeValue::S("index".into()),
        None,
        TableKey::new(
            table.table_name.clone(),
            AttributeValue::S("source".into()),
            None,
        ),
    );
    let encoded = key.sorted_storage_suffix().unwrap();
    let decoded = ItemKey::from_sorted_storage_suffix(&table, key.index_id(), &encoded).unwrap();
    assert_eq!(decoded.sorted_storage_suffix().unwrap(), encoded);
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert!(ItemKey::from_sorted_storage_suffix(&table, key.index_id(), &trailing).is_err());
    for length in 0..encoded.len() {
        assert!(
            ItemKey::from_sorted_storage_suffix(&table, key.index_id(), &encoded[..length])
                .is_err()
        );
    }
}

#[test]
fn given_malformed_native_index_escape_when_decoded_then_the_address_is_rejected() {
    let table = ordered_table(crate::KeyAttributeType::S, crate::KeyAttributeType::S);
    let key = ItemKey::index_key(
        table.table_name.clone(),
        IndexName::new("by-source"),
        AttributeValue::S("index".into()),
        Some(AttributeValue::S("sort".into())),
        TableKey::new(
            table.table_name.clone(),
            AttributeValue::S("source".into()),
            Some(AttributeValue::S("row".into())),
        ),
    );
    let mut encoded = key.sorted_storage_suffix().unwrap();
    encoded[7] = 2;
    assert!(ItemKey::from_sorted_storage_suffix(&table, key.index_id(), &encoded).is_err());
}

fn make_tuple_table() -> crate::StoredTableInfo {
    let mut table = ordered_table(crate::KeyAttributeType::S, crate::KeyAttributeType::S);
    let index = &mut table.global_secondary_indexes.as_mut().expect("index")[0];
    for (name, key_type, attribute_type) in [
        ("account", crate::KeyType::Hash, crate::KeyAttributeType::N),
        (
            "position",
            crate::KeyType::Range,
            crate::KeyAttributeType::N,
        ),
        ("binary", crate::KeyType::Range, crate::KeyAttributeType::B),
    ] {
        index.key_schema.push(crate::KeySchemaElement {
            attribute_name: name.into(),
            key_type,
        });
        table
            .attribute_definitions
            .push(crate::AttributeDefinition {
                attribute_name: name.into(),
                attribute_type,
            });
    }
    table
}

fn make_tuple_item(position: &str, binary: &str) -> AttributeMap {
    [
        ("pk", AttributeValue::S("base".into())),
        ("sk", AttributeValue::S("tie".into())),
        ("gpk", AttributeValue::S("tenant".into())),
        ("account", AttributeValue::N("42".into())),
        ("gsk", AttributeValue::S("prefix\0".into())),
        ("position", AttributeValue::N(position.into())),
        ("binary", AttributeValue::B(binary.into())),
    ]
    .into_iter()
    .map(|(name, value)| (name.into(), value))
    .collect()
}

fn make_tuple_key(table: &crate::StoredTableInfo, item: &AttributeMap) -> ItemKey {
    let index = &table.global_secondary_indexes.as_ref().expect("index")[0];
    ItemKey::from_key_schema_for_index(
        table.table_name.clone(),
        &table.key_schema,
        &index.index_name,
        &index.key_schema,
        item,
    )
    .expect("key extraction")
    .expect("complete key")
}

#[test]
fn given_index_tuples_when_encoded_then_numbers_and_binary_prefixes_sort_by_component() {
    let table = make_tuple_table();
    let encoded = [("2", "AA=="), ("2", "AAA="), ("2", "AQ=="), ("10", "AA==")]
        .into_iter()
        .map(|(number, binary)| {
            make_tuple_key(&table, &make_tuple_item(number, binary))
                .sorted_storage_suffix()
                .expect("ordered key")
        })
        .collect::<Vec<_>>();
    assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    for (number, binary) in [("2", "AA=="), ("10", "AAA=")] {
        let source = make_tuple_key(&table, &make_tuple_item(number, binary));
        let bytes = source.sorted_storage_suffix().expect("ordered key");
        let index = Some(IndexName::new("by-source"));
        let decoded = ItemKey::from_sorted_storage_suffix(&table, index.as_ref(), &bytes)
            .expect("decoded tuple");
        assert_eq!(
            source.key_attributes(&table).expect("source attributes"),
            decoded.key_attributes(&table).expect("decoded attributes")
        );
        let token = source.next_page_token().expect("token");
        let resumed = ItemKey::item_key_from_next_page_token(&token, &table, &index)
            .expect("decoded token")
            .expect("index key");
        assert_eq!(bytes, resumed.sorted_storage_suffix().expect("resumed key"));
    }
}

#[test]
fn given_single_component_index_when_encoded_then_legacy_bytes_are_preserved() {
    let table = TableName::new("legacy");
    let base = TableKey::new(table.clone(), AttributeValue::S("base".into()), None);
    let key = ItemKey::index_key(
        table,
        IndexName::new("index"),
        AttributeValue::S("partition".into()),
        Some(AttributeValue::S("sort".into())),
        base.clone(),
    );
    let mut expected = expected_key_part(&AttributeValue::S("partition".into()), None);
    for byte in b"sort" {
        expected.extend_from_slice(&[1, *byte]);
    }
    expected.push(0);
    let base = base.sorted_storage_suffix().expect("base");
    let length = u16::try_from(base.len()).expect("length");
    expected.extend_from_slice(&length.to_be_bytes());
    expected.extend_from_slice(&base);
    assert_eq!(key.sorted_storage_suffix().expect("legacy key"), expected);
}

#[test]
fn given_missing_tuple_component_when_index_key_is_built_then_the_item_is_sparse() {
    let table = make_tuple_table();
    let mut item = make_tuple_item("2", "AA==");
    item.remove("account");
    let index = &table.global_secondary_indexes.as_ref().expect("index")[0];
    assert!(
        ItemKey::from_key_schema_for_index(
            table.table_name.clone(),
            &table.key_schema,
            &index.index_name,
            &index.key_schema,
            &item
        )
        .expect("index key")
        .is_none()
    );
}

#[test]
fn given_maximum_index_tuple_when_framed_then_sort_and_base_suffix_have_bounded_size() {
    let values = crate::IndexKeyValues::try_new(
        vec![AttributeValue::S("p".repeat(crate::MAX_PARTITION_KEY_BYTES)); 4],
        vec![AttributeValue::S("\0".repeat(crate::MAX_SORT_KEY_BYTES)); 4],
    )
    .expect("maximum tuple");
    let key: ItemKey = crate::IndexKey {
        table_name: TableName::new("maximum"),
        index_id: IndexName::new("by-maximum"),
        values,
        table_key: TableKey::new(
            TableName::new("maximum"),
            AttributeValue::S("k".repeat(crate::MAX_PARTITION_KEY_BYTES)),
            Some(AttributeValue::S("s".repeat(crate::MAX_SORT_KEY_BYTES))),
        ),
    }
    .into();
    let suffix = key.sorted_storage_suffix().expect("encoded maximum");
    let partition = key.sorted_partition_suffix().expect("partition");
    let projection_suffix_bytes = 32 + suffix.len() - partition.len();
    assert_eq!(projection_suffix_bytes, 7752);
}

#[test]
fn given_group_boundaries_when_tuple_components_are_framed_then_binary_order_is_preserved() {
    use base64::Engine as _;
    let values = [
        vec![],
        vec![0],
        vec![0; 7],
        vec![0; 8],
        vec![0; 9],
        vec![0; 16],
        vec![1],
        vec![255; 24],
    ];
    let encode = |value: &[u8]| {
        let values = crate::IndexKeyValues::try_new(
            vec![AttributeValue::S("partition".into())],
            vec![
                AttributeValue::B(base64::engine::general_purpose::STANDARD.encode(value)),
                AttributeValue::S("tail".into()),
            ],
        )
        .expect("tuple");
        let key: ItemKey = crate::IndexKey {
            table_name: TableName::new("groups"),
            index_id: IndexName::new("by-groups"),
            values,
            table_key: TableKey::new(
                TableName::new("groups"),
                AttributeValue::S("base".into()),
                None,
            ),
        }
        .into();
        key.sorted_storage_suffix().expect("encoded tuple")
    };
    assert!(
        values
            .windows(2)
            .all(|pair| encode(&pair[0]) < encode(&pair[1]))
    );
}

#[test]
fn given_corrupt_tuple_padding_when_native_key_is_decoded_then_no_key_is_returned() {
    let table = make_tuple_table();
    let key = make_tuple_key(&table, &make_tuple_item("2", "AA=="));
    let mut bytes = key.sorted_storage_suffix().unwrap();
    let partition_bytes = key.sorted_partition_suffix().unwrap().len();
    // The first sort component is seven bytes. Its eighth byte is zero
    // padding, followed by a marker declaring one padding byte.
    bytes[partition_bytes + 7] = 1;
    assert!(
        ItemKey::from_sorted_storage_suffix(&table, Some(&IndexName::new("by-source")), &bytes)
            .is_err()
    );
}

#[test]
fn given_scalar_index_prefix_when_key_attributes_are_requested_then_omitted_sort_value_stays_omitted()
 {
    let table = ordered_table(crate::KeyAttributeType::S, crate::KeyAttributeType::S);
    let key = ItemKey::index_prefix(
        table.table_name.clone(),
        IndexName::new("by-source"),
        AttributeValue::S("partition".into()),
        None,
    );
    let attributes = key.key_attributes(&table).unwrap();
    assert_eq!(attributes.len(), 1);
    assert_eq!(
        attributes.get("gpk"),
        Some(&AttributeValue::S("partition".into()))
    );
    assert!(attributes.get("gsk").is_none());
}
