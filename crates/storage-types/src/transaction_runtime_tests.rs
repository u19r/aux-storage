use std::collections::HashMap;

use alloc_counter::AllocationGuard;

use crate::{
    AttributeDefinition, AttributeValue, KeyAttributeType, KeyAttributes, KeySchemaElement,
    KeyType, StorageEnum, StorageResult, StoredTableInfo, TableName, TableStatus, TimestampMillis,
    constants_tests::TRANSACTION_RUNTIME_FINGERPRINT_ITERATIONS, context::WrappedError as _,
    normalize_dynamodb_number_for_write, preflight_transact_put_item_key_with_table_info,
    preflight_transact_write_key_with_table_info, transact_put_item_key_fingerprint,
    validate_no_duplicate_transact_item_keys, validate_transact_key_with_unresolved_attributes,
};

#[test]
fn transaction_key_preflight_normalizes_equivalent_number_fingerprints() {
    let table_info = number_table_info();
    let put_preflight = preflight_transact_put_item_key_with_table_info(
        &table_info,
        &HashMap::from([
            ("pk".to_string(), AttributeValue::N("1E-130".to_string())),
            ("sk".to_string(), AttributeValue::N("1".to_string())),
        ]),
    )
    .expect("put preflight");
    let delete_preflight = preflight_transact_write_key_with_table_info(
        &table_info,
        &KeyAttributes::from(HashMap::from([
            (
                "pk".to_string(),
                AttributeValue::N(
                    "0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001"
                        .to_string(),
                ),
            ),
            ("sk".to_string(), AttributeValue::N("1".to_string())),
        ])),
    )
    .expect("delete preflight");

    let error = validate_no_duplicate_transact_item_keys(&[put_preflight, delete_preflight])
        .expect_err("equivalent number keys should be duplicate transaction targets");

    let StorageEnum::Validation { message, .. } = error.to_enum() else {
        panic!("expected validation error, got {error:?}");
    };
    assert_eq!(
        message,
        "Transaction request cannot include multiple operations on one item"
    );
}

#[test]
fn transaction_key_fingerprint_canonicalizes_equivalent_numeric_spellings() {
    let table_info = number_table_info();
    let fingerprint = |pk: &str, sk: &str| {
        transact_put_item_key_fingerprint(
            &table_info,
            &HashMap::from([
                ("pk".to_string(), AttributeValue::N(pk.to_string())),
                ("sk".to_string(), AttributeValue::N(sk.to_string())),
            ]),
        )
        .expect("transaction key fingerprint")
    };

    assert_eq!(fingerprint("1", "-0"), fingerprint("1.0", "0"));
    assert_eq!(fingerprint("1.0", "0"), fingerprint("1E0", "0E0"));
}

#[test]
fn transaction_key_fingerprint_rejects_invalid_numeric_keys() {
    let table_info = number_table_info();
    let error = transact_put_item_key_fingerprint(
        &table_info,
        &HashMap::from([
            ("pk".to_string(), AttributeValue::N("1E126".to_string())),
            ("sk".to_string(), AttributeValue::N("1".to_string())),
        ]),
    )
    .expect_err("out-of-range transaction key should fail");

    assert!(error.to_string().contains("Invalid numeric key"));
}

#[test]
fn read_sequence_key_validation_checks_concrete_components_when_one_is_unresolved() {
    let table_info = number_table_info();
    let key = KeyAttributes::from(HashMap::from([
        (
            "pk".to_string(),
            AttributeValue::S("planner-owned-input".to_string()),
        ),
        ("sk".to_string(), AttributeValue::N("1E-131".to_string())),
    ]));

    let error = validate_transact_key_with_unresolved_attributes(&table_info, &key, &["pk"])
        .expect_err(
            "concrete invalid numeric components must not be hidden by an unresolved input",
        );

    assert!(error.to_string().contains("supported range"));
}

#[test]
fn read_sequence_key_validation_does_not_treat_a_literal_marker_as_unresolved() {
    let table_info = number_table_info();
    let key = KeyAttributes::from(HashMap::from([
        (
            "pk".to_string(),
            AttributeValue::S("__aux_read_sequence_input__pk".to_string()),
        ),
        ("sk".to_string(), AttributeValue::N("1".to_string())),
    ]));

    let error = validate_transact_key_with_unresolved_attributes(&table_info, &key, &[])
        .expect_err("client literals must use the ordinary schema/type validator");

    assert_eq!(
        error.to_string(),
        "The provided key element does not match the schema"
    );
}

#[test]
fn transaction_put_key_fingerprint_avoids_temporary_key_map_and_json_allocations_tests() {
    let table_info = number_table_info();
    let item = fingerprint_item();
    let legacy = measure_fingerprint_allocations(
        "transaction_key_fingerprint_legacy_json",
        "legacy",
        || legacy_transact_put_item_key_fingerprint(&table_info, &item),
    );
    let optimized = measure_fingerprint_allocations(
        "transaction_key_fingerprint_schema_ordered",
        "optimized",
        || transact_put_item_key_fingerprint(&table_info, &item),
    );

    let _ = alloc_counter::emit_report(&legacy);
    let _ = alloc_counter::emit_report(&optimized);

    assert!(
        optimized.allocation_count <= legacy.allocation_count,
        "expected schema-ordered fingerprint not to allocate more often, legacy={} optimized={}",
        legacy.allocation_count,
        optimized.allocation_count
    );
    assert!(
        optimized.allocated_bytes < legacy.allocated_bytes,
        "expected schema-ordered fingerprint to allocate fewer bytes, legacy={} optimized={}",
        legacy.allocated_bytes,
        optimized.allocated_bytes
    );
}

fn measure_fingerprint_allocations(
    test_name: &'static str,
    label: &'static str,
    mut fingerprint: impl FnMut() -> StorageResult<String>,
) -> alloc_counter::AllocationReport<'static> {
    let guard = AllocationGuard::start(module_path!(), test_name, file!(), line!(), Some(label));
    for _ in 0..TRANSACTION_RUNTIME_FINGERPRINT_ITERATIONS {
        std::hint::black_box(fingerprint().expect("fingerprint key"));
    }
    guard.finish()
}

fn legacy_transact_put_item_key_fingerprint(
    table_info: &StoredTableInfo,
    item: &HashMap<String, AttributeValue>,
) -> StorageResult<String> {
    let mut key = KeyAttributes::with_capacity(table_info.key_schema.len());
    for key_schema in &table_info.key_schema {
        let value = item.get(&key_schema.attribute_name).expect("key attribute");
        key.insert(
            key_schema.attribute_name.clone(),
            match value {
                AttributeValue::N(number) => {
                    AttributeValue::N(normalize_dynamodb_number_for_write(number).into_owned())
                }
                value => value.clone(),
            },
        );
    }
    let key_json = key.canonical_dynamo_json().expect("canonical key json");
    Ok(format!(
        "{}\t{}",
        table_info.table_name.dynamodb_resource_name(),
        key_json
    ))
}

fn fingerprint_item() -> HashMap<String, AttributeValue> {
    HashMap::from([
        ("pk".to_string(), AttributeValue::N("1.23E4".to_string())),
        ("sk".to_string(), AttributeValue::N("9.87E-2".to_string())),
        ("payload".to_string(), AttributeValue::S("x".repeat(1024))),
    ])
}

fn number_table_info() -> StoredTableInfo {
    StoredTableInfo {
        table_name: TableName::new("transaction_runtime_number_keys"),
        table_status: TableStatus::Active,
        created_at: TimestampMillis::now(),
        max_indexers: crate::MaxIndexers::ZERO,
        attribute_definitions: vec![
            AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: KeyAttributeType::N,
            },
            AttributeDefinition {
                attribute_name: "sk".to_string(),
                attribute_type: KeyAttributeType::N,
            },
        ],
        key_schema: vec![
            KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".to_string(),
                key_type: KeyType::Range,
            },
        ],
        global_secondary_indexes: None,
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
fn given_two_base64_spellings_of_one_binary_key_then_the_fingerprints_match() {
    let mut table_info = number_table_info();
    for definition in &mut table_info.attribute_definitions {
        definition.attribute_type = KeyAttributeType::B;
    }
    let fingerprint = |pk: &str| {
        transact_put_item_key_fingerprint(
            &table_info,
            &HashMap::from([
                ("pk".to_string(), AttributeValue::B(pk.to_string())),
                ("sk".to_string(), AttributeValue::B("YQ==".to_string())),
            ]),
        )
        .expect("binary key fingerprint")
    };
    assert_eq!(fingerprint("YQ=="), fingerprint("YQ"));
    assert_ne!(fingerprint("YQ"), fingerprint("Yg"));
}

#[test]
fn given_an_extra_key_attribute_when_transact_get_is_preflighted_then_it_cancels_with_schema_error()
{
    let table_info = number_table_info();
    let item: crate::TransactGetItem = serde_json::from_value(serde_json::json!({"Get": {
        "TableName": table_info.table_name.to_string(),
        "Key": {"pk": {"N": "1"}, "sk": {"N": "2"}, "color": {"S": "blue"}}
    }}))
    .expect("transact get member");
    let preflight = crate::preflight_transact_get_item_key_with_table_info(&item, &table_info)
        .expect("item cancellation reason");
    let reason = preflight.validation_reason.expect("validation reason");
    assert_eq!(
        reason.message.as_deref(),
        Some("The provided key element does not match the schema")
    );
}
