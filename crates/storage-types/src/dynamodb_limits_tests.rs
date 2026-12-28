use std::collections::HashMap;

use crate::{
    AttributeMap, AttributeValue, KeySchemaElement, KeyType, StorageEnum,
    context::WrappedError,
    dynamodb_limits::{
        dynamodb_number_size, normalize_dynamodb_number_for_write,
        validate_item_key_attributes_for_schema, validate_key_attributes_for_schema,
    },
};

#[test]
fn dynamodb_number_size_matches_decimal_and_exponent_boundaries() {
    let cases = [
        ("1.2300", 3),
        ("0.000001", 2),
        ("1E+37", 2),
        ("1E-37", 2),
        ("12300", 3),
        ("-1.2300", 4),
        ("-0.000001", 3),
        ("-1E+37", 3),
        ("+1.2300", 3),
        ("+1E+37", 2),
    ];

    for (value, expected_size) in cases {
        assert_eq!(
            dynamodb_number_size(value),
            expected_size,
            "unexpected DynamoDB item-size bytes for {value}"
        );
    }
}

#[test]
fn normalize_dynamodb_number_for_write_expands_scientific_notation() {
    let normalized = normalize_dynamodb_number_for_write("1E-130");
    assert_eq!(
        normalized,
        "0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001"
    );

    assert_eq!(normalize_dynamodb_number_for_write("-12.3E2"), "-1230");
    assert_eq!(normalize_dynamodb_number_for_write("12.3"), "12.3");
}

#[test]
fn given_nested_numbers_and_unpadded_binary_when_normalized_then_every_level_has_the_stored_form() {
    let map = |values: serde_json::Value| serde_json::from_value::<AttributeMap>(values).unwrap();
    let mut item = map(serde_json::json!({
        "pk": {"N": "1E2"}, "bin": {"B": "YQ"}, "text": {"S": "YQ"},
        "nested": {"M": {"numbers": {"NS": ["2E2", "3"]}, "bins": {"BS": ["YWI", "YWJj", "YQ=="]}}},
        "list": {"L": [{"N": "-4E-2"}, {"B": "YWI"}]}
    }));
    let stored = map(serde_json::json!({
        "pk": {"N": "100"}, "bin": {"B": "YQ=="}, "text": {"S": "YQ"},
        "nested": {"M": {"numbers": {"NS": ["200", "3"]}, "bins": {"BS": ["YWI=", "YWJj", "YQ=="]}}},
        "list": {"L": [{"N": "-0.04"}, {"B": "YWI="}]}
    }));
    assert!(item.normalize_for_write());
    assert!(item == stored);
    assert!(!item.normalize_for_write());
}

#[test]
fn validate_key_attributes_rejects_invalid_dynamodb_numbers() {
    let schema = vec![KeySchemaElement {
        attribute_name: "pk".to_string(),
        key_type: KeyType::Hash,
    }];

    for (value, expected) in [
        ("", "The parameter cannot be converted to a numeric value: "),
        (
            "999999999999999999999999999999999999999",
            "Attempting to store more than 38 significant digits in a Number",
        ),
        (
            "1E-131",
            "Number underflow. Attempting to store a number with magnitude smaller than supported \
             range",
        ),
    ] {
        let mut key = crate::KeyAttributes::new();
        key.insert("pk", AttributeValue::N(value.to_string()));

        let err = validate_key_attributes_for_schema(&schema, &key)
            .expect_err("invalid number key should fail");
        assert_validation_message(&err, expected);
    }
}

#[test]
fn validate_item_key_attributes_rejects_invalid_dynamodb_numbers() {
    let schema = vec![KeySchemaElement {
        attribute_name: "pk".to_string(),
        key_type: KeyType::Hash,
    }];
    let mut item = HashMap::new();
    item.insert(
        "pk".to_string(),
        AttributeValue::N("999999999999999999999999999999999999999".to_string()),
    );

    let err = validate_item_key_attributes_for_schema(&schema, &item)
        .expect_err("invalid number key should fail");

    assert_validation_message(
        &err,
        "Attempting to store more than 38 significant digits in a Number",
    );
}

fn assert_validation_message(err: &crate::StorageError, expected: &str) {
    let StorageEnum::Validation { message, .. } = err.to_enum() else {
        panic!("expected validation error, got {err:?}");
    };
    assert_eq!(message, expected);
}

#[test]
fn given_one_binary_member_in_two_spellings_when_validated_then_the_set_has_duplicates() {
    for count in [0, 40] {
        let mut members = (0..count)
            .map(|index| {
                use base64::Engine as _;
                base64::engine::general_purpose::STANDARD.encode(format!("member-{index}"))
            })
            .collect::<Vec<_>>();
        members.extend(["YQ==".to_string(), "YQ".to_string()]);
        let error = crate::validate_attribute_value_for_write(&AttributeValue::BS(members), "Item")
            .expect_err("duplicate binary set members");
        assert!(error.contains("contains duplicates"), "{error}");
    }
}
