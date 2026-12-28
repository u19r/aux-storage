use std::borrow::Cow;

use super::WireItem;
use crate::{AttributeMap, AttributeValue, KeyAttributes};

#[test]
fn given_incomplete_image_when_keys_are_verified_then_missing_keys_remain_missing() {
    let key = KeyAttributes::from_iter([
        ("pk".into(), AttributeValue::N("100".into())),
        ("sk".into(), AttributeValue::S("sort".into())),
    ]);
    let image = WireItem::dynamo_json(br#"{"pk":{"N":"1e2"},"payload":{"S":"value"}}"#.to_vec());
    let before = serde_json::to_vec(&image).unwrap();

    assert!(!image.has_verified_keys(&key).unwrap());
    assert_eq!(serde_json::to_vec(&image).unwrap(), before);
    assert!(image.attribute_value("sk").unwrap().is_none());
}

#[test]
fn given_conflicting_or_invalid_numeric_image_when_keys_are_verified_then_verification_fails() {
    let key = KeyAttributes::from_iter([("pk".into(), AttributeValue::N("100".into()))]);
    for data in [
        br#"{"pk":{"N":"101"}}"#.as_slice(),
        br#"{"pk":{"N":"invalid"}}"#.as_slice(),
        br#"{"pk":{"S":"100"}}"#.as_slice(),
    ] {
        let image = WireItem::dynamo_json(data.to_vec());
        assert!(image.has_verified_keys(&key).is_err());
    }
}

#[test]
fn given_duplicate_json_key_when_keys_are_verified_then_ambiguous_images_are_rejected() {
    let key = KeyAttributes::from_iter([("pk".into(), AttributeValue::N("100".into()))]);
    for data in [
        br#"{"pk":{"N":"101"},"pk":{"N":"100"}}"#.as_slice(),
        br#"{"pk":{"N":"100"},"pk":{"N":"101"}}"#.as_slice(),
    ] {
        let image = WireItem::dynamo_json(data.to_vec());
        assert!(AttributeMap::try_from(&image).is_err());
        assert!(image.has_verified_keys(&key).is_err());
    }
}

#[test]
fn given_only_an_entity_alias_when_keys_are_verified_then_the_addressed_component_is_missing() {
    let key = KeyAttributes::from_iter([("created_at".into(), AttributeValue::N("100".into()))]);
    let image = WireItem::dynamo_json(br#"{"c_at":{"N":"100"}}"#.to_vec());

    assert!(!image.has_verified_keys(&key).unwrap());
}

#[test]
fn given_trailing_json_data_when_keys_are_verified_then_the_image_is_rejected() {
    let key = KeyAttributes::from_iter([("pk".into(), AttributeValue::N("100".into()))]);
    let image = WireItem::dynamo_json(br#"{"pk":{"N":"100"}} trailing"#.to_vec());

    assert!(image.has_verified_keys(&key).is_err());
}

#[test]
fn given_repeated_scalar_fields_when_read_then_last_value_is_selected() {
    let item = WireItem::dynamo_json(
        br#"{"n":{"N":"1"},"n":{"N":"2"},"b":{"BOOL":false},"b":{"BOOL":true},"s":{"S":"first"},"s":{"S":"last"},"skip":{"N":[]}} trailing"#.to_vec(),
    );
    assert_eq!(item.number_attribute_i64("n").unwrap(), Some(2));
    assert_eq!(item.bool_attribute("b").unwrap(), Some(true));
    assert_eq!(item.string_attribute("s").unwrap().as_deref(), Some("last"));

    let empty = WireItem::dynamo_json(
        br#"{"n":{"N":"1"},"n":{},"b":{"BOOL":true},"b":{},"s":{"S":"first"},"s":{}}"#.to_vec(),
    );
    assert_eq!(empty.number_attribute_i64("n").unwrap(), None);
    assert_eq!(empty.bool_attribute("b").unwrap(), None);
    assert_eq!(empty.string_attribute("s").unwrap(), None);
}

#[test]
fn given_invalid_number_before_invalid_json_when_read_then_numeric_error_is_first() {
    let item = WireItem::dynamo_json(br#"{"n":{"N":"invalid"},"later":invalid}"#.to_vec());
    let error = item.number_attribute_i64("n").unwrap_err().to_string();
    assert!(error.contains("invalid digit found in string"), "{error}");
}

#[test]
fn given_repeated_field_and_trailing_bytes_when_projected_then_saved_policies_apply() {
    let item = WireItem::dynamo_json(
        br#"{"field":{"S":"first"},"field":{"S":"last"},"skip":{"N":[]}} trailing"#.to_vec(),
    );
    let fields = ["field", "missing", "field"];
    assert_eq!(
        item.select_attribute_values(&fields).unwrap(),
        [Some(AttributeValue::S("last".into())), None, None]
    );
    assert!(item.project_attributes(&fields).is_err());
    assert!(item.attribute_value("field").is_err());
}

#[test]
fn given_repeated_raw_scalar_and_alias_when_projected_then_direct_present_values_win() {
    let item = WireItem::dynamo_json(
        br#"{"created_at":{"N":"1"},"created_at":{},"c_at":{"N":"2"}} trailing"#.to_vec(),
    );
    let fields = ["created_at", "c_at", "created_at"];
    let values = item.scalar_attributes(&fields).unwrap();
    assert_eq!(values[0].as_deref(), Some("1"));
    assert_eq!(values[1].as_deref(), Some("2"));
    assert_eq!(values[2].as_deref(), Some("2"));

    let raw = WireItem::dynamo_json(br#"{"field":{"S":"value"},"field":{}}"#.to_vec());
    let values = raw.scalar_attributes(&["field", "field"]).unwrap();
    assert_eq!(values[0].as_deref(), Some("value"));
    assert_eq!(values[1], None);
}

#[test]
fn given_six_plain_scalars_when_projected_then_aliases_and_values_borrow_without_allocating() {
    let item = WireItem::dynamo_json(
        br#"{"id":{"S":"abc"},"c_at":{"N":"14"},"data":{"B":"AQ=="},"e_at":{"N":"25"},"version":{"N":"6"}}"#
            .to_vec(),
    );
    let fields = [
        "id",
        "created_at",
        "data",
        "expires_at",
        "version",
        "missing",
    ];
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "wire_scalar_projection",
        file!(),
        line!(),
        None,
    );
    let values = item.scalar_attributes(&fields).unwrap();
    let report = guard.finish();
    assert_eq!(report.allocation_count, 0);
    assert_eq!(values.len(), fields.len());
    for (value, expected) in values.iter().zip(["abc", "14", "AQ==", "25", "6"]) {
        assert!(matches!(value, Some(Cow::Borrowed(text)) if *text == expected));
    }
    assert_eq!(values[5], None);
}

#[test]
fn given_escaped_scalar_text_when_projected_then_only_unescaped_results_borrow() {
    let item = WireItem::dynamo_json(
        br#"{"s":{"S":"a\nb"},"c_at":{"N":"\u0037"},"data":{"B":"AQ=="},"empty":{"S":null}}"#
            .to_vec(),
    );
    let values = item
        .scalar_attributes(&["s", "created_at", "data", "empty"])
        .unwrap();
    assert!(matches!(&values[0], Some(Cow::Owned(text)) if text == "a\nb"));
    assert!(matches!(&values[1], Some(Cow::Owned(text)) if text == "7"));
    assert!(matches!(values[2], Some(Cow::Borrowed("AQ=="))));
    assert_eq!(values[3], None);
    assert_eq!(item.number_attribute_i64("created_at").unwrap(), Some(7));
    assert_eq!(item.required_string_attribute("s").unwrap(), "a\nb");
}

#[test]
fn given_a_malformed_alias_when_the_direct_scalar_exists_then_the_alias_still_fails() {
    let item = WireItem::dynamo_json(br#"{"created_at":{"N":"1"},"c_at":{"N":7}}"#.to_vec());
    assert!(item.scalar_attributes(&["created_at"]).is_err());
}
