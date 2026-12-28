use crate::{
    AttributeMap, AttributeValue, TableName, WireItem,
    table_stamp::{
        TableStamp, stamp_value, verify_and_strip_attribute_map, verify_and_strip_wire_item,
    },
};

fn item(attributes: &[(&str, &str)]) -> AttributeMap {
    attributes
        .iter()
        .map(|(name, value)| ((*name).to_string(), AttributeValue::S((*value).to_string())))
        .collect()
}

/// `attributes` with the stamp of `table` added at `_tn`.
fn stamped(attributes: &[(&str, &str)], table: &str) -> AttributeMap {
    let mut item = item(attributes);
    item.insert("_tn", stamp_value(&TableName::new(table)));
    item
}

fn without_stamp(attributes: &AttributeMap) -> AttributeMap {
    let mut stripped = attributes.clone();
    stripped.remove("_tn");
    stripped
}

/// Verifies both forms and, when accepted, checks the stamp was removed.
fn verify_both(table: &TableName, attributes: &AttributeMap) -> [bool; 2] {
    let mut wire = WireItem::try_from(attributes).expect("encode item");
    let wire_accepted = verify_and_strip_wire_item(TableStamp::of(table), &mut wire).is_ok();
    if wire_accepted {
        assert_eq!(
            wire.to_attribute_map().expect("decode stripped item"),
            without_stamp(attributes)
        );
    }
    let mut map = attributes.clone();
    let map_accepted = verify_and_strip_attribute_map(TableStamp::of(table), &mut map).is_ok();
    if map_accepted {
        assert_eq!(map, without_stamp(attributes));
    }
    [wire_accepted, map_accepted]
}

#[test]
fn given_items_read_from_a_table_when_verified_then_only_its_own_stamp_or_unkeyed_rows_pass() {
    let table = TableName::new("nt_a");
    let cases = [
        (stamped(&[("pk", "P"), ("sk", "S")], "nt_a"), true),
        (stamped(&[("pk", "P"), ("sk", "S")], "nt_b"), false),
        (item(&[("pk", "P"), ("sk", "S")]), false),
        (stamped(&[("payload", "x")], "nt_a"), true),
        (stamped(&[], "nt_a"), true),
        (stamped(&[("payload", "x")], "nt_b"), false),
        (item(&[("pk", "P"), ("payload", "x")]), true),
    ];
    for (attributes, accepted) in cases {
        assert_eq!(
            verify_both(&table, &attributes),
            [accepted; 2],
            "{attributes:?}"
        );
    }
}

#[test]
fn given_spaced_wire_json_when_the_stamp_is_stripped_then_the_payload_stays_valid() {
    let table = TableName::new("sys");
    let AttributeValue::B(stamp) = stamp_value(&table) else {
        panic!("the table stamp is binary");
    };
    for json in [
        format!(r#"{{ "_tn" : {{"B":"{stamp}"}} , "pk" : {{"S":"P"}}, "sk": {{"S":"S"}} }}"#),
        format!(r#"{{ "pk" : {{"S":"P"}} , "_tn" : {{"B":"{stamp}"}} , "sk": {{"S":"S"}} }}"#),
        format!(r#"{{ "pk" : {{"S":"P"}}, "sk": {{"S":"S"}} , "_tn" : {{"B":"{stamp}"}} }}"#),
    ] {
        let mut wire = WireItem::dynamo_json(json.as_bytes().to_vec());
        verify_and_strip_wire_item(TableStamp::of(&table), &mut wire).expect("stamp of sys");
        assert_eq!(
            wire.to_attribute_map().expect("decode stripped item"),
            item(&[("pk", "P"), ("sk", "S")]),
            "{json}"
        );
    }
}

#[test]
fn given_a_stamp_that_is_not_the_binary_identity_when_verified_then_it_is_rejected() {
    let table = TableName::new("sys");
    for stamp in [
        AttributeValue::N("1".to_string()),
        AttributeValue::S("sys".to_string()),
        AttributeValue::B("not base64".to_string()),
    ] {
        let mut attributes = item(&[("pk", "P"), ("sk", "S")]);
        attributes.insert("_tn", stamp);
        assert_eq!(verify_both(&table, &attributes), [false; 2]);
    }
}

#[test]
fn given_a_table_arn_when_stamped_then_the_stamp_is_the_table_names_identity() {
    let arn = TableName::new("arn:aws:dynamodb:us-east-1:123456789012:table/nt_a");
    assert_eq!(stamp_value(&arn), stamp_value(&TableName::new("nt_a")));
    let AttributeValue::B(encoded) = stamp_value(&arn) else {
        panic!("the table stamp is binary");
    };
    assert_eq!(
        crate::dynamodb_binary::decode_base64_string(&encoded).map(|bytes| bytes.len()),
        Ok(8)
    );
    let attributes = stamped(&[("pk", "P"), ("sk", "S")], "nt_a");
    assert_eq!(verify_both(&arn, &attributes), [true; 2]);
}
