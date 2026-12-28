use super::message_attribute::*;

#[test]
fn given_custom_number_when_round_tripped_then_original_and_checked_decimal_survive() {
    let attribute = MessageAttribute::try_from_wire("Number.price", "5.00".to_owned()).unwrap();
    let persisted = serde_json::to_vec(&attribute).unwrap();
    let mut restored: MessageAttribute = serde_json::from_slice(&persisted).unwrap();
    restored.validate().unwrap();
    assert_eq!(restored.data_type(), "Number.price");
    assert_eq!(restored.wire_value(), "5.00");
    assert_eq!(restored.canonical_number(), Some("5"));
    assert_eq!(restored.byte_len(), 4);
    let exponent = MessageAttribute::try_from_wire("Number", "1e1".to_owned()).unwrap();
    assert_eq!(exponent.wire_value(), "1e1");
    assert_eq!(exponent.canonical_number(), Some("10"));
}

#[test]
fn given_stored_attributes_when_decoded_then_the_wire_type_and_value_round_trip() {
    for (json, declared, text) in [
        (r#"{"Type":"Number","Value":"5.00"}"#, "Number", "5.00"),
        (r#"{"Type":"String","Value":"x"}"#, "String", "x"),
        (
            r#"{"Type":"String.Array","Value":"[1,true]"}"#,
            "String.Array",
            "[1,true]",
        ),
        (r#"{"Type":"Binary","Value":"AAH/"}"#, "Binary", "AAH/"),
    ] {
        let mut attribute: MessageAttribute = serde_json::from_str(json).unwrap();
        attribute.validate().unwrap();
        assert_eq!(attribute.data_type(), declared);
        assert_eq!(attribute.wire_value(), text);
        assert_eq!(serde_json::to_string(&attribute).unwrap(), json);
    }
}

#[test]
fn given_attribute_suffix_when_checked_then_base_type_controls_validation() {
    assert!(MessageAttribute::try_from_wire("Number.price", "not-number".to_owned()).is_err());
    assert!(MessageAttribute::try_from_wire("Binary.bytes", "!".to_owned()).is_err());
    let binary = MessageAttribute::try_from_wire("Binary.bytes", "AAH/".to_owned()).unwrap();
    assert_eq!(binary.data_type(), "Binary.bytes");
    assert_eq!(binary.byte_len(), 3);
    let text = MessageAttribute::try_from_wire("String.myLabel", "x".to_owned()).unwrap();
    assert_eq!(text.data_type(), "String.myLabel");
    assert_eq!(text.wire_value(), "x");
}

#[test]
fn given_forged_checked_attribute_when_deserialized_then_invalid_representation_is_rejected() {
    for value in [
        r#"{"Type":"CheckedNumber","Value":{"original":"5.00","canonical":"6"}}"#,
        r#"{"Type":"CheckedNumber","Value":{"original":"not-number","canonical":"6"}}"#,
        r#"{"Type":"Custom","Value":{"data_type":"Bogus.label","attribute":{"Type":"String","Value":"x"}}}"#,
        r#"{"Type":"CheckedStringArray","Value":""}"#,
    ] {
        assert!(serde_json::from_str::<MessageAttribute>(value).is_err());
    }
}

#[test]
fn given_string_array_wire_text_when_saved_and_read_then_original_text_and_declared_type_survive() {
    for text in [r#"["billing",1,true,null]"#, "not-a-json-array", r#"[{}]"#] {
        let attribute = MessageAttribute::try_from_wire("String.Array", text.to_owned()).unwrap();
        let stored = serde_json::to_vec(&attribute).unwrap();
        let restored: MessageAttribute = serde_json::from_slice(&stored).unwrap();
        assert_eq!(restored.data_type(), "String.Array");
        assert_eq!(restored.wire_value(), text);
    }
}
