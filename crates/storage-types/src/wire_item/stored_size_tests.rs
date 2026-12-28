use super::{stored_size::stored_item_size, write::inspect_write_attributes};

fn previous(bytes: &[u8], excluded: &[&str]) -> Result<u64, String> {
    inspect_write_attributes::<false>(bytes, "WireItem", excluded).map(|(size, _)| size)
}

fn current(bytes: &[u8], excluded: &[&str]) -> Result<u64, String> {
    stored_item_size(bytes, "WireItem", excluded, &[], &mut [])
}

fn nested(depth: usize) -> String {
    (0..depth).fold(r#"{"S":"leaf"}"#.to_owned(), |inner, _| {
        format!(r#"{{"L":[{inner}]}}"#)
    })
}

#[test]
fn given_item_matrix_when_sized_from_stored_bytes_then_results_match_the_value_pass() {
    let long_binary = "QUJD".repeat(700);
    let items = [
        r#"{}"#.to_owned(),
        r#"{"s":{"S":"text µ \" \\ é"},"empty":{"S":""}}"#.to_owned(),
        r#"{"n":{"N":"123"},"f":{"N":"-0.5"},"e":{"N":"1e3"},"z":{"N":"0.000"}}"#.to_owned(),
        r#"{"b":{"B":"AAEC"},"nopad":{"B":"AAE"},"empty":{"B":""}}"#.to_owned(),
        format!(r#"{{"long":{{"B":"{long_binary}"}}}}"#),
        r#"{"t":{"BOOL":true},"f":{"BOOL":false},"n":{"NULL":true}}"#.to_owned(),
        r#"{"ss":{"SS":["a","b"]},"ns":{"NS":["1","2.5"]},"bs":{"BS":["AA==","AQ=="]}}"#.to_owned(),
        r#"{"l":{"L":[]},"m":{"M":{}}}"#.to_owned(),
        r#"{"l":{"L":[{"N":"1"},{"S":"x"},{"M":{"k":{"L":[{"BOOL":true},{"NULL":true}]},"é":{"N":"7"}}}]}}"#.to_owned(),
        format!(r#"{{"deep":{}}}"#, nested(30)),
        format!(r#"{{"deep":{}}}"#, nested(31)),
        format!(r#"{{"deep":{}}}"#, nested(40)),
        r#" { "spaced" : { "M" : { "a" : { "S" : "b" } } } } "#.to_owned(),
        // Invalid: each must fail on both paths.
        r#"{"n":{"N":"abc"}}"#.to_owned(),
        r#"{"n":{"NULL":false}}"#.to_owned(),
        r#"{"b":{"B":"!!!"}}"#.to_owned(),
        r#"{"ss":{"SS":[]}}"#.to_owned(),
        r#"{"ss":{"SS":["a","a"]}}"#.to_owned(),
        r#"{"ns":{"NS":["1","1.0"]}}"#.to_owned(),
        r#"{"m":{"M":{"":{"S":"x"}}}}"#.to_owned(),
        r#"{"":{"S":"x"}}"#.to_owned(),
        r#"{"a":{"S":"x"},"a":{"S":"y"}}"#.to_owned(),
        r#"{"a":{"X":"x"}}"#.to_owned(),
        r#"{"a":{"S":"x","N":"1"}}"#.to_owned(),
        r#"{"a":{"S":"x"}} trailing"#.to_owned(),
    ];
    for item in &items {
        let previous = previous(item.as_bytes(), &[]);
        let current = current(item.as_bytes(), &[]);
        assert_eq!(
            current.is_ok(),
            previous.is_ok(),
            "{item}: {current:?} vs {previous:?}"
        );
        if let Ok(size) = previous {
            assert_eq!(current.unwrap(), size, "{item}");
        }
    }
    let item = br#"{"keep":{"S":"abc"},"skip":{"L":[{"N":"1"}]}}"#;
    assert_eq!(current(item, &["skip"]), previous(item, &["skip"]));
}

#[test]
fn given_captured_names_when_sized_then_values_decode_in_the_same_pass() {
    let item = br#"{"pk":{"S":"a"},"other":{"N":"1"},"sk":{"N":"2"}}"#;
    let mut captured = [None, None, None];
    let size = stored_item_size(
        item,
        "WireItem",
        &[],
        &["sk", "pk", "absent"],
        &mut captured,
    );
    assert_eq!(size, previous(item, &[]));
    assert_eq!(
        captured,
        [
            Some(crate::AttributeValue::N("2".into())),
            Some(crate::AttributeValue::S("a".into())),
            None
        ]
    );
}
