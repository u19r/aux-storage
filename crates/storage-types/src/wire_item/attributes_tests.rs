use std::borrow::Cow;

use serde::ser::SerializeMap;

use super::attributes::{merge_entity_bytes, parse_attributes};

/// The removed path: serialize the metadata, parse it and the payload into
/// raw attributes, then serialize the merged map.
fn previous(payload: &[u8], metadata: &[(&'static str, Cow<'_, str>)]) -> Vec<u8> {
    let mut metadata_data = Vec::new();
    {
        let mut serializer = serde_json::Serializer::new(&mut metadata_data);
        let mut map = serde::Serializer::serialize_map(&mut serializer, None).unwrap();
        for (name, value) in metadata {
            map.serialize_entry(name, &serde_json::json!({ "S": value }))
                .unwrap();
        }
        map.serialize_entry("_fv", &serde_json::json!({ "N": "1" }))
            .unwrap();
        map.end().unwrap();
    }
    let replacements = parse_attributes(&metadata_data, &[]).unwrap();
    let excluded = replacements
        .iter()
        .map(|(name, _)| name.as_ref())
        .collect::<Vec<_>>();
    let entries = parse_attributes(payload, &excluded).unwrap();
    let is_key = |name: &str| crate::wire_attribute_priority(name, None).0 < 2;
    let mut data = Vec::new();
    let mut serializer = serde_json::Serializer::new(&mut data);
    let mut map = serde::Serializer::serialize_map(&mut serializer, None).unwrap();
    for (name, value) in replacements
        .iter()
        .filter(|(name, _)| is_key(name))
        .chain(&entries)
        .chain(replacements.iter().filter(|(name, _)| !is_key(name)))
    {
        map.serialize_entry(name, value).unwrap();
    }
    map.end().unwrap();
    data
}

#[test]
fn given_entity_payloads_when_merged_then_bytes_match_the_reparse_path() {
    let metadata = [
        ("pk", Cow::Borrowed("tenant#\"1\"")),
        ("sk", Cow::Borrowed("charge#1")),
        ("et", Cow::Borrowed("charge")),
        ("g1p", Cow::Owned("index#é".to_owned())),
        ("g1s", Cow::Owned("2024".to_owned())),
    ];
    for payload in [
        r#"{}"#,
        r#"{"amount":{"N":"5"}}"#,
        r#"{"pk":{"S":"payload pk"},"name":{"S":"a \"b\" é"},"et":{"S":"x"},"_fv":{"N":"9"},"tiers":{"L":[{"M":{"p":{"S":"}"}}}]}}"#,
        r#"{ "spaced" : { "M" : { "a" : { "BOOL" : true } } } , "z" : {"NULL":true} }"#,
    ] {
        let current = merge_entity_bytes(payload.as_bytes(), &metadata, ("_fv", "1")).unwrap();
        assert_eq!(
            String::from_utf8(current),
            String::from_utf8(previous(payload.as_bytes(), &metadata)),
            "{payload}"
        );
    }
}
