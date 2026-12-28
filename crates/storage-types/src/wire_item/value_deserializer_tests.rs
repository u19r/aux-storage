use std::{collections::BTreeMap, fmt::Debug};

use serde::{Deserialize, de::DeserializeOwned};

use crate::{TimestampMillis, WireItem, decode_wire_field_json, decode_wire_serde_string};

#[derive(Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Active,
    PastDue,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(try_from = "String")]
struct NonEmpty(String);

impl TryFrom<String> for NonEmpty {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty() {
            Err("empty")
        } else {
            Ok(Self(value))
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(transparent)]
struct Count(u64);

#[derive(Debug, Deserialize, PartialEq)]
struct AccountId(String);

#[derive(Debug, Deserialize, PartialEq)]
struct Point {
    x: i64,
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(untagged)]
enum NumberOrText {
    Number(i64),
    Text(String),
}

#[derive(Debug, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Charge {
    Flat { amount: i64 },
    Tiered { tiers: Vec<Tier> },
}

#[derive(Debug, Deserialize, PartialEq)]
struct Tier {
    up_to: Option<u64>,
    price: String,
}

#[derive(Debug, Deserialize, PartialEq)]
enum External {
    Unit,
    Newtype(String),
    Tuple(i64, i64),
    Struct { value: bool },
}

const RAW_SCALARS: &[&str] = &[
    "active",
    "past_due",
    "unknown",
    "42",
    "-7",
    "1.5",
    "1e3",
    " 42",
    "+1",
    "NaN",
    "inf",
    "01",
    "true",
    "false",
    "null",
    "",
    "a",
    "\"quoted\"",
    "\"active\"",
    "[1,2]",
    "{\"x\":1}",
    "{not-json}",
    "2024-01-02T03:04:05Z",
    "67e55044-10b1-426f-9247-bb680e5fe0c8",
    "18446744073709551616",
];

/// The removed path: parse the raw text as JSON, else parse it quoted.
fn previous_literal<T: DeserializeOwned>(raw: &str) -> Option<T> {
    serde_json::from_str(raw)
        .ok()
        .or_else(|| previous_text(raw))
}

/// The removed path: quote the raw text as a JSON string and parse it.
fn previous_text<T: DeserializeOwned>(raw: &str) -> Option<T> {
    serde_json::from_str(&serde_json::to_string(raw).unwrap()).ok()
}

/// The removed path: re-encode the attribute as plain JSON and parse it.
fn previous_structured<T: DeserializeOwned>(item: &WireItem) -> Option<T> {
    let value = item.attribute_value("field").unwrap()?;
    serde_json::from_str(&value.to_plain_json().ok()?).ok()
}

fn assert_scalars_match<T: DeserializeOwned + PartialEq + Debug>(type_name: &str) {
    let item = WireItem::dynamo_json(b"{}".to_vec());
    for raw in RAW_SCALARS {
        let current = decode_wire_field_json::<T>(&item, Some(raw), "field").ok();
        assert_eq!(
            current,
            previous_literal::<T>(raw),
            "literal {type_name} from {raw:?}"
        );
        let current = decode_wire_serde_string::<T>(raw, "field").ok();
        assert_eq!(
            current,
            previous_text::<T>(raw),
            "text {type_name} from {raw:?}"
        );
    }
}

#[test]
fn given_raw_scalars_when_decoded_then_results_match_the_json_reparse_path() {
    assert_scalars_match::<Status>("Status");
    assert_scalars_match::<Option<Status>>("Option<Status>");
    assert_scalars_match::<NonEmpty>("NonEmpty");
    assert_scalars_match::<Count>("Count");
    assert_scalars_match::<AccountId>("AccountId");
    assert_scalars_match::<Option<AccountId>>("Option<AccountId>");
    assert_scalars_match::<Point>("Point");
    assert_scalars_match::<NumberOrText>("NumberOrText");
    assert_scalars_match::<String>("String");
    assert_scalars_match::<Option<String>>("Option<String>");
    assert_scalars_match::<char>("char");
    assert_scalars_match::<bool>("bool");
    assert_scalars_match::<i64>("i64");
    assert_scalars_match::<Option<i64>>("Option<i64>");
    assert_scalars_match::<u8>("u8");
    assert_scalars_match::<f64>("f64");
    assert_scalars_match::<TimestampMillis>("TimestampMillis");
    assert_scalars_match::<jiff::Timestamp>("jiff::Timestamp");
    assert_scalars_match::<uuid::Uuid>("Uuid");
    assert_scalars_match::<serde_json::Value>("Value");
    assert_scalars_match::<Vec<i64>>("Vec<i64>");
    assert_scalars_match::<External>("External");
}

const STRUCTURED: &[&str] = &[
    r#"{"M":{"type":{"S":"flat"},"amount":{"N":"5"}}}"#,
    r#"{"M":{"tiers":{"L":[{"M":{"price":{"S":"1.25"},"up_to":{"N":"10"}}},{"M":{"price":{"S":"0.5"},"up_to":{"NULL":true}}}]},"type":{"S":"tiered"}}}"#,
    r#"{"M":{"type":{"S":"other"}}}"#,
    r#"{"M":{"x":{"N":"3"}}}"#,
    r#"{"M":{"x":{"S":"3"}}}"#,
    r#"{"M":{"1":{"S":"one"},"20":{"S":"twenty"}}}"#,
    r#"{"M":{"Newtype":{"S":"inner"}}}"#,
    r#"{"M":{"Tuple":{"L":[{"N":"1"},{"N":"2"}]}}}"#,
    r#"{"M":{"Struct":{"M":{"value":{"BOOL":true}}}}}"#,
    r#"{"S":"Unit"}"#,
    r#"{"L":[{"N":"1"},{"N":"-2"}]}"#,
    r#"{"NS":["1","2"]}"#,
    r#"{"SS":["a","b"]}"#,
    r#"{"BOOL":true}"#,
    r#"{"NULL":true}"#,
    r#"{"N":"7"}"#,
    r#"{"N":"1.5"}"#,
    r#"{"S":"active"}"#,
    r#"{"B":"AAEC"}"#,
    r#"{"M":{"extra":{"M":{"s":{"S":"}]\"{["},"l":{"L":[{"BOOL":false},{"NULL":true}]}}},"x":{"N":"4"}}}"#,
    r#"{"S":"esc \" \\ \u00e9 \ud83d\ude00 \n"}"#,
    r#" { "M" : { "x" : { "N" : "-4" } } } "#,
    r#"{"L":[{"N":"1"},{"N":"2"},{"N":"3"}]}"#,
    r#"{"NULL":false}"#,
];

fn assert_structured_match<T: DeserializeOwned + PartialEq + Debug>(type_name: &str) {
    for stored in STRUCTURED {
        let item = WireItem::dynamo_json(format!(r#"{{"field":{stored}}}"#).into_bytes());
        let current = decode_wire_field_json::<T>(&item, None, "field").ok();
        let previous = previous_structured::<T>(&item);
        assert_eq!(current, previous, "{type_name} from {stored}");
    }
}

#[test]
fn given_structured_attributes_when_decoded_then_results_match_the_plain_json_path() {
    assert_structured_match::<Charge>("Charge");
    assert_structured_match::<Option<Charge>>("Option<Charge>");
    assert_structured_match::<Point>("Point");
    assert_structured_match::<BTreeMap<u32, String>>("BTreeMap<u32, String>");
    assert_structured_match::<BTreeMap<String, String>>("BTreeMap<String, String>");
    assert_structured_match::<External>("External");
    assert_structured_match::<Vec<i64>>("Vec<i64>");
    assert_structured_match::<Vec<String>>("Vec<String>");
    assert_structured_match::<Option<bool>>("Option<bool>");
    assert_structured_match::<i64>("i64");
    assert_structured_match::<f64>("f64");
    assert_structured_match::<Status>("Status");
    assert_structured_match::<String>("String");
    assert_structured_match::<serde_json::Value>("Value");
    assert_structured_match::<NumberOrText>("NumberOrText");
    assert_structured_match::<(i64, i64)>("(i64, i64)");
    assert_structured_match::<Option<String>>("Option<String>");
}

#[test]
fn given_invalid_stored_values_when_decoded_then_errors_name_the_field_without_item_data() {
    let item = WireItem::dynamo_json(br#"{"field":{"M":{"type":{"S":"secret-tag"}}}}"#.to_vec());
    let error = decode_wire_field_json::<Charge>(&item, None, "field").unwrap_err();
    assert!(
        error
            .to_string()
            .ends_with("decode wire attribute field failed: unknown variant"),
        "{error}"
    );
    assert!(!error.to_string().contains("secret"));
    let error = decode_wire_serde_string::<Status>("secret-value", "status").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("decode wire attribute status failed")
    );
    assert!(!error.to_string().contains("secret"));
    let item = WireItem::dynamo_json(br#"{"field":{"M":{}}}"#.to_vec());
    let error = decode_wire_field_json::<Point>(&item, None, "field").unwrap_err();
    assert!(error.to_string().ends_with("missing field `x`"), "{error}");
}
