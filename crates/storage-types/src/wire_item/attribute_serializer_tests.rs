use std::collections::{BTreeMap, HashMap};

use serde::{Serialize, ser::SerializeMap};

use super::attribute_serializer::write_attribute;
use crate::{
    AttributeValue, TimestampMillis, WireItemWriter, WireScalar, dynamodb_binary,
    encode_wire_attribute,
};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    PastDue,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Charge {
    Tiered {
        tiers: Vec<Tier>,
        currency: &'static str,
    },
}

#[derive(Serialize)]
struct Tier {
    up_to: Option<u64>,
    price: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

#[derive(Serialize)]
enum External {
    Unit,
    Newtype(String),
    Tuple(i64, f64),
    Struct { zeta: bool, alpha: char },
}

#[derive(Serialize)]
struct Binary {
    #[serde(serialize_with = "dynamodb_binary::serialize")]
    payload: Vec<u8>,
}

#[derive(Serialize)]
struct Flattened {
    zeta: u8,
    #[serde(flatten)]
    extra: BTreeMap<String, i32>,
}

#[derive(Serialize)]
struct Wrapper(String);

/// The removed path: a JSON value tree, then an attribute tree, then text.
fn previous<T: Serialize>(value: &T) -> Option<Vec<u8>> {
    let json = serde_json::to_value(value).ok()?;
    let attribute = crate::attribute_value_from_json_value(json).ok()?;
    serde_json::to_vec(&attribute).ok()
}

fn current<T: Serialize>(value: &T) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    write_attribute(&mut out, value).ok().map(|()| out)
}

fn assert_same<T: Serialize>(label: &str, value: &T) {
    let previous = previous(value).map(String::from_utf8);
    let current = current(value).map(String::from_utf8);
    assert_eq!(current, previous, "{label}");
    if let Some(Ok(text)) = previous {
        let attribute: AttributeValue = serde_json::from_str(&text).unwrap();
        assert_eq!(
            encode_wire_attribute(value, "field").unwrap(),
            attribute,
            "{label}"
        );
    }
}

#[test]
fn given_value_matrix_when_encoded_then_bytes_match_the_value_tree_path() {
    assert_same("string", &"quote \" slash \\ line\n µ");
    assert_same("empty string", &"");
    assert_same("char", &'é');
    assert_same("bool", &true);
    assert_same("i64", &-42_i64);
    assert_same("u64 max", &u64::MAX);
    assert_same("i128", &(i128::from(i64::MIN) - 1));
    assert_same("u128 small", &7_u128);
    assert_same("f64", &1.25_f64);
    assert_same("f64 tiny", &1e-300_f64);
    assert_same("f64 integral", &3.0_f64);
    assert_same("f64 nan", &f64::NAN);
    assert_same("f32", &0.1_f32);
    assert_same("unit", &());
    assert_same("none", &Option::<u8>::None);
    assert_same("some", &Some(5_u8));
    assert_same(
        "timestamp",
        &TimestampMillis::from_timestamp(1_700_000_000_000),
    );
    assert_same("unit variant", &Status::PastDue);
    assert_same("newtype struct", &Wrapper("w".into()));
    assert_same(
        "tagged",
        &Charge::Tiered {
            tiers: vec![
                Tier {
                    up_to: Some(10),
                    price: "1.25".into(),
                    note: None,
                },
                Tier {
                    up_to: None,
                    price: "0.5".into(),
                    note: Some("last".into()),
                },
            ],
            currency: "usd",
        },
    );
    assert_same("external unit", &External::Unit);
    assert_same("external newtype", &External::Newtype("n".into()));
    assert_same("external tuple", &External::Tuple(1, 2.5));
    assert_same(
        "external struct",
        &External::Struct {
            zeta: false,
            alpha: 'a',
        },
    );
    assert_same(
        "binary",
        &Binary {
            payload: vec![0, 1, 2, 255],
        },
    );
    assert_same("bytes", &serde_bytes_like(&[1, 2]));
    assert_same("empty list", &Vec::<u8>::new());
    assert_same("nested list", &vec![vec!["a"], vec![]]);
    assert_same("empty map", &BTreeMap::<String, u8>::new());
    assert_same(
        "integer keys",
        &HashMap::from([(10_u32, "ten"), (2, "two"), (300, "many")]),
    );
    assert_same("bool keys", &BTreeMap::from([(true, 1), (false, 0)]));
    assert_same(
        "flatten",
        &Flattened {
            zeta: 1,
            extra: BTreeMap::from([("beta".into(), 2), ("alpha".into(), 3)]),
        },
    );
    assert_same("duplicate keys", &DuplicateKeys);
    assert_same("tuple", &(1_u8, "two", Some(false)));
    let raw =
        serde_json::value::RawValue::from_string(r#"{"b":[1,"x",null],"a":2.5}"#.into()).unwrap();
    assert_same("raw value", &raw);
    assert_same(
        "json value",
        &serde_json::json!({"z": [1, -2, 3.5, "s", true, null], "a": {}}),
    );
}

struct BytesLike<'a>(&'a [u8]);

impl Serialize for BytesLike<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

fn serde_bytes_like(bytes: &[u8]) -> BytesLike<'_> {
    BytesLike(bytes)
}

struct DuplicateKeys;

impl Serialize for DuplicateKeys {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("b", &1)?;
        map.serialize_entry("a", &2)?;
        map.serialize_entry("b", &3)?;
        map.end()
    }
}

#[test]
fn given_item_fields_when_written_then_bytes_match_the_serde_json_map_path() {
    let tiers = vec![Tier {
        up_to: Some(1),
        price: "p".into(),
        note: None,
    }];
    let mut previous = Vec::new();
    {
        let mut serializer = serde_json::Serializer::new(&mut previous);
        let mut map = serde::Serializer::serialize_map(&mut serializer, None).unwrap();
        map.serialize_entry("pk", &WireScalar::String("a\"b"))
            .unwrap();
        map.serialize_entry("n", &WireScalar::Number(&-3_i64))
            .unwrap();
        map.serialize_entry("flag", &WireScalar::Bool(false))
            .unwrap();
        map.serialize_entry("tiers", &encode_wire_attribute(&tiers, "tiers").unwrap())
            .unwrap();
        map.serialize_entry("custom", &AttributeValue::NULL(true))
            .unwrap();
        map.end().unwrap();
    }
    let mut item = WireItemWriter::new();
    item.scalar("pk", WireScalar::String("a\"b"));
    item.scalar("n", WireScalar::Number(&-3_i64));
    item.scalar("flag", WireScalar::Bool(false));
    item.attribute("tiers", &tiers).unwrap();
    item.encoded("custom", &AttributeValue::NULL(true)).unwrap();
    let crate::WireItem::DynamoJson { data } = item.finish();
    assert_eq!(String::from_utf8(data), String::from_utf8(previous));
    let crate::WireItem::DynamoJson { data } = WireItemWriter::new().finish();
    assert_eq!(data, b"{}");
}

/// `serde_json`'s `arbitrary_precision` number form, which aux-fn enables.
struct PreciseNumber(&'static str);

impl Serialize for PreciseNumber {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut number = serializer.serialize_struct("$serde_json::private::Number", 1)?;
        number.serialize_field("$serde_json::private::Number", self.0)?;
        number.end()
    }
}

#[test]
fn given_arbitrary_precision_number_token_when_encoded_then_number_text_is_kept() {
    assert_eq!(
        current(&PreciseNumber("12345678901234567890.123")).map(String::from_utf8),
        Some(Ok(r#"{"N":"12345678901234567890.123"}"#.to_owned()))
    );
}
