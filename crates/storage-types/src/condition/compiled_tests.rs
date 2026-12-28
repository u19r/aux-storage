use std::collections::HashMap;

use serde_json::json;

use super::compiled::*;
use crate::{AttributeMap, AttributeValue, PutItemRequest, WireItem};

fn item(pk: &str) -> WireItem {
    WireItem::try_from(&HashMap::from([(
        "pk".to_owned(),
        AttributeValue::S(pk.to_owned()),
    )]))
    .unwrap()
}

#[test]
fn given_absent_expression_when_parse_then_none() {
    let parsed = CompiledCondition::compile_write(None, None, None).unwrap();
    assert!(parsed.is_none());
}

#[test]
fn given_invalid_expression_when_parse_then_error() {
    CompiledCondition::compile_write(Some("this is not a condition ((( ".to_owned()), None, None)
        .unwrap_err();
}

#[test]
fn given_existing_item_when_check_exists_then_pass() {
    let unchecked =
        CompiledCondition::compile_write(Some("attribute_exists(pk)".to_owned()), None, None)
            .unwrap()
            .unwrap();
    assert!(unchecked.check_borrowed(Some(&item("pk-1"))).unwrap());
}

#[test]
fn given_missing_item_when_check_exists_then_fail() {
    let unchecked =
        CompiledCondition::compile_write(Some("attribute_exists(pk)".to_owned()), None, None)
            .unwrap()
            .unwrap();
    assert!(!unchecked.check_borrowed(None).unwrap());
}

#[test]
fn given_present_item_when_check_not_exists_then_fail() {
    let unchecked =
        CompiledCondition::compile_write(Some("attribute_not_exists(pk)".to_owned()), None, None)
            .unwrap()
            .unwrap();
    assert!(!unchecked.check_borrowed(Some(&item("pk-1"))).unwrap());
}

const REVERSED_BETWEEN: &str = "a BETWEEN :lo AND :hi";

fn reversed_between_values() -> AttributeMap {
    AttributeMap::from_iter([
        (":lo".to_string(), AttributeValue::N("5".to_string())),
        (":hi".to_string(), AttributeValue::N("1".to_string())),
    ])
}

#[test]
fn given_reversed_between_when_compile_filter_then_filter_expression_text() {
    let values = reversed_between_values();
    let message = CompiledCondition::compile_filter(REVERSED_BETWEEN, None, Some(&values))
        .unwrap_err()
        .to_string();
    assert!(
        message.contains(
            "Invalid FilterExpression: The BETWEEN operator requires upper bound to be greater \
             than or equal to lower bound; lower bound operand: AttributeValue: {N:5}, upper \
             bound operand: AttributeValue: {N:1}"
        ),
        "{message}"
    );
    assert!(!message.contains("ConditionExpression"), "{message}");
}

#[test]
fn given_reversed_between_when_compile_write_then_invalid_condition_string() {
    let message = CompiledCondition::compile_write(
        Some(REVERSED_BETWEEN.to_owned()),
        None,
        Some(reversed_between_values()),
    )
    .unwrap_err()
    .to_string();
    assert!(message.contains("Invalid condition string"), "{message}");
}

#[test]
fn given_reversed_between_when_compile_key_condition_then_key_condition_prefix() {
    let values = reversed_between_values();
    let message = CompiledCondition::compile_key_condition(REVERSED_BETWEEN, None, Some(&values))
        .unwrap_err()
        .to_string();
    assert!(
        message.contains(
            "Invalid key condition expression: Invalid ConditionExpression: The BETWEEN operator \
             requires upper bound"
        ),
        "{message}"
    );
}

#[test]
fn given_filter_when_matches_then_evaluates_item() {
    let values = AttributeMap::from_iter([(":v".to_string(), AttributeValue::S("x".to_string()))]);
    let filter = CompiledCondition::compile_filter("a = :v", None, Some(&values)).unwrap();
    let item =
        |value: &str| HashMap::from([("a".to_string(), AttributeValue::S(value.to_string()))]);
    assert!(filter.matches(&item("x")));
    assert!(!filter.matches(&item("y")));
}

#[test]
fn given_lexical_key_clauses_when_compiled_then_operand_checks_match_the_standalone_path() {
    let names = crate::VecMap::from_iter([("#hash".to_owned(), "pk".to_owned())]);
    let values = AttributeMap::from_iter([
        (":key".to_owned(), AttributeValue::S("p".to_owned())),
        (":lo".to_owned(), AttributeValue::N("1".to_owned())),
        (":hi".to_owned(), AttributeValue::N("5".to_owned())),
    ]);
    for (expression, matches_schema) in [
        ("(#hash = :key) AND sk BETWEEN :lo AND :hi", true),
        ("(:lo) < #hash AND sk = :lo", false),
        ("#hash BETWEEN :lo AND :hi", false),
        ("#hash = :lo OR sk = :key", true),
        ("NOT (#hash = :lo)", true),
        ("#hash[0] = :lo", true),
        ("#hash < 'x'", true),
        ("#hash = :key AND sk > :lo AND sk < :key", false),
    ] {
        let key_type = |field: &str| match field {
            "pk" => Some(crate::KeyAttributeType::S),
            "sk" => Some(crate::KeyAttributeType::N),
            _ => None,
        };
        let (_, requirements) =
            CompiledCondition::prepare_query_key(expression, Some(&names), Some(&values)).unwrap();
        let compiled = requirements.validate(key_type);
        assert_eq!(compiled.is_ok(), matches_schema, "{expression}");
        let standalone = super::validate_key_condition_operand_types(
            expression,
            Some(&names),
            Some(&values),
            key_type,
        );
        assert_eq!(
            compiled.err().map(|error| error.to_string()),
            standalone.err().map(|error| error.to_string()),
            "{expression}"
        );
    }
}

#[test]
fn given_direct_only_placeholders_when_preparing_query_then_binding_is_undefined() {
    for placeholder in [":", ":é"] {
        let values =
            AttributeMap::from_iter([(placeholder.to_owned(), AttributeValue::S("p".to_owned()))]);
        let expression = format!("pk = {placeholder}");
        assert!(CompiledCondition::compile_key_condition(&expression, None, Some(&values)).is_ok());
        let error = CompiledCondition::prepare_query_key(&expression, None, Some(&values))
            .err()
            .expect("Query keeps ASCII placeholder bindings");
        assert!(
            error
                .to_string()
                .contains("not found in ExpressionAttributeValues")
        );
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    True,
    False,
    Refused(&'static str),
}

/// Conditions and their results as real DynamoDB gave them for one item.
#[test]
fn given_the_probed_conditions_when_validated_and_evaluated_then_results_match_dynamodb() {
    use Outcome::{False, Refused, True};
    let item = json!({
        "pk": {"S": "c"}, "sk": {"S": "1"}, "a": {"S": "alpha"}, "b": {"S": "al"},
        "n": {"N": "5"}, "lo": {"N": "1"}, "hi": {"N": "9"}, "l": {"L": [{"S": "q"}]},
        "m": {"M": {"b": {"S": "z"}}}, "bs": {"BS": ["YQ=="]}, "bn": {"B": "YQ=="},
        "ss": {"SS": ["al"]}
    });
    let values = json!({
        ":lo": {"N": "1"}, ":hi": {"N": "2"}, ":s": {"S": "a"}, ":n5": {"N": "5"},
        ":bt": {"BOOL": true}, ":bf": {"BOOL": false}, ":bu": {"B": "YQ"},
        ":l": {"L": []}, ":l2": {"L": []}
    });
    let cases: &[(&str, Outcome)] = &[
        ("begins_with(a, b)", True),
        ("begins_with(:s, b)", False),
        ("begins_with(b, :s)", True),
        ("begins_with(a, n)", False),
        ("contains(a, b)", True),
        ("contains(ss, b)", True),
        ("contains(:s, b)", False),
        ("size(a) = n", True),
        ("n = size(a)", True),
        ("size(a) = size(b)", False),
        ("size(a) > size(b)", True),
        ("size(:s) = :lo", True),
        (":lo < :hi", True),
        (":lo = :hi", False),
        (":lo <> :hi", True),
        (":hi < :lo", False),
        (":lo < n", True),
        ("n > :lo", True),
        (":s < :lo", False),
        ("n BETWEEN lo AND hi", True),
        ("n BETWEEN lo AND :n5", True),
        (":n5 BETWEEN lo AND hi", True),
        (":lo BETWEEN :lo AND :hi", True),
        ("size(b) BETWEEN lo AND hi", True),
        ("b IN (a, b)", Refused("IN, first operand: [b]")),
        ("n IN (lo, :n5)", True),
        (":n5 IN (n, lo)", True),
        ("size(a) IN (n)", True),
        ("(a) = a", Refused("=, first operand: [a]")),
        ("(a) < a", Refused("<, first operand: [a]")),
        ("((a)) = (a)", Refused("redundant parentheses;")),
        (
            "l[00] = l[0]",
            Refused("Syntax error; token: \"0\", near: \"00]\""),
        ),
        ("m . b = m.b", Refused("=, first operand: [m, b]")),
        ("m.b = (m.b)", Refused("=, first operand: [m, b]")),
        (
            "begins_with((a), a)",
            Refused("begins_with, first operand: [a]"),
        ),
        ("a = b", False),
        ("(a) = b", False),
        ("begins_with((a), b)", True),
        (
            "n between :bt and :bf",
            Refused("BETWEEN, operand type: BOOL"),
        ),
        ("n between :s and :lo", Refused("same data type")),
        (
            "n Between :hi And :lo",
            Refused("upper bound to be greater"),
        ),
        ("n BETWEEN :l AND :l2", Refused("BETWEEN, operand type: L")),
        ("n between :s AND lo", False),
        ("n BETWEEN lo AND lo", False),
        ("n BETWEEN n AND hi", Refused("BETWEEN, first operand: [n]")),
        ("contains(bs, :bu)", True),
        ("bn = :bu", True),
        ("bn IN (:bu)", True),
        (
            "attribute_type(a, b)",
            Refused("attribute_type, operand type: {"),
        ),
        ("size(a) < size(a)", False),
        ("size(a) = a", False),
        ("NOT :lo < :hi", False),
    ];
    let item_map: AttributeMap = serde_json::from_value(item.clone()).expect("item");
    for &(expression, expected) in cases {
        let used = values
            .as_object()
            .expect("values object")
            .iter()
            .filter(|(name, _)| {
                expression
                    .split(|ch: char| !(ch.is_alphanumeric() || ch == ':' || ch == '_'))
                    .any(|word| word == name.as_str())
            })
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect::<serde_json::Map<_, _>>();
        let mut request = json!({
            "TableName": "probe", "Item": item, "ConditionExpression": expression
        });
        if !used.is_empty() {
            request["ExpressionAttributeValues"] = serde_json::Value::Object(used.clone());
        }
        let validated = PutItemRequest::try_from(request);
        if let Refused(part) = expected {
            let error = validated.err().unwrap_or_else(|| panic!("{expression}"));
            assert!(
                error.starts_with("1 validation error detected: Invalid ConditionExpression: ")
                    && error.contains(part),
                "{expression}: {error}"
            );
            continue;
        }
        validated.unwrap_or_else(|error| panic!("{expression}: {error}"));
        let used: AttributeMap =
            serde_json::from_value(serde_json::Value::Object(used)).expect("values");
        let condition = CompiledCondition::compile_write(
            Some(expression.to_owned()),
            None,
            (!used.is_empty()).then_some(used),
        )
        .unwrap_or_else(|error| panic!("{expression}: {error}"))
        .expect("condition");
        assert_eq!(
            condition.matches(&item_map),
            matches!(expected, True),
            "{expression}"
        );
    }
}
