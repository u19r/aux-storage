use super::{ExpressionKind, validate_expression_set};
use crate::AttributeValue;

#[test]
fn given_in_operand_limits_when_validated_then_allow_one_hundred_and_reject_one_hundred_one() {
    for count in [1, 100, 101] {
        let values: crate::AttributeMap = (0..count)
            .map(|index| (format!(":v{index}"), AttributeValue::N(index.to_string())))
            .collect();
        let operands = values.keys().collect::<Vec<_>>().join(", ");
        let expression = format!("tenant_key iN ({operands})");
        let result = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Condition)],
            None,
            Some(&values),
            false,
        );
        if count <= 100 {
            result.unwrap();
        } else {
            assert_eq!(
                result.unwrap_err(),
                "Invalid ConditionExpression: The IN operator is provided with too many operands; \
                 number of operands: 101"
            );
        }
    }
}

#[test]
fn given_invalid_function_case_when_validated_then_preserve_function_name_error() {
    for name in [
        "ATTRIBUTE_EXISTS",
        "Attribute_exists",
        "aTtRiBuTe_ExIsTs",
        "attribute_exist",
    ] {
        let expression = format!("{name} (tenant_key)");
        let error = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Condition)],
            None,
            None,
            false,
        )
        .unwrap_err();
        assert_eq!(
            error,
            format!("Invalid ConditionExpression: Invalid function name; function: {name}")
        );
    }
}

#[test]
fn given_wrong_case_function_calls_when_validated_then_the_first_written_name_is_reported() {
    for (kind, expression, written) in [
        (
            ExpressionKind::Condition,
            "ATTRIBUTE_EXISTS (tenant_key)",
            "ATTRIBUTE_EXISTS",
        ),
        (
            ExpressionKind::Filter,
            "not (Contains(a,:v) AND Begins_With(b,:v))",
            "Contains",
        ),
        (
            ExpressionKind::Update,
            "SET a = IF_NOT_EXISTS(a,:v)",
            "IF_NOT_EXISTS",
        ),
    ] {
        assert_eq!(
            validate_expression_set([(Some(expression), kind)], None, None, false).unwrap_err(),
            format!("Invalid {kind}: Invalid function name; function: {written}"),
        );
    }
}

#[test]
fn given_invalid_update_values_when_validated_then_preserve_payload_and_operand_errors() {
    for keyword in ["ADD", "DELETE"] {
        let values =
            crate::AttributeMap::from_iter([(":delta".to_owned(), AttributeValue::NS(Vec::new()))]);
        let expression = format!("{keyword} tally_key :delta");
        let error = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Update)],
            None,
            Some(&values),
            false,
        )
        .unwrap_err();
        assert_eq!(
            error,
            "One or more parameter values were invalid: An number set  may not be empty"
        );
        let values = crate::AttributeMap::from_iter([(
            ":delta".to_owned(),
            AttributeValue::S("text".to_owned()),
        )]);
        let error = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Update)],
            None,
            Some(&values),
            false,
        )
        .unwrap_err();
        assert!(
            error.contains(&format!("operator: {keyword}, operand type: S")),
            "{error}"
        );
    }
}

#[test]
fn given_reversed_between_bounds_when_validated_then_each_kind_reports_its_own_prefix() {
    for (kind, expression) in [
        (ExpressionKind::Condition, "sk BETWEEN :a AND :b"),
        (ExpressionKind::Filter, "sk BETWEEN :a AND :b"),
        (
            ExpressionKind::KeyCondition,
            "pk = :a AND sk BETWEEN :a AND :b",
        ),
    ] {
        let values = crate::AttributeMap::from_iter([
            (":a".to_owned(), AttributeValue::N("5".to_owned())),
            (":b".to_owned(), AttributeValue::N("4".to_owned())),
        ]);
        let error = validate_expression_set([(Some(expression), kind)], None, Some(&values), false)
            .unwrap_err();
        assert_eq!(
            error,
            format!(
                "Invalid {kind}: The BETWEEN operator requires upper bound to be greater than or \
                 equal to lower bound; lower bound operand: AttributeValue: {{N:5}}, upper bound \
                 operand: AttributeValue: {{N:4}}"
            )
        );
        let ordered = crate::AttributeMap::from_iter([
            (":a".to_owned(), AttributeValue::N("4".to_owned())),
            (":b".to_owned(), AttributeValue::N("4".to_owned())),
        ]);
        validate_expression_set([(Some(expression), kind)], None, Some(&ordered), false).unwrap();
    }
}

#[test]
fn given_escaped_and_binary_operands_when_sized_then_exact_limit_and_key_error_order_hold() {
    use super::validate_expression_attribute_value_keys;
    use crate::{AttributeMap, constants::MAX_EXPRESSION_SUBSTITUTION_BYTES};

    let operand = |padding: usize| {
        AttributeValue::L(vec![
            AttributeValue::S(String::from("東京 \" \\ \n \u{0000}")),
            AttributeValue::B(String::from("AA==")),
            AttributeValue::S("x".repeat(padding)),
        ])
    };
    let fixed_bytes = serde_json::to_vec(&operand(0)).unwrap().len();
    let exact_padding = MAX_EXPRESSION_SUBSTITUTION_BYTES - fixed_bytes - ":v".len();

    let mut values = AttributeMap::new();
    values.insert(":v", operand(exact_padding));
    validate_expression_attribute_value_keys(Some(&values), false).unwrap();
    values.insert(":v", operand(exact_padding + 1));
    let over_limit = "ExpressionAttributeValues exceeds max size";
    assert_eq!(
        validate_expression_attribute_value_keys(Some(&values), false).unwrap_err(),
        over_limit,
    );

    let mut invalid_keys = AttributeMap::new();
    invalid_keys.insert("!v", operand(exact_padding + 1));
    assert_eq!(
        validate_expression_attribute_value_keys(Some(&invalid_keys), false).unwrap_err(),
        over_limit,
    );
    invalid_keys.insert("!v", operand(exact_padding));
    assert_eq!(
        validate_expression_attribute_value_keys(Some(&invalid_keys), false).unwrap_err(),
        "ExpressionAttributeValues contains invalid key: Syntax error; key: \"!v\"",
    );
}

#[test]
fn given_list_index_whitespace_when_validated_then_legacy_near_text_is_preserved() {
    use ExpressionKind::{Condition, KeyCondition, Projection, Update};

    for (kind, expression, token, near) in [
        (Condition, "a[ 0] = :v", " ", "[ 0] = :v"),
        (Condition, "a[12 ] = :v", " ", "12"),
        (Projection, "a[\t0]", "\t", "[\t0]"),
        (Update, "SET a[0] = b[0\n]", "\n", "0"),
        (
            KeyCondition,
            "((a[ 0])) = :v AND b[2 ] = :v",
            " ",
            "[ 0])) = :v AND b[2 ] = :v",
        ),
    ] {
        assert_eq!(
            validate_expression_set([(Some(expression), kind)], None, None, false).unwrap_err(),
            format!("Invalid {kind}: Syntax error; token: \"{token}\", near: \"{near}\""),
            "{expression:?}",
        );
    }
}

#[test]
fn given_list_index_whitespace_when_other_rules_fail_then_original_order_is_preserved() {
    use ExpressionKind::Condition;

    for (expression, expected) in [
        (
            "ATTRIBUTE_EXISTS(a[ 0])",
            "Invalid ConditionExpression: Invalid function name; function: ATTRIBUTE_EXISTS",
        ),
        (
            "list_append(a[0 ], :v) = :v",
            "Invalid ConditionExpression: Syntax error; token: \" \", near: \"0\"",
        ),
        (
            "attribute_exists(a[ 0]) AND b =",
            "Invalid ConditionExpression: Syntax error; token: \"<EOF>\", near: \"=\"",
        ),
    ] {
        assert_eq!(
            validate_expression_set([(Some(expression), Condition)], None, None, false)
                .unwrap_err(),
            expected,
            "{expression:?}",
        );
    }
}

#[test]
fn given_legacy_in_triggers_when_validated_then_only_space_delimited_tokens_start_a_list() {
    let args = ["x"; 101].join(",");
    for (expression, rejects) in [
        (format!("a IN ({args})"), true),
        (format!("a IN({args})"), false),
        (format!("a\tIN ({args})"), false),
        (format!("a. IN = b AND custom({args})"), true),
        (format!("a IN (nested({args}))"), false),
    ] {
        let result = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Condition)],
            None,
            None,
            false,
        );
        if expression.contains("custom(") || expression.contains("nested(") {
            let function = if expression.contains("custom(") {
                "custom"
            } else {
                "nested"
            };
            assert_eq!(
                result.unwrap_err(),
                format!("Invalid ConditionExpression: Invalid function name; function: {function}")
            );
        } else if rejects {
            assert!(
                result.unwrap_err().contains("number of operands: 101"),
                "{expression}"
            );
        } else {
            assert!(result.is_ok(), "{expression}: {result:?}");
        }
    }
}

#[test]
fn given_a_multibyte_separator_before_a_repeated_operand_when_scanned_then_the_path_is_reported() {
    let error = super::functions::non_distinct_operand_error(
        "attribute_exists(pk) AND\u{2003}tenant_key = tenant_key",
        ExpressionKind::Condition,
        None,
    )
    .unwrap();
    assert_eq!(
        error,
        "Invalid ConditionExpression: The first operand must be distinct from the remaining \
         operands for this operator or function; operator: =, first operand: [tenant_key]"
    );
}

#[test]
fn given_one_path_spelled_two_ways_when_validated_then_the_operands_must_be_distinct() {
    let names = crate::VecMap::from_iter([("#m".to_string(), "m".to_string())]);
    for (expression, path) in [
        ("(a) = a", "a"),
        ("(a) < ((a))", "a"),
        ("a[10] = a[10]", "a, [10]"),
        ("b in (a, (b))", "b"),
        ("n BETWEEN lo AND n", "n"),
        ("#m . b = m.b", "m, b"),
        ("x = :v AND (m.b) <> m . b", "m, b"),
        ("contains(a, (a))", "a"),
        ("begins_with (m.b, #m.b)", "m, b"),
    ] {
        let error = super::functions::non_distinct_operand_error(
            expression,
            ExpressionKind::Condition,
            Some(&names),
        )
        .unwrap_or_else(|| panic!("{expression}"));
        assert!(
            error.ends_with(&format!("first operand: [{path}]")),
            "{expression}: {error}"
        );
    }
    for expression in [
        "size(a) = a",
        "a = size(a)",
        "a.b = b",
        "a[0] = a[1]",
        "n BETWEEN lo AND lo",
        "size(a) < size(a)",
    ] {
        assert!(
            super::functions::non_distinct_operand_error(
                expression,
                ExpressionKind::Condition,
                None,
            )
            .is_none(),
            "{expression}"
        );
    }
}

#[test]
fn given_size_as_the_right_operand_when_validated_then_it_is_accepted() {
    let values =
        crate::AttributeMap::from_iter([(":v".to_string(), AttributeValue::N("1".into()))]);
    let result = validate_expression_set(
        [(Some(":v < size(a)"), ExpressionKind::Condition)],
        None,
        Some(&values),
        false,
    );
    assert!(result.is_ok(), "{result:?}");
}
