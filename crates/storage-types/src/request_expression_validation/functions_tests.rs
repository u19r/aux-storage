use super::{ExpressionKind, validate_expression_set, validate_expression_value_operands};
use crate::{AttributeMap, AttributeValue};

#[test]
fn given_function_operands_when_validated_then_preserves_errors() {
    let values = operand_values();
    assert!(
        validate_expression_set(
            [(Some("contains(tags, tags)"), ExpressionKind::Filter)],
            None,
            None,
            false
        )
        .unwrap_err()
        .contains("first operand: [tags]")
    );
    assert!(
        validate_expression_set(
            [(Some("attribute_type(payload, S)"), ExpressionKind::Filter)],
            None,
            None,
            false
        )
        .unwrap_err()
        .contains("attribute_type")
    );
    assert!(
        validate_expression_value_operands(
            "attribute_type(payload, :kind)",
            ExpressionKind::Filter,
            Some(&values),
            false
        )
        .is_ok()
    );
    assert!(
        validate_expression_value_operands(
            "begins_with(tenant, :revision)",
            ExpressionKind::Filter,
            Some(&values),
            false
        )
        .unwrap_err()
        .contains("operand type: N")
    );
}

fn operand_values() -> AttributeMap {
    AttributeMap::from_iter([
        (":prefix".to_owned(), AttributeValue::S("tenant".to_owned())),
        (":kind".to_owned(), AttributeValue::S("M".to_owned())),
        (":revision".to_owned(), AttributeValue::N("1".to_owned())),
    ])
}

#[test]
fn given_function_shapes_when_validated_then_keep_suffix_matching_and_priority() {
    use ExpressionKind::{Filter, Update};
    for (kind, expression, expected) in [
        (Filter, "contains (a)", None),
        (
            Filter,
            "mycontains(a)",
            Some("Invalid function name; function: mycontains"),
        ),
        (Filter, "contains(a,contains(b))", None),
        (
            Filter,
            "contains (a,contains(b))",
            Some("operator or function: contains, number of operands: 1"),
        ),
        (
            Filter,
            "attribute_exists(a,b) AND mycontains(c)",
            Some("Invalid function name; function: mycontains"),
        ),
        (
            Filter,
            "size(size(a)) > :v",
            Some("operator or function: size, operand type: N"),
        ),
        (
            Filter,
            "size(mysize(a)) > :v",
            Some("Invalid function name; function: mysize"),
        ),
        (Filter, "contains(a,size(b)) > :v", Some("not defined")),
        (Filter, "(size(a)) = :v", Some("not defined")),
        (Filter, "contains(a) AND unknown(", Some("Syntax error")),
        (
            Update,
            "SET a = list_append(list_append(b,c),d) + mycontains(e,f)",
            Some("Invalid function name; function: mycontains"),
        ),
        (
            Update,
            "SET a = list_append(list_append(b,c),d), e = if_not_exists(list_append(f,g),h)",
            Some("requires a document path; operator or function: if_not_exists"),
        ),
    ] {
        let result = validate_expression_set([(Some(expression), kind)], None, None, false);
        if let Some(expected) = expected {
            let error = result.unwrap_err();
            assert!(error.contains(expected), "{expression}: {error}");
        } else {
            assert!(result.is_ok(), "{expression}: {result:?}");
        }
    }
}

#[test]
fn given_bound_functions_and_ordering_when_checked_then_preserve_scan_priority_and_prefixes() {
    let mut values = operand_values();
    values.insert(":bad", AttributeValue::BOOL(true));
    values.insert(":unknown_type", AttributeValue::S("bad".to_string()));

    for (expression, expected) in [
        (
            "attribute_type(a,:unknown_type) AND a < :bad AND mybegins_with(a,:bad)",
            Some("operator or function: begins_with, operand type: BOOL"),
        ),
        (
            "attribute_type(a,:unknown_type) AND a < :bad",
            Some("operator or function: <, operand type: BOOL"),
        ),
        (
            "attribute_type(a,:unknown_type) AND a <> :bad",
            Some("Invalid attribute type name found; type: bad"),
        ),
        ("begins_with(a,begins_with(b,:bad),", None),
        (
            "attribute_type(a,begins_with(b,:bad),",
            Some("operator or function: begins_with, operand type: BOOL"),
        ),
        ("attribute_type(a,attribute_type(b,:unknown_type),", None),
        ("begins_with (a,:bad)", None),
        ("(a) >= :bad", None),
        (
            "size(a) >= :bad",
            Some("operator or function: >=, operand type: BOOL"),
        ),
        (
            ":bad <= :prefix",
            Some("operator or function: <=, operand type: BOOL"),
        ),
        (
            "é.:bad >= :prefix",
            Some("operator or function: >=, operand type: BOOL"),
        ),
        ("a >\u{2003}:bad", None),
        (
            "a BETWEEN :bad AND :prefix",
            Some("operator or function: BETWEEN, operand type: BOOL"),
        ),
        (
            "a between :bad AND :prefix",
            Some("operator or function: BETWEEN, operand type: BOOL"),
        ),
        (
            "a BETWEEN\u{000c}:bad AND :prefix",
            Some("operator or function: BETWEEN, operand type: BOOL"),
        ),
        (
            "a BETWEEN\t:bad AND :prefix",
            Some("operator or function: BETWEEN, operand type: BOOL"),
        ),
    ] {
        let result = validate_expression_value_operands(
            expression,
            ExpressionKind::Filter,
            Some(&values),
            false,
        );
        if let Some(expected) = expected {
            let error = result.unwrap_err();
            assert!(error.contains(expected), "{expression}: {error}");
        } else {
            assert!(result.is_ok(), "{expression}: {result:?}");
        }
    }
}

#[test]
fn given_presence_function_value_operand_when_validated_then_requires_document_path() {
    for function in ["attribute_exists", "attribute_not_exists"] {
        let expression = format!("{function}(:value)");
        assert_eq!(
            validate_expression_set(
                [(Some(expression.as_str()), ExpressionKind::Filter)],
                None,
                None,
                false
            )
            .err(),
            Some(format!(
                "Invalid FilterExpression: Operator or function requires a document path; \
                 operator or function: {function}"
            ))
        );
        let expression = format!("{function}(#document.child[0])");
        let error = validate_expression_set(
            [(Some(expression.as_str()), ExpressionKind::Filter)],
            None,
            None,
            false,
        )
        .unwrap_err();
        assert!(error.contains("not defined"), "{error}");
    }
}
