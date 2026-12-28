use std::collections::HashMap;

use crate::{
    AttributeValue, KeySchemaElement, KeyType,
    condition::{
        AttributePath, Condition, PathElement, SizeComparison, evaluate_condition,
        parse_condition_expression, validate_key_condition,
    },
};

/// An unaliased path from its text; `.` separates map member names.
fn attr_path(text: &str) -> AttributePath {
    let mut names = text.split('.');
    let mut path = AttributePath::top(names.next().unwrap_or_default().to_string());
    for name in names {
        path.push(PathElement::Name(name.to_string()));
    }
    path
}

fn parsed_equal_field(expression: &str, names: &[(&str, &str)]) -> AttributePath {
    let attribute_names = names
        .iter()
        .map(|(placeholder, name)| ((*placeholder).to_string(), (*name).to_string()))
        .collect::<HashMap<_, _>>();
    let attribute_values = HashMap::from([(":v".to_string(), AttributeValue::S("v".to_string()))]);
    match parse_condition_expression(expression, Some(&attribute_names), Some(&attribute_values))
        .expect("condition parses")
    {
        Condition::Equal { field, .. } => field,
        other => panic!("expected Equal, found {other:?}"),
    }
}

#[test]
fn given_alias_naming_a_dotted_attribute_when_parsing_then_path_is_one_name_element() {
    let field = parsed_equal_field("#a = :v", &[("#a", "a.b")]);

    assert_eq!(field.elements(), [PathElement::Name("a.b".to_string())]);
    assert_eq!(field.top_level(), Some("a.b"));
    assert_eq!(field.root(), "a.b");
    assert_eq!(field.to_string(), "a.b");
}

#[test]
fn given_alias_naming_a_bracketed_attribute_when_parsing_then_path_is_one_name_element() {
    let field = parsed_equal_field("#l = :v", &[("#l", "l[0]")]);

    assert_eq!(field.elements(), [PathElement::Name("l[0]".to_string())]);
    assert_eq!(field.top_level(), Some("l[0]"));
}

#[test]
fn given_unaliased_nested_path_with_alias_segment_when_parsing_then_each_segment_is_one_element() {
    let field = parsed_equal_field("a.b[2].#c = :v", &[("#c", "x.y")]);

    assert_eq!(
        field.elements(),
        [
            PathElement::Name("a".to_string()),
            PathElement::Name("b".to_string()),
            PathElement::Index(2),
            PathElement::Name("x.y".to_string()),
        ]
    );
    assert_eq!(field.root(), "a");
    assert_eq!(field.top_level(), None);
    assert!(field != *"a");
}

#[test]
fn given_dotted_alias_as_both_contains_operands_when_parsing_then_same_operand_error_names_it() {
    let attribute_names = HashMap::from([("#a".to_string(), "a.b".to_string())]);
    let error = parse_condition_expression("contains(#a, #a)", Some(&attribute_names), None)
        .expect_err("contains must reject identical path and operand");

    assert!(error.ends_with("first operand: [a.b]"), "{error}");
}

fn query_key_schema() -> Vec<KeySchemaElement> {
    vec![
        KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        },
        KeySchemaElement {
            attribute_name: "sk".to_string(),
            key_type: KeyType::Range,
        },
    ]
}

#[test]
fn key_condition_validation_accepts_partition_and_sort_key_shapes() {
    let values = HashMap::from([
        (":pk".to_string(), AttributeValue::S("acct".to_string())),
        (":lo".to_string(), AttributeValue::S("a".to_string())),
        (":hi".to_string(), AttributeValue::S("z".to_string())),
    ]);
    let schema = query_key_schema();

    for expression in [
        "pk = :pk",
        ":pk = pk AND :lo <= sk",
        "pk = :pk AND sk BETWEEN :lo AND :hi",
        "pk = :pk AND begins_with(sk, :lo)",
    ] {
        let condition = parse_condition_expression(expression, None, Some(&values))
            .unwrap_or_else(|error| panic!("{expression} should parse: {error}"));
        validate_key_condition(&condition, &schema)
            .unwrap_or_else(|error| panic!("{expression} should be a key condition: {error}"));
    }
}

#[test]
fn given_nested_paths_when_validating_key_condition_then_nested_attribute_error() {
    let values = HashMap::from([
        (":a".to_string(), AttributeValue::S("a".to_string())),
        (":b".to_string(), AttributeValue::S("b".to_string())),
    ]);
    let hash_only = vec![KeySchemaElement {
        attribute_name: "pk".to_string(),
        key_type: KeyType::Hash,
    }];

    for (expression, schema) in [
        ("pk.x = :a", &hash_only),
        ("pk = :a AND pk.x > :b", &hash_only),
        ("pk = :a AND pk.x < :b", &hash_only),
        ("pk = :a AND pk.x <= :b", &hash_only),
        ("pk = :a AND pk.x >= :b", &hash_only),
        ("pk = :a AND foo.bar BETWEEN :a AND :b", &hash_only),
        ("pk = :a AND sk.x > :b", &query_key_schema()),
    ] {
        let condition = parse_condition_expression(expression, None, Some(&values)).unwrap();
        assert_eq!(
            validate_key_condition(&condition, schema).unwrap_err(),
            "KeyConditionExpressions cannot have conditions on nested attributes",
            "{expression}"
        );
    }

    let condition =
        parse_condition_expression("pk = :a AND foo > :b", None, Some(&values)).unwrap();
    assert_eq!(
        validate_key_condition(&condition, &hash_only).unwrap_err(),
        "The number of query conditions (2) exceeds the number of key attributes defined in the \
         schema (1)"
    );
}

#[test]
fn key_condition_validation_rejects_filter_only_operators_but_parser_keeps_filter_or() {
    let values = HashMap::from([
        (":pk".to_string(), AttributeValue::S("acct".to_string())),
        (":sk".to_string(), AttributeValue::S("a".to_string())),
    ]);
    let schema = query_key_schema();

    for expression in [
        "pk = :pk AND sk <> :sk",
        "pk = :pk OR sk = :sk",
        "pk = :pk AND contains(sk, :sk)",
        "pk = :pk AND begins_with(pk, :sk)",
        "pk = :pk AND sk > :sk AND sk <= :sk",
    ] {
        let condition = parse_condition_expression(expression, None, Some(&values))
            .unwrap_or_else(|error| panic!("{expression} should parse: {error}"));
        assert!(
            validate_key_condition(&condition, &schema).is_err(),
            "{expression} must not be accepted as a key condition"
        );
    }

    let filter = parse_condition_expression("pk = :pk OR sk = :sk", None, Some(&values))
        .expect("the shared parser must retain OR for filter expressions");
    assert!(matches!(filter, Condition::Or { .. }));
}

#[test]
fn given_single_set_operand_when_parsed_in_condition_then_the_set_remains_one_value() {
    let mut attribute_values = HashMap::new();
    attribute_values.insert(
        ":values".to_string(),
        AttributeValue::SS(vec!["John".to_string(), "Bob".to_string()]),
    );

    let result = parse_condition_expression("name IN (:values)", None, Some(&attribute_values));
    assert!(result.is_ok());

    let expected = Condition::In {
        field: attr_path("name"),
        values: vec![AttributeValue::SS(vec![
            "John".to_owned(),
            "Bob".to_owned(),
        ])],
    };
    assert_eq!(result.unwrap(), expected);
}

#[test]
fn parse_function_conditions() {
    let mut attribute_values = HashMap::new();
    attribute_values.insert(":prefix".to_string(), AttributeValue::S("Jo".to_string()));
    attribute_values.insert(
        ":substring".to_string(),
        AttributeValue::S("oh".to_string()),
    );
    attribute_values.insert(":size_val".to_string(), AttributeValue::N("4".to_string()));
    attribute_values.insert(":type".to_string(), AttributeValue::S("S".to_string()));

    // Test attribute_exists
    let result = parse_condition_expression("attribute_exists(name)", None, None);
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::Exists { .. }));

    // Test attribute_not_exists
    let result = parse_condition_expression("attribute_not_exists(deleted)", None, None);
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::NotExists { .. }));

    // Test begins_with
    let result =
        parse_condition_expression("begins_with(name, :prefix)", None, Some(&attribute_values));
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::BeginsWith { .. }));

    // Test contains
    let result =
        parse_condition_expression("contains(name, :substring)", None, Some(&attribute_values));
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::Contains { .. }));

    // Test size
    let result =
        parse_condition_expression("size(name) = :size_val", None, Some(&attribute_values));
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::Size { .. }));

    let result =
        parse_condition_expression("size(name) > :size_val", None, Some(&attribute_values));
    assert!(matches!(
        result.unwrap(),
        Condition::SizeCompare {
            operator: SizeComparison::GreaterThan,
            ..
        }
    ));

    let result = parse_condition_expression(
        "size(name) BETWEEN :size_val AND :size_max",
        None,
        Some(&HashMap::from([
            (":size_val".to_string(), AttributeValue::N("1".to_string())),
            (":size_max".to_string(), AttributeValue::N("8".to_string())),
        ])),
    );
    assert!(matches!(result.unwrap(), Condition::And { .. }));

    let result =
        parse_condition_expression("attribute_type(name, :type)", None, Some(&attribute_values));
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::AttributeType { .. }));
}

#[test]
fn parse_function_document_paths_and_contains_same_operand_error() {
    let mut attribute_names = HashMap::new();
    attribute_names.insert("#m".to_string(), "map".to_string());
    attribute_names.insert("#c".to_string(), "child".to_string());

    let mut attribute_values = HashMap::new();
    attribute_values.insert(":size".to_string(), AttributeValue::N("2".to_string()));
    attribute_values.insert(":value".to_string(), AttributeValue::S("x".to_string()));

    let result = parse_condition_expression(
        "size(#m.#c) = :size AND contains(#m.#c, :value)",
        Some(&attribute_names),
        Some(&attribute_values),
    )
    .expect("nested function paths should parse");
    assert!(matches!(result, Condition::And { .. }));

    let error = parse_condition_expression("contains(name, name)", None, None)
        .expect_err("contains must reject identical path and operand");
    assert_eq!(
        error,
        "Invalid ConditionExpression: The first operand must be distinct from the remaining \
         operands for this operator or function; operator: contains, first operand: [name]"
    );
}

#[test]
fn given_owned_literals_and_alias_paths_when_parsing_then_values_and_names_remain_reusable() {
    let attribute_names = HashMap::from([
        ("#root".to_string(), "根".to_string()),
        ("#child".to_string(), "枝".to_string()),
    ]);
    let attribute_values = HashMap::from([
        (":left".to_string(), AttributeValue::S("left".to_string())),
        (":lower".to_string(), AttributeValue::N("2".to_string())),
        (":upper".to_string(), AttributeValue::N("8".to_string())),
        (":null".to_string(), AttributeValue::NULL(true)),
    ]);

    let condition = parse_condition_expression(
        "#root.#child[2].leaf = \"葉\\q\\n\" AND (:left) < #root.#child[2].leaf AND \
         #root.#child[2].leaf BETWEEN :lower AND :upper AND #root.#child[2].leaf = :null",
        Some(&attribute_names),
        Some(&attribute_values),
    )
    .expect("owned token and alias paths should parse");
    assert!(matches!(condition, Condition::And { .. }));
    assert_eq!(attribute_names["#root"], "根");
    assert_eq!(
        attribute_values[":left"],
        AttributeValue::S("left".to_string())
    );
    assert_eq!(attribute_values[":null"], AttributeValue::NULL(true));
}

#[test]
fn parse_vault_lock_condition_expression() {
    let condition_expr = "attribute_exists(#path) and attribute_exists(#key) and \
                          (attribute_not_exists(#identity) or #identity = :identity or #expires \
                          <= :now)";

    let mut attribute_names = HashMap::new();
    attribute_names.insert("#path".to_string(), "Path".to_string());
    attribute_names.insert("#key".to_string(), "Key".to_string());
    attribute_names.insert("#identity".to_string(), "Identity".to_string());
    attribute_names.insert("#expires".to_string(), "Expires".to_string());

    let mut attribute_values = HashMap::new();
    attribute_values.insert(
        ":identity".to_string(),
        AttributeValue::B("YWQ1MjVkMjctNDI1Yy02NDJmLTEyNzYtYzUzNjIzMGY3ODY5".to_string()),
    );
    attribute_values.insert(
        ":now".to_string(),
        AttributeValue::N("1767618242388958663".to_string()),
    );

    let condition = parse_condition_expression(
        condition_expr,
        Some(&attribute_names),
        Some(&attribute_values),
    )
    .expect("condition parse failed");

    let mut item = HashMap::new();
    item.insert("Path".to_string(), AttributeValue::S("vault/".to_string()));
    item.insert("Key".to_string(), AttributeValue::S("lock".to_string()));
    item.insert(
        "Identity".to_string(),
        AttributeValue::B("YWQ1MjVkMjctNDI1Yy02NDJmLTEyNzYtYzUzNjIzMGY3ODY5".to_string()),
    );
    item.insert(
        "Expires".to_string(),
        AttributeValue::N("1767616283868417977".to_string()),
    );
    item.insert(
        "Value".to_string(),
        AttributeValue::B("MWJlNTc1YjgtOWUzNy1kMzAxLTdlMWYtYWRjNzczYWY2YWJh".to_string()),
    );

    assert!(evaluate_condition(&item, &condition));
}

#[test]
fn parse_not_operator() {
    // Test NOT with exists
    let result = parse_condition_expression("NOT attribute_exists(name)", None, None);
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::Not { .. }));

    // Test NOT with not_exists (double negative)
    let result = parse_condition_expression("NOT attribute_not_exists(name)", None, None);
    assert!(result.is_ok());
    assert!(matches!(result.unwrap(), Condition::Not { .. }));
}

#[test]
fn parse_number_literals() {
    let result = parse_condition_expression("age = 25", None, None);
    assert!(result.is_ok());

    let expected = Condition::Equal {
        field: attr_path("age"),
        value: AttributeValue::N("25".to_string()),
    };
    assert_eq!(result.unwrap(), expected);

    // Test negative numbers
    let result = parse_condition_expression("balance = -100", None, None);
    assert!(result.is_ok());

    let expected = Condition::Equal {
        field: attr_path("balance"),
        value: AttributeValue::N("-100".to_string()),
    };
    assert_eq!(result.unwrap(), expected);
}

#[test]
fn parse_errors() {
    // Missing attribute value
    let result = parse_condition_expression("name = :missing", None, None);
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("not found in ExpressionAttributeValues")
    );

    // Missing attribute name
    let result = parse_condition_expression("#missing = :value", None, None);
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .contains("not found in ExpressionAttributeNames")
    );

    // Unterminated string
    let result = parse_condition_expression("name = \"unterminated", None, None);
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Unterminated string literal"));

    // Invalid character
    let result = parse_condition_expression("name @ :value", None, None);
    assert!(result.is_err());
    assert!(result.unwrap_err().contains("Unexpected character"));

    // Incomplete expression
    let result = parse_condition_expression("name =", None, None);
    assert!(result.is_err());

    // Missing closing parenthesis
    let result = parse_condition_expression("(name = :value", None, None);
    assert!(result.is_err());

    // Unsupported operator
    let mut attribute_values = HashMap::new();
    attribute_values.insert(":value".to_string(), AttributeValue::S("test".to_string()));
    let result = parse_condition_expression("name <!> :value", None, Some(&attribute_values));
    assert!(result.is_err());
}

#[test]
fn not_equal_operator() {
    let expression = "id <> :value";
    let mut expression_attribute_values = HashMap::new();
    expression_attribute_values.insert(":value".to_string(), AttributeValue::S("test".to_string()));

    let result = parse_condition_expression(expression, None, Some(&expression_attribute_values));

    // Now this should succeed
    assert!(result.is_ok());

    let condition = result.unwrap();

    // Test with equal value - should be false
    let mut item_equal = HashMap::new();
    item_equal.insert("id".to_string(), AttributeValue::S("test".to_string()));
    assert!(!evaluate_condition(&item_equal, &condition));

    // Test with different value - should be true
    let mut item_different = HashMap::new();
    item_different.insert("id".to_string(), AttributeValue::S("different".to_string()));
    assert!(evaluate_condition(&item_different, &condition));

    // Test with missing field - should be true (missing != any value)
    let item_missing = HashMap::new();
    assert!(evaluate_condition(&item_missing, &condition));
}

#[test]
fn given_size_comparison_when_evaluated_then_operand_compares_as_a_dynamodb_number() {
    let item = HashMap::from([("name".to_string(), AttributeValue::S("abc".to_string()))]);
    let number = |value: &str| AttributeValue::N(value.to_string());
    let text = |value: &str| AttributeValue::S(value.to_string());
    for (expression, first, second, expected) in [
        ("size(name) = :s", text("a"), text("b"), false),
        ("size(name) <> :s", text("a"), text("b"), true),
        ("size(name) < :s", text("a"), text("b"), false),
        ("size(name) >= :s", text("a"), text("b"), false),
        ("size(name) BETWEEN :s AND :t", text("a"), text("b"), false),
        ("size(name) <> :s", number("3"), text("b"), false),
        ("size(name) < :s", number("3.5"), text("b"), true),
        ("size(name) > :s", number("-1"), text("b"), true),
        ("size(name) = :s", number("3.0"), text("b"), true),
        (
            "size(name) BETWEEN :s AND :t",
            number("2.5"),
            number("3.5"),
            true,
        ),
        (
            "size(name) BETWEEN :s AND :t",
            number("3.5"),
            number("4"),
            false,
        ),
    ] {
        let values = HashMap::from([(":s".to_string(), first), (":t".to_string(), second)]);
        let condition = parse_condition_expression(expression, None, Some(&values)).unwrap();
        assert_eq!(
            evaluate_condition(&item, &condition),
            expected,
            "{expression}"
        );
    }
}

#[test]
fn given_reversed_between_bounds_when_parsing_paths_and_sizes_then_same_error() {
    let values = HashMap::from([
        (":lower".to_owned(), AttributeValue::N("5".to_owned())),
        (":upper".to_owned(), AttributeValue::N("4".to_owned())),
    ]);
    for expression in [
        "amount BETWEEN :lower AND :upper",
        "size(items) BETWEEN :lower AND :upper",
    ] {
        let error = parse_condition_expression(expression, None, Some(&values)).unwrap_err();
        assert_eq!(
            error,
            "Invalid ConditionExpression: The BETWEEN operator requires upper bound to be greater \
             than or equal to lower bound; lower bound operand: AttributeValue: {N:5}, upper \
             bound operand: AttributeValue: {N:4}"
        );
    }
}

#[test]
fn given_direct_condition_lexical_extensions_when_parsed_then_values_are_preserved() {
    for (source, field, value) in [
        (
            "根\u{2003}= -1.25",
            "根",
            AttributeValue::N("-1.25".to_string()),
        ),
        (
            "name = '葉\\q\\n\\\'終'",
            "name",
            AttributeValue::S("葉\\q\n'終".to_string()),
        ),
    ] {
        assert_eq!(
            parse_condition_expression(source, None, None).unwrap(),
            Condition::Equal {
                field: attr_path(field),
                value,
            },
        );
    }
    let names = HashMap::from([("#".to_string(), "root".to_string())]);
    let values = HashMap::from([(":".to_string(), AttributeValue::N("2".to_string()))]);
    assert_eq!(
        parse_condition_expression("# = :", Some(&names), Some(&values)).unwrap(),
        Condition::Equal {
            field: attr_path("root"),
            value: AttributeValue::N("2".to_string()),
        },
    );
    assert_eq!(
        parse_condition_expression("_name = 1", None, None).unwrap_err(),
        "Unexpected character: _",
    );
}

#[test]
fn given_all_comparison_tokens_when_parsed_from_both_sides_then_direction_is_preserved() {
    let field = attr_path("a");
    let value = AttributeValue::N("2".to_string());
    let values = HashMap::from([(":v".to_string(), value.clone())]);
    for (operator, forward, reversed) in [
        (
            "=",
            Condition::Equal {
                field: field.clone(),
                value: value.clone(),
            },
            Condition::Equal {
                field: field.clone(),
                value: value.clone(),
            },
        ),
        (
            "<>",
            Condition::NotEqual {
                field: field.clone(),
                value: value.clone(),
            },
            Condition::NotEqual {
                field: field.clone(),
                value: value.clone(),
            },
        ),
        (
            "<",
            Condition::LessThan {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
            Condition::GreaterThan {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
        ),
        (
            "<=",
            Condition::LessThanEqual {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
            Condition::GreaterThanEqual {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
        ),
        (
            ">",
            Condition::GreaterThan {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
            Condition::LessThan {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
        ),
        (
            ">=",
            Condition::GreaterThanEqual {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
            Condition::LessThanEqual {
                field: field.clone(),
                value: AttributeValue::N("2".to_string()),
            },
        ),
    ] {
        assert_eq!(
            parse_condition_expression(&format!("a {operator} :v"), None, Some(&values)).unwrap(),
            forward
        );
        assert_eq!(
            parse_condition_expression(&format!(":v {operator} a"), None, Some(&values)).unwrap(),
            reversed
        );
        assert_eq!(
            parse_condition_expression(&format!("(:v) {operator} a"), None, Some(&values)).unwrap(),
            reversed
        );
    }
}

#[test]
fn given_in_placeholder_collection_when_parsed_then_collection_remains_one_operand() {
    let set = AttributeValue::SS(vec!["x".to_string(), "y".to_string()]);
    let values = HashMap::from([
        (":set".to_string(), set.clone()),
        (":v".to_string(), AttributeValue::S("z".to_string())),
    ]);
    assert_eq!(
        parse_condition_expression("a IN (:set)", None, Some(&values)).unwrap(),
        Condition::In {
            field: attr_path("a"),
            values: vec![set.clone()]
        }
    );
    assert_eq!(
        parse_condition_expression("a IN (:set, :v)", None, Some(&values)).unwrap(),
        Condition::In {
            field: attr_path("a"),
            values: vec![set, AttributeValue::S("z".to_string())]
        }
    );
}

#[test]
fn given_invalid_tokens_after_missing_operands_when_parsed_then_existing_first_errors_remain() {
    for (expression, expected) in [
        (
            "a = :missing @",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        ("a IN (:missing @", "Unexpected character: @"),
        (
            "a IN (:missing,)",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        (
            "a.#missing @",
            "Attribute name #missing not found in ExpressionAttributeNames",
        ),
        (
            "a. = :missing",
            "Expected attribute path segment, found Equal",
        ),
        (
            ":missing = @",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        (
            "attribute_exists(a = :missing)",
            "Expected RightParen, found Equal",
        ),
        (
            "begins_with(a, :missing @",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        (
            "attribute_type(a, 1 = :missing)",
            "Invalid ConditionExpression: Incorrect operand type for operator or function; \
             operator or function: attribute_type",
        ),
        (
            "a BETWEEN 1 AND :missing @",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        (
            "size(a) BETWEEN 1 AND :missing @",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
        (
            "size(a) IN (:missing)",
            "Attribute value :missing not found in ExpressionAttributeValues",
        ),
    ] {
        assert_eq!(
            parse_condition_expression(expression, None, None).unwrap_err(),
            expected,
            "{expression}"
        );
    }
}

#[test]
fn given_unexpected_symbols_and_text_when_parsed_then_token_spelling_is_preserved() {
    for (expression, expected) in [
        ("a < )", "Expected value, found RightParen"),
        (
            "a = \"text\" trail",
            "Unexpected token at end of expression: Identifier(\"trail\")",
        ),
        (
            "a = :value )",
            "Attribute value :value not found in ExpressionAttributeValues",
        ),
        (
            "a = \"text\" #name",
            "Unexpected token at end of expression: AttributeName(\"#name\")",
        ),
    ] {
        assert_eq!(
            parse_condition_expression(expression, None, None).unwrap_err(),
            expected
        );
    }
}

#[test]
fn given_boolean_groups_when_compiled_then_preserve_precedence_and_left_flattening() {
    let exists = |name| Condition::Exists {
        field: attr_path(name),
    };
    let and = |conditions| Condition::And { conditions };
    let a = "attribute_exists(a)";
    let b = "attribute_exists(b)";
    let c = "attribute_exists(c)";
    for (expression, expected) in [
        (
            format!("({a} AND {b}) AND {c}"),
            and(vec![exists("a"), exists("b"), exists("c")]),
        ),
        (
            format!("{a} AND ({b} AND {c})"),
            and(vec![exists("a"), and(vec![exists("b"), exists("c")])]),
        ),
        (
            format!("{a} OR {b} AND NOT {c}"),
            Condition::Or {
                conditions: vec![
                    exists("a"),
                    and(vec![
                        exists("b"),
                        Condition::Not {
                            condition: Box::new(exists("c")),
                        },
                    ]),
                ],
            },
        ),
    ] {
        assert_eq!(
            parse_condition_expression(&expression, None, None).unwrap(),
            expected,
            "{expression}"
        );
    }
}

#[test]
fn given_multi_attribute_schema_when_query_is_validated_then_all_partitions_and_left_sort_prefix_are_required()
 {
    let schema = [
        ("tournament", crate::KeyType::Hash),
        ("region", crate::KeyType::Hash),
        ("round", crate::KeyType::Range),
        ("bracket", crate::KeyType::Range),
        ("match_id", crate::KeyType::Range),
    ]
    .map(|(attribute_name, key_type)| crate::KeySchemaElement {
        attribute_name: attribute_name.into(),
        key_type,
    });
    let values = [(":v", crate::AttributeValue::S("value".into()))]
        .into_iter()
        .map(|(name, value)| (name.into(), value))
        .collect();
    let partition = "tournament = :v AND region = :v";
    let valid = [
        partition.to_owned(),
        format!("{partition} AND round = :v"),
        format!("{partition} AND round = :v AND bracket = :v"),
        format!("{partition} AND round = :v AND bracket = :v AND match_id = :v"),
        format!("{partition} AND round = :v AND bracket > :v"),
        format!("{partition} AND round BETWEEN :v AND :v"),
        format!("{partition} AND begins_with(round, :v)"),
        "match_id = :v AND region = :v AND bracket = :v AND tournament = :v AND round = :v"
            .to_string(),
    ];
    for expression in valid {
        let condition =
            parse_condition_expression(&expression, None, Some(&values)).expect("condition");
        validate_key_condition(&condition, &schema)
            .unwrap_or_else(|error| panic!("{expression}: {error}"));
    }
    let invalid = [
        "tournament = :v".to_owned(),
        "tournament = :v AND region > :v".to_owned(),
        format!("{partition} AND bracket = :v"),
        format!("{partition} AND round = :v AND match_id = :v"),
        format!("{partition} AND round > :v AND bracket = :v"),
        format!("{partition} AND round BETWEEN :v AND :v AND bracket = :v"),
        format!("{partition} AND begins_with(round, :v) AND bracket = :v"),
        format!("{partition} AND round = :v AND round = :v"),
        format!("{partition} AND unknown = :v"),
    ];
    for expression in invalid {
        let condition =
            parse_condition_expression(&expression, None, Some(&values)).expect("condition");
        assert!(
            validate_key_condition(&condition, &schema).is_err(),
            "{expression}"
        );
    }
}

#[test]
fn given_one_path_on_both_sides_when_parsing_then_the_operands_must_be_distinct() {
    let names = HashMap::from([("#a".to_string(), "a".to_string())]);
    for expression in [
        "a = a",
        "(a) = a",
        "(a) < a",
        "a[00] = a[0]",
        "a . b = a.b",
        "#a >= a",
        "a <> ((a))",
        "begins_with(a, a)",
        "contains(a.b, a . b)",
        "b IN (a, b)",
        "n BETWEEN n AND hi",
    ] {
        let error = parse_condition_expression(expression, Some(&names), None)
            .expect_err("same path operands");
        assert!(
            error.contains("The first operand must be distinct"),
            "{expression}: {error}"
        );
    }
    for expression in ["a = a.b", "contains(a, a.b)", "size(a) = a"] {
        assert!(
            parse_condition_expression(expression, None, None).is_ok(),
            "{expression}"
        );
    }
}

#[test]
fn given_mixed_or_unordered_between_bounds_when_parsing_then_the_expression_is_refused() {
    let values = HashMap::from([
        (":s".to_string(), AttributeValue::S("a".to_string())),
        (":n".to_string(), AttributeValue::N("5".to_string())),
        (":t".to_string(), AttributeValue::BOOL(true)),
    ]);
    for (expression, expected) in [
        ("x between :s AND :n", "requires same data type"),
        ("x BETWEEN :t AND :t", "operand type: BOOL"),
        ("size(x) Between :n AND :s", "requires same data type"),
    ] {
        let error = parse_condition_expression(expression, None, Some(&values))
            .expect_err("invalid bounds");
        assert!(error.contains(expected), "{expression}: {error}");
    }
}

#[test]
fn given_every_operand_form_of_the_request_grammar_when_parsed_then_it_evaluates() {
    let item = HashMap::from([
        ("a".to_string(), AttributeValue::S("alpha".to_string())),
        ("b".to_string(), AttributeValue::S("al".to_string())),
        ("n".to_string(), AttributeValue::N("5".to_string())),
        ("m".to_string(), AttributeValue::N("9".to_string())),
        (
            "set".to_string(),
            AttributeValue::SS(vec!["al".to_string()]),
        ),
    ]);
    let values = HashMap::from([
        (":one".to_string(), AttributeValue::N("1".to_string())),
        (":two".to_string(), AttributeValue::N("2".to_string())),
        (":five".to_string(), AttributeValue::N("5".to_string())),
        (":alpha".to_string(), AttributeValue::S("alpha".to_string())),
    ]);
    for (expression, expected) in [
        ("begins_with(a, b)", true),
        ("begins_with(b, a)", false),
        ("contains(a, b)", true),
        ("contains(set, b)", true),
        ("contains(a, missing)", false),
        ("size(a) = n", true),
        ("n = size(a)", true),
        (":five = size(a)", true),
        ("n < size(a)", false),
        ("size(b) < size(a)", true),
        ("size(a) = size(missing)", false),
        (":one < :two", true),
        (":two <= :one", false),
        (":five BETWEEN n AND m", true),
        ("n BETWEEN :one AND m", true),
        ("m BETWEEN :one AND n", false),
        ("n BETWEEN missing AND m", false),
        ("size(a) BETWEEN n AND m", true),
        ("a IN (b, :alpha)", true),
        (":five IN (m, n)", true),
        ("n IN (m, missing)", false),
        ("a = (:alpha)", true),
        ("(n) < (m)", true),
    ] {
        let condition = parse_condition_expression(expression, None, Some(&values))
            .unwrap_or_else(|error| panic!("{expression}: {error}"));
        assert_eq!(
            evaluate_condition(&item, &condition),
            expected,
            "{expression}"
        );
    }
    let condition =
        parse_condition_expression("m IN (n, :one) OR contains(a, b.c)", None, Some(&values))
            .expect("condition parses");
    let mut roots = Vec::new();
    condition.visit_root_names(&mut |root| roots.push(root.to_string()));
    assert_eq!(roots, ["m", "n", "m", "a", "b"]);
}
