use super::{
    ExpressionKind, SmallVec, split_top_level_args,
    syntax::{SyntaxFacts, scan_expression_syntax},
    validate_between_bounds, validate_bound_function_operands,
    validate_expression_attribute_name_keys, validate_expression_shape,
    validate_list_append_value_operands, validate_operator_value_operands,
    validate_projection_expression_paths, validate_transact_expression_attribute_value_keys,
    validate_update_expression_paths,
};
use crate::expression_usage::validate_unused_expression_attribute_keys;

pub(crate) fn validate_expression_set<'a, I>(
    expressions: I,
    names: Option<&crate::VecMap<String, String>>,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String>
where
    I: IntoIterator<Item = (Option<&'a str>, ExpressionKind)>,
{
    validate_expression_set_inner::<true>(expressions, names, values, prefixed)
}

pub(crate) fn validate_transact_expression_set(
    update: Option<&str>,
    condition: Option<&str>,
    names: Option<&crate::VecMap<String, String>>,
    values: Option<&crate::AttributeMap>,
) -> Result<(), String> {
    validate_expression_attribute_name_keys(names, false)?;
    validate_transact_expression_attribute_value_keys(values)?;
    validate_transact_expression_attribute_value_payloads(values)?;
    // Transaction members accept placeholders without an expression.
    if update.is_none() && condition.is_none() {
        return Ok(());
    }
    validate_expression_set_inner::<false>(
        [
            (update, ExpressionKind::Update),
            (condition, ExpressionKind::Condition),
        ],
        names,
        values,
        false,
    )
}

fn validate_expression_set_inner<'a, const CHECK_PAYLOADS: bool>(
    expressions: impl IntoIterator<Item = (Option<&'a str>, ExpressionKind)>,
    names: Option<&crate::VecMap<String, String>>,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    let mut expressions = expressions
        .into_iter()
        .filter_map(|(expression, kind)| expression.map(|expression| (expression, kind)))
        .map(ExpressionValidationContext::new)
        .collect::<SmallVec<[_; 2]>>();

    if expressions.is_empty() {
        if names.is_some() {
            return Err(validation_message(
                "ExpressionAttributeNames can only be specified when using expressions".to_owned(),
                prefixed,
            ));
        }
        if values.is_some() {
            return Err(validation_message(
                "ExpressionAttributeValues can only be specified when using expressions".to_owned(),
                prefixed,
            ));
        }
    }

    // AWS checks the operand payloads before it parses any expression. Read
    // expressions report malformed operands through their own key rules.
    if CHECK_PAYLOADS
        && expressions.iter().any(|context| {
            matches!(
                context.kind,
                ExpressionKind::Condition | ExpressionKind::Update
            )
        })
    {
        validate_expression_attribute_value_payloads(values, prefixed)?;
    }

    for context in &mut expressions {
        scan_expression_syntax(
            context.expression,
            context.kind,
            prefixed,
            Some(&mut context.syntax),
        )?;
        validate_expression_shape(context, names, prefixed)?;
        validate_expression_names(context, names, prefixed)?;
        validate_projection_expression_paths(context.expression, context.kind, names, prefixed)?;
        validate_update_expression_paths(context, names, prefixed)?;
        validate_expression_values(context, values, prefixed)?;
        validate_update_add_delete_value_types(context, values, prefixed)?;
    }

    validate_unused_expression_attribute_keys(
        names
            .into_iter()
            .flat_map(|names| names.keys().map(String::as_str)),
        |key| {
            expressions
                .iter()
                .any(|context| context.syntax.names.contains(&key))
        },
        "Names",
    )
    .map_err(|message| validation_message(message, prefixed))?;
    if values.is_some()
        && expressions
            .iter()
            .all(|context| context.kind == ExpressionKind::Projection)
    {
        return Err(validation_message(
            "ExpressionAttributeValues can only be specified when using expressions".to_owned(),
            prefixed,
        ));
    }
    validate_unused_expression_attribute_keys(
        values.into_iter().flat_map(crate::AttributeMap::keys),
        |key| {
            expressions
                .iter()
                .any(|context| context.syntax.values.contains(&key))
        },
        "Values",
    )
    .map_err(|message| validation_message(message, prefixed))
}

pub(super) struct ExpressionValidationContext<'a> {
    pub(super) expression: &'a str,
    pub(super) kind: ExpressionKind,
    pub(super) syntax: SyntaxFacts<'a>,
}

impl<'a> ExpressionValidationContext<'a> {
    fn new((expression, kind): (&'a str, ExpressionKind)) -> Self {
        Self {
            expression,
            kind,
            syntax: SyntaxFacts::default(),
        }
    }
}

fn validate_expression_names(
    context: &ExpressionValidationContext<'_>,
    names: Option<&crate::VecMap<String, String>>,
    prefixed: bool,
) -> Result<(), String> {
    for &name in &context.syntax.names {
        if names.is_none_or(|names| !names.contains_key(name)) {
            return Err(validation_message(
                format!(
                    "Invalid {}: An expression attribute name used in the document path is not \
                     defined; attribute name: {name}",
                    context.kind
                ),
                prefixed,
            ));
        }
    }
    Ok(())
}

fn validate_update_add_delete_value_types(
    context: &ExpressionValidationContext<'_>,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    if context.kind != ExpressionKind::Update {
        return Ok(());
    }
    let Some(values) = values else {
        return Ok(());
    };

    for section in context
        .syntax
        .update_sections
        .iter()
        .filter(|section| matches!(section.keyword, "ADD" | "DELETE"))
    {
        for action in split_top_level_args(section.body) {
            let mut parts = action.split_whitespace();
            let _path = parts.next();
            let Some(value_ref) = parts.next() else {
                continue;
            };
            let Some(value) = values.get(value_ref) else {
                continue;
            };
            if !update_action_value_type_allowed(section.keyword, value) {
                let (operand_type, type_set) = match (section.keyword, value) {
                    ("DELETE", crate::AttributeValue::B(_)) => {
                        ("Binary", "ALLOWED_FOR_DELETE_OPERAND")
                    }
                    ("DELETE", crate::AttributeValue::L(_)) => {
                        ("LIST", "ALLOWED_FOR_DELETE_OPERAND")
                    }
                    _ => (
                        update_action_operand_type_name(value),
                        "ALLOWED_FOR_ADD_OPERAND",
                    ),
                };
                return Err(validation_message(
                    format!(
                        "Invalid UpdateExpression: Incorrect operand type for operator or \
                         function; operator: {}, operand type: {}, typeSet: {}",
                        section.keyword, operand_type, type_set
                    ),
                    prefixed,
                ));
            }
        }
    }
    Ok(())
}

fn update_action_value_type_allowed(keyword: &str, value: &crate::AttributeValue) -> bool {
    match keyword {
        "ADD" => matches!(
            value,
            crate::AttributeValue::N(_)
                | crate::AttributeValue::SS(_)
                | crate::AttributeValue::NS(_)
                | crate::AttributeValue::BS(_)
        ),
        "DELETE" => matches!(
            value,
            crate::AttributeValue::SS(_)
                | crate::AttributeValue::NS(_)
                | crate::AttributeValue::BS(_)
        ),
        _ => true,
    }
}

fn update_action_operand_type_name(value: &crate::AttributeValue) -> &'static str {
    match value {
        crate::AttributeValue::S(_) => "STRING",
        crate::AttributeValue::N(_) => "NUMBER",
        crate::AttributeValue::B(_) => "BINARY",
        crate::AttributeValue::SS(_) => "STRING_SET",
        crate::AttributeValue::NS(_) => "NUMBER_SET",
        crate::AttributeValue::BS(_) => "BINARY_SET",
        crate::AttributeValue::BOOL(_) => "BOOL",
        crate::AttributeValue::NULL(_) => "NULL",
        crate::AttributeValue::L(_) => "LIST",
        crate::AttributeValue::M(_) => "MAP",
    }
}

fn validate_expression_values(
    context: &ExpressionValidationContext<'_>,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    for &value in &context.syntax.values {
        let Some(operand) = values.and_then(|values| values.get(value)) else {
            // The first error in written order wins: an operand error before
            // the undefined placeholder is reported instead of it.
            if let Some(written_before) = placeholder_offset(context.expression, value)
                .and_then(|offset| context.expression.get(..offset))
            {
                validate_expression_value_operands(written_before, context.kind, values, prefixed)?;
            }
            return Err(validation_message(
                format!(
                    "Invalid {}: An expression attribute value used in expression is not defined; \
                     attribute value: {value}",
                    context.kind
                ),
                prefixed,
            ));
        };
        if context.kind == ExpressionKind::Filter {
            validate_expression_value_payload(operand, prefixed)?;
        }
    }
    validate_expression_value_operands(context.expression, context.kind, values, prefixed)
}

/// Byte offset of the first whole-word occurrence of `placeholder`.
fn placeholder_offset(expression: &str, placeholder: &str) -> Option<usize> {
    expression
        .match_indices(placeholder)
        .find_map(|(offset, _)| {
            let next = expression.as_bytes().get(offset + placeholder.len());
            (!next.is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_'))
                .then_some(offset)
        })
}

/// Input binding preserves expression structure but can change operand values.
pub(crate) fn validate_expression_value_operands(
    expression: &str,
    kind: ExpressionKind,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    let attribute_type_error =
        validate_bound_function_operands(expression, kind, values, prefixed)?;
    validate_operator_value_operands(expression, kind, values, prefixed)?;
    validate_list_append_value_operands(expression, kind, values, prefixed)?;
    if let Some(error) = attribute_type_error {
        return Err(error.message(kind, prefixed));
    }
    validate_between_bounds(expression, kind, values, prefixed)?;
    Ok(())
}

fn validate_expression_attribute_value_payloads(
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    if let Some(values) = values {
        for value in values.values() {
            validate_expression_value_payload(value, prefixed)?;
        }
    }
    Ok(())
}

fn validate_expression_value_payload(
    value: &crate::AttributeValue,
    prefixed: bool,
) -> Result<(), String> {
    if let crate::AttributeValue::N(number) = value {
        return crate::dynamodb_number::validate_dynamodb_number(number).map_err(|error| {
            let kind = error.validation_kind();
            let message = if matches!(kind, crate::StorageValidationKind::InvalidNumber) {
                format!("{}: {number}", kind.message())
            } else {
                kind.message().to_owned()
            };
            validation_message(message, prefixed)
        });
    }
    crate::validate_attribute_value_for_write(value, "ExpressionAttributeValues")
        .map_err(|message| validation_message(message, prefixed))
}

fn validate_transact_expression_attribute_value_payloads(
    values: Option<&crate::AttributeMap>,
) -> Result<(), String> {
    let Some(values) = values else {
        return Ok(());
    };
    for (key, value) in values.iter() {
        if let Err(message) =
            crate::validate_attribute_value_for_write(value, "ExpressionAttributeValues")
        {
            return Err(transact_expression_attribute_value_error(
                key, value, &message,
            ));
        }
    }
    Ok(())
}

fn transact_expression_attribute_value_error(
    key: &str,
    value: &crate::AttributeValue,
    message: &str,
) -> String {
    if message == crate::dynamodb_limits::NESTING_LEVELS_MESSAGE
        || message == crate::dynamodb_limits::ATTRIBUTE_NAME_TOO_LARGE_MESSAGE
    {
        return message.to_owned();
    }
    // AWS reports a duplicate-bearing binary set unwrapped.
    if matches!(value, crate::AttributeValue::BS(_)) && message.contains("contains duplicates") {
        return message.to_owned();
    }
    let message = match value {
        crate::AttributeValue::NS(_)
            if message.ends_with("Input collection contains duplicates.") =>
        {
            "Input collection contains duplicates".to_string()
        }
        crate::AttributeValue::SS(values) if message.contains("contains duplicates") => {
            format!(
                "One or more parameter values were invalid: Input collection [{}] contains \
                 duplicates.",
                values.join(", ")
            )
        }
        _ => message.to_string(),
    };
    format!("ExpressionAttributeValues contains invalid value: {message} for key {key}")
}

pub(crate) fn validation_message(message: String, prefixed: bool) -> String {
    if prefixed {
        format!("1 validation error detected: {message}")
    } else {
        message
    }
}
