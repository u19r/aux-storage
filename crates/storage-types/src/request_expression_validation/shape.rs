use super::{
    ExpressionKind, ExpressionValidationContext, update_expression_grammar_error_for_sections,
    validation_message,
};
use crate::{
    condition,
    expression_tokens::{Lexer, TokenKind},
};

pub(super) fn validate_expression_shape(
    context: &ExpressionValidationContext<'_>,
    names: Option<&crate::VecMap<String, String>>,
    prefixed: bool,
) -> Result<(), String> {
    let kind = context.kind;
    let functions = &context.syntax.functions;
    if let Some(function) = context.syntax.invalid_function_name {
        return Err(validation_message(
            format!("Invalid {kind}: Invalid function name; function: {function}"),
            prefixed,
        ));
    }
    if let Some((token, near)) = context.syntax.index_spacing_error {
        return Err(validation_message(
            format!("Invalid {kind}: Syntax error; token: \"{token}\", near: \"{near}\""),
            prefixed,
        ));
    }
    if let Some(error) = functions.context_error(kind) {
        return Err(validation_message(error, prefixed));
    }
    if kind == ExpressionKind::Update
        && let Some(error) =
            update_expression_grammar_error_for_sections(&context.syntax.update_sections)
    {
        return Err(validation_message(error, prefixed));
    }
    if let Some(error) = functions.operand_error(kind, names) {
        return Err(validation_message(error, prefixed));
    }
    if matches!(
        kind,
        ExpressionKind::Condition | ExpressionKind::Filter | ExpressionKind::Update
    ) && context.syntax.redundant_parentheses
    {
        return Err(validation_message(
            format!("Invalid {kind}: The expression has redundant parentheses;"),
            prefixed,
        ));
    }
    if let Some(count) = context.syntax.too_many_in_operands {
        return Err(validation_message(
            format!(
                "Invalid {kind}: The IN operator is provided with too many operands; number of \
                 operands: {count}"
            ),
            prefixed,
        ));
    }
    if let Some(error) = super::non_distinct_operand_error(context.expression, kind, names) {
        return Err(validation_message(error, prefixed));
    }
    if let Some(error) = functions.attribute_type_error(kind) {
        return Err(validation_message(error, prefixed));
    }
    if let Some(reserved_word) = context.syntax.reserved_word {
        return Err(validation_message(
            format!(
                "Invalid {kind}: Attribute name is a reserved keyword; reserved keyword: \
                 {reserved_word}"
            ),
            prefixed,
        ));
    }
    Ok(())
}

pub(super) fn validate_between_bounds(
    expression: &str,
    kind: ExpressionKind,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    if !matches!(
        kind,
        ExpressionKind::Condition | ExpressionKind::Filter | ExpressionKind::KeyCondition
    ) {
        return Ok(());
    }
    let Some(values) = values else {
        return Ok(());
    };

    for (lower_key, upper_key) in between_bound_value_keys(expression) {
        condition::validate_between_bounds(
            lower_key.and_then(|key| values.get(key)),
            upper_key.and_then(|key| values.get(key)),
            kind,
        )
        .map_err(|message| validation_message(message, prefixed))?;
    }
    Ok(())
}

/// The value placeholders of each `BETWEEN` clause; `None` is a path bound.
/// Keywords are case-insensitive, like the grammar.
fn between_bound_value_keys(
    expression: &str,
) -> impl Iterator<Item = (Option<&str>, Option<&str>)> {
    let mut lexer = Lexer::<false>::new(expression);
    let mut tokens = std::iter::from_fn(move || {
        let token = lexer.next_token(None);
        (token.kind != TokenKind::Eof).then(|| (token.kind, lexer.text(token)))
    });
    let keyword = |(kind, text): (TokenKind, &str), word: &str| {
        kind == TokenKind::Ident && text.eq_ignore_ascii_case(word)
    };
    let value = |(kind, text)| (kind == TokenKind::Value).then_some(text);
    std::iter::from_fn(move || {
        tokens.find(|&token| keyword(token, "BETWEEN"))?;
        let lower = tokens.find(|(kind, _)| *kind != TokenKind::LeftParen)?;
        tokens.find(|&token| keyword(token, "AND"))?;
        let upper = tokens.find(|(kind, _)| *kind != TokenKind::LeftParen)?;
        Some((value(lower), value(upper)))
    })
}
