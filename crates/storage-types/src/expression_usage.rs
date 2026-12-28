use smallvec::SmallVec;

use crate::{
    AttributeMap, StorageError, StorageResult, VecMap,
    expression_tokens::{Lexer, Token, TokenKind},
};

#[must_use]
pub fn extract_expression_attribute_placeholders(
    expression: &str,
) -> (SmallVec<[&str; 8]>, SmallVec<[&str; 8]>) {
    let mut names = SmallVec::new();
    let mut values = SmallVec::new();
    collect_expression_attribute_placeholder_refs(expression, &mut names, &mut values);
    (names, values)
}

pub fn validate_expression_attribute_usage<'a, I>(
    expression_attribute_names: Option<&VecMap<String, String>>,
    expression_attribute_values: Option<&AttributeMap>,
    expressions: I,
) -> StorageResult<()>
where
    I: IntoIterator<Item = &'a str>,
{
    let mut used_names = SmallVec::new();
    let mut used_values = SmallVec::new();

    for expression in expressions {
        collect_expression_attribute_placeholder_refs(
            expression,
            &mut used_names,
            &mut used_values,
        );
    }

    validate_unused_expression_attribute_keys(
        expression_attribute_values
            .into_iter()
            .flat_map(AttributeMap::keys),
        |key| used_values.contains(&key),
        "Values",
    )
    .map_err(StorageError::validation)?;
    validate_unused_expression_attribute_keys(
        expression_attribute_names
            .into_iter()
            .flat_map(|names| names.keys().map(String::as_str)),
        |key| used_names.contains(&key),
        "Names",
    )
    .map_err(StorageError::validation)?;

    Ok(())
}

#[must_use]
pub fn subset_expression_attribute_names_for_expression(
    expression: &str,
    expression_attribute_names: Option<&VecMap<String, String>>,
) -> Option<VecMap<String, String>> {
    let names = expression_attribute_names?;
    let (used_names, _) = extract_expression_attribute_placeholders(expression);
    if used_names.is_empty() {
        return None;
    }

    let filtered = names
        .iter()
        .filter(|(key, _)| used_names.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<VecMap<_, _>>();
    if filtered.is_empty() {
        None
    } else {
        Some(filtered)
    }
}

#[must_use]
pub fn subset_expression_attribute_values_for_expression(
    expression: &str,
    expression_attribute_values: Option<&AttributeMap>,
) -> Option<AttributeMap> {
    let values = expression_attribute_values?;
    let (_, used_values) = extract_expression_attribute_placeholders(expression);
    if used_values.is_empty() {
        return None;
    }

    let filtered = values
        .iter()
        .filter(|(key, _)| used_values.contains(key))
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect::<AttributeMap>();
    if filtered.is_empty() {
        None
    } else {
        Some(filtered)
    }
}

pub(crate) fn validate_unused_expression_attribute_keys<'a>(
    provided: impl IntoIterator<Item = &'a str>,
    is_used: impl Fn(&str) -> bool,
    attribute_kind: &str,
) -> Result<(), String> {
    let mut unused = provided
        .into_iter()
        .filter(|key| !is_used(key))
        .collect::<Vec<_>>();
    if unused.is_empty() {
        return Ok(());
    }
    unused.sort_unstable();
    Err(format!(
        "Value provided in ExpressionAttribute{attribute_kind} unused in expressions: keys: {{{}}}",
        unused.join(", ")
    ))
}

fn collect_expression_attribute_placeholder_refs<'a>(
    expression: &'a str,
    names: &mut SmallVec<[&'a str; 8]>,
    values: &mut SmallVec<[&'a str; 8]>,
) {
    let mut lexer = Lexer::<false, true>::new(expression);
    loop {
        let token = lexer.next_token(None);
        if token.kind == TokenKind::Eof {
            break;
        }
        record_placeholder(expression, token, names, values);
    }
}

pub(crate) fn record_placeholder<'a>(
    source: &'a str,
    token: Token,
    names: &mut SmallVec<[&'a str; 8]>,
    values: &mut SmallVec<[&'a str; 8]>,
) {
    let written = match token.kind {
        TokenKind::Name => names,
        TokenKind::Value => values,
        _ => return,
    };
    let text = source.get(token.start..token.end).unwrap_or_default();
    if !written.contains(&text) {
        written.push(text);
    }
}
