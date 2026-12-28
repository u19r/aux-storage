use super::{
    ExpressionKind, ExpressionValidationContext, SmallVec, split_top_level_args,
    top_level_delimiters, validation_message,
};

pub(super) fn update_expression_grammar_error_for_sections(
    sections: &[UpdateExpressionSection<'_>],
) -> Option<String> {
    for keyword in ["SET", "REMOVE", "ADD", "DELETE"] {
        if sections
            .iter()
            .filter(|section| section.keyword == keyword)
            .count()
            > 1
        {
            return Some(format!(
                "Invalid UpdateExpression: The \"{keyword}\" section can only be used once in an \
                 update expression;"
            ));
        }
    }

    set_action_syntax_error(sections).or_else(|| add_delete_action_syntax_error(sections))
}

#[derive(Clone, Copy)]
pub(super) struct UpdateExpressionSection<'a> {
    pub(super) keyword: &'a str,
    pub(super) body: &'a str,
}

pub(super) fn update_section_keyword(token: &str) -> Option<&'static str> {
    if token.eq_ignore_ascii_case("SET") {
        Some("SET")
    } else if token.eq_ignore_ascii_case("REMOVE") {
        Some("REMOVE")
    } else if token.eq_ignore_ascii_case("ADD") {
        Some("ADD")
    } else if token.eq_ignore_ascii_case("DELETE") {
        Some("DELETE")
    } else {
        None
    }
}

fn add_delete_action_syntax_error(sections: &[UpdateExpressionSection<'_>]) -> Option<String> {
    for section in sections
        .iter()
        .filter(|section| matches!(section.keyword, "ADD" | "DELETE"))
    {
        for action in split_top_level_args(section.body) {
            let action = action.trim();
            if action.is_empty() {
                continue;
            }
            let mut parts = action.split_whitespace();
            let path = parts.next().unwrap_or_default();
            let Some(value) = parts.next() else {
                return Some(format!(
                    "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"{path}\""
                ));
            };
            if !value.starts_with(':') {
                return Some(format!(
                    "Invalid UpdateExpression: Syntax error; token: \"{value}\", near: \"{path} \
                     {value}\""
                ));
            }
        }
    }
    None
}

fn set_action_syntax_error(sections: &[UpdateExpressionSection<'_>]) -> Option<String> {
    for section in sections.iter().filter(|section| section.keyword == "SET") {
        for action in split_top_level_args(section.body) {
            let action = action.trim();
            if action.is_empty() {
                continue;
            }
            let Some((_, value)) = top_level_split_once(action, b'=') else {
                return Some(format!(
                    "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"{action}\""
                ));
            };
            let value = value.trim_end();
            if let Some(operator) = trailing_arithmetic_operator(value) {
                return Some(format!(
                    "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \
                     \"{operator}\""
                ));
            }
            if let Some((operator, near)) = unsupported_arithmetic_operator(value) {
                return Some(format!(
                    "Invalid UpdateExpression: Syntax error; token: \"{operator}\", near: \
                     \"{near}\""
                ));
            }
        }
    }
    None
}

fn unsupported_arithmetic_operator(value: &str) -> Option<(char, &str)> {
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for ch in value.chars() {
        if in_string {
            escaped = ch == '\\' && !escaped;
            if ch == '"' && !escaped {
                in_string = false;
            }
            if ch != '\\' {
                escaped = false;
            }
            continue;
        }
        match ch {
            '"' => in_string = true,
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            '[' => bracket_depth += 1,
            ']' => bracket_depth = bracket_depth.saturating_sub(1),
            '*' | '/' | '^' if paren_depth == 0 && bracket_depth == 0 => {
                return Some((ch, value.trim()));
            }
            _ => {}
        }
    }
    None
}

fn trailing_arithmetic_operator(value: &str) -> Option<char> {
    let mut paren_depth = 0usize;
    let mut bracket_depth = 0usize;
    for ch in value.chars().rev() {
        match ch {
            ')' => paren_depth += 1,
            '(' => paren_depth = paren_depth.saturating_sub(1),
            ']' => bracket_depth += 1,
            '[' => bracket_depth = bracket_depth.saturating_sub(1),
            '+' | '-' if paren_depth == 0 && bracket_depth == 0 => return Some(ch),
            ch if ch.is_whitespace() => continue,
            _ => return None,
        }
    }
    None
}

pub(super) fn validate_update_expression_paths(
    context: &ExpressionValidationContext<'_>,
    names: Option<&crate::VecMap<String, String>>,
    prefixed: bool,
) -> Result<(), String> {
    if context.kind != ExpressionKind::Update {
        return Ok(());
    }

    let paths = update_expression_paths(&context.syntax.update_sections, names);
    validate_nonoverlapping_paths(&paths, context.kind, prefixed)
}

type DocumentPath<'a> = SmallVec<[&'a str; 4]>;
type DocumentPaths<'a> = SmallVec<[DocumentPath<'a>; 4]>;

pub(super) fn validate_projection_expression_paths(
    expression: &str,
    kind: ExpressionKind,
    names: Option<&crate::VecMap<String, String>>,
    prefixed: bool,
) -> Result<(), String> {
    if kind != ExpressionKind::Projection {
        return Ok(());
    }

    let paths = split_top_level_args(expression)
        .filter_map(|path| document_path_parts(path.trim(), names))
        .collect::<DocumentPaths<'_>>();
    validate_nonoverlapping_paths(&paths, kind, prefixed)
}

fn validate_nonoverlapping_paths(
    paths: &[DocumentPath<'_>],
    kind: ExpressionKind,
    prefixed: bool,
) -> Result<(), String> {
    for (left_index, left) in paths.iter().enumerate() {
        for right in paths.iter().skip(left_index + 1) {
            if document_paths_overlap(left, right) {
                return Err(validation_message(
                    format!(
                        "Invalid {kind}: Two document paths overlap with each other; must remove \
                         or rewrite one of these paths; path one: [{}], path two: [{}]",
                        left.join(", "),
                        right.join(", ")
                    ),
                    prefixed,
                ));
            }
        }
    }
    Ok(())
}

fn update_expression_paths<'a>(
    sections: &[UpdateExpressionSection<'a>],
    names: Option<&'a crate::VecMap<String, String>>,
) -> DocumentPaths<'a> {
    let mut paths = SmallVec::new();
    for section in sections {
        for action in split_top_level_args(section.body) {
            let action = action.trim();
            if action.is_empty() {
                continue;
            }
            let path = match section.keyword {
                "SET" => top_level_split_once(action, b'=').map(|(path, _)| path.trim()),
                "REMOVE" => Some(action),
                "ADD" | "DELETE" => action.split_whitespace().next(),
                _ => None,
            };
            if let Some(path) = path
                && let Some(parts) = document_path_parts(path, names)
            {
                paths.push(parts);
            }
        }
    }
    paths
}

fn top_level_split_once(input: &str, separator: u8) -> Option<(&str, &str)> {
    let index = top_level_delimiters(input, separator).next()?;
    Some((input.get(..index)?, input.get(index + 1..)?))
}

fn document_path_parts<'a>(
    path: &'a str,
    names: Option<&'a crate::VecMap<String, String>>,
) -> Option<DocumentPath<'a>> {
    let mut parts = SmallVec::new();
    for part in path.split('.') {
        let part = part.trim();
        if part.is_empty() {
            return None;
        }
        let mut name_end = part.len();
        if let Some(index_start) = part.find('[') {
            name_end = index_start;
        }
        if name_end > 0 {
            let raw_name = part.get(..name_end)?;
            parts.push(resolve_expression_path_name(raw_name, names));
        }
        let mut rest = part.get(name_end..)?;
        while let Some(index_start) = rest.strip_prefix('[') {
            let end = index_start.find(']')?;
            parts.push(rest.get(..end + 2)?);
            rest = rest.get(end + 2..)?;
        }
        if !rest.is_empty() {
            return None;
        }
    }
    Some(parts)
}

fn resolve_expression_path_name<'a>(
    name: &'a str,
    names: Option<&'a crate::VecMap<String, String>>,
) -> &'a str {
    if name.starts_with('#')
        && let Some(resolved) = names.and_then(|names| names.get(name))
    {
        return resolved;
    }
    name
}

fn document_paths_overlap(left: &[&str], right: &[&str]) -> bool {
    let min_len = left.len().min(right.len());
    min_len > 0 && left[..min_len] == right[..min_len]
}
