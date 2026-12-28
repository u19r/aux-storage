use std::fmt::Write as _;

use super::{ExpressionKind, SmallVec, validation_message};
use crate::expression_tokens::{Lexer, TokenKind};

pub(super) const FUNCTIONS: [(&str, usize); 8] = [
    ("contains", 2),
    ("begins_with", 2),
    ("attribute_type", 2),
    ("size", 1),
    ("attribute_exists", 1),
    ("attribute_not_exists", 1),
    ("if_not_exists", 2),
    ("list_append", 2),
];
pub(super) const FIRST_UPDATE_FUNCTION: usize = 6;
const UPDATE_FUNCTIONS: u8 = 0b1100_0000;
const DISALLOWED_IN_UPDATE: u8 = 0b0000_1111;

#[derive(Clone, Copy)]
enum OperandsError {
    Count(usize),
    SizeType,
    DocumentPath,
    Use(&'static str),
}

#[derive(Default)]
pub(super) struct FunctionFacts {
    seen: u8,
    nested_updates: u8,
    operands_error: Option<(usize, OperandsError)>,
    invalid_attribute_type: bool,
}

impl FunctionFacts {
    pub fn observe(
        &mut self,
        rank: usize,
        expression: &str,
        open: usize,
        close: usize,
        count: usize,
    ) {
        let (name, expected) = FUNCTIONS[rank];
        self.seen |= 1 << rank;
        let args = expression.get(open + 1..close).unwrap_or_default();
        match name {
            "if_not_exists"
                if split_top_level_args(args).next().is_some_and(|arg| {
                    nested_function_name(arg, &["if_not_exists", "list_append"]).is_some()
                }) =>
            {
                self.nested_updates |= 1
            }
            "list_append"
                if split_top_level_args(args)
                    .any(|arg| nested_function_name(arg, &["list_append"]).is_some()) =>
            {
                self.nested_updates |= 2
            }
            "attribute_type" if count >= 2 && !self.invalid_attribute_type => {
                self.invalid_attribute_type = split_top_level_args(args)
                    .nth(1)
                    .is_some_and(|arg| !arg.trim_start().starts_with(':'));
            }
            _ => {}
        }

        if self
            .operands_error
            .is_some_and(|(first_rank, _)| first_rank <= rank)
        {
            return;
        }
        let error = if count != expected {
            Some(OperandsError::Count(count))
        } else if matches!(name, "attribute_exists" | "attribute_not_exists")
            && args.trim_start().starts_with(':')
        {
            Some(OperandsError::DocumentPath)
        } else if name == "size" {
            match nested_function_name(args, &["contains", "begins_with", "attribute_type", "size"])
            {
                Some("size") => Some(OperandsError::SizeType),
                Some(function) => Some(OperandsError::Use(function)),
                None if !size_function_has_comparison(expression, close)
                    && !size_function_follows_comparison(expression, open) =>
                {
                    Some(OperandsError::Use(name))
                }
                None => None,
            }
        } else {
            None
        };
        if let Some(error) = error {
            self.operands_error = Some((rank, error));
        }
    }

    pub fn context_error(&self, kind: ExpressionKind) -> Option<String> {
        let (disallowed, expression_context) = match kind {
            ExpressionKind::Condition => (UPDATE_FUNCTIONS, "a condition"),
            ExpressionKind::Update => (DISALLOWED_IN_UPDATE, "an update"),
            _ => return None,
        };
        let disallowed = self.seen & disallowed;
        if disallowed != 0 {
            let name = FUNCTIONS[disallowed.trailing_zeros() as usize].0;
            return Some(format!(
                "Invalid {kind}: The function is not allowed in {expression_context} expression; \
                 function: {name}"
            ));
        }
        if kind == ExpressionKind::Update {
            if self.nested_updates & 1 != 0 {
                return Some(format!(
                    "Invalid {kind}: Operator or function requires a document path; operator or \
                     function: if_not_exists"
                ));
            }
            if self.nested_updates & 2 != 0 {
                return Some(function_use_error(kind, "list_append"));
            }
        }
        None
    }

    pub fn attribute_type_error(&self, kind: ExpressionKind) -> Option<String> {
        self.invalid_attribute_type
            .then(|| attribute_type_operand_error(kind))
    }

    pub fn operand_error(
        &self,
        kind: ExpressionKind,
        _names: Option<&crate::VecMap<String, String>>,
    ) -> Option<String> {
        let (rank, error) = self.operands_error?;
        Some(match error {
            OperandsError::Count(count) => {
                let name = FUNCTIONS[rank].0;
                format!(
                    "Invalid {kind}: Incorrect number of operands for operator or function; \
                     operator or function: {name}, number of operands: {count}"
                )
            }
            OperandsError::DocumentPath => format!(
                "Invalid {kind}: Operator or function requires a document path; operator or \
                 function: {}",
                FUNCTIONS[rank].0
            ),
            OperandsError::SizeType => format!(
                "Invalid {kind}: Incorrect operand type for operator or function; operator or \
                 function: size, operand type: N"
            ),
            OperandsError::Use(function) => function_use_error(kind, function),
        })
    }
}

fn function_use_error(kind: ExpressionKind, function: &str) -> String {
    format!(
        "Invalid {kind}: The function is not allowed to be used this way in an expression; \
         function: {function}"
    )
}

pub(super) fn closing_paren(expression: &str, open: usize) -> Option<usize> {
    let start = open + 1;
    let mut depth = 1;
    expression
        .as_bytes()
        .get(start..)?
        .iter()
        .position(|byte| {
            match byte {
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {}
            }
            depth == 0
        })
        .map(|close| start + close)
}

fn nested_function_name<'a>(argument: &str, names: &[&'a str]) -> Option<&'a str> {
    let argument = argument.trim_start();
    names.iter().copied().find(|name| {
        argument
            .strip_prefix(name)
            .is_some_and(|tail| tail.starts_with('('))
    })
}

fn size_function_has_comparison(expression: &str, close_paren: usize) -> bool {
    let tail = expression
        .get(close_paren + 1..)
        .unwrap_or_default()
        .trim_start_matches(|ch: char| ch == ')' || ch.is_whitespace());
    tail.starts_with(['=', '<', '>'])
        || tail
            .get(..7)
            .is_some_and(|token| token.eq_ignore_ascii_case("BETWEEN"))
        || tail
            .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("IN"))
}

/// `<operand> <comparator> size(path)`: the size is the right operand.
fn size_function_follows_comparison(expression: &str, open_paren: usize) -> bool {
    expression
        .get(..open_paren)
        .unwrap_or_default()
        .trim_end()
        .strip_suffix("size")
        .is_some_and(|head| {
            head.trim_end_matches(|ch: char| ch == '(' || ch.is_whitespace())
                .ends_with(['=', '<', '>'])
        })
}

pub(super) enum AttributeTypeError<'a> {
    Operand,
    Name(&'a str),
}

impl AttributeTypeError<'_> {
    pub fn message(self, kind: ExpressionKind, prefixed: bool) -> String {
        let message = match self {
            Self::Operand => attribute_type_operand_error(kind),
            Self::Name(name) => {
                let valid_types = if prefixed {
                    "{S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
                } else {
                    "{N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
                };
                format!(
                    "Invalid {kind}: Invalid attribute type name found; type: {name}, valid \
                     types: {valid_types}"
                )
            }
        };
        validation_message(message, prefixed)
    }
}

pub(super) fn validate_bound_function_operands<'a>(
    expression: &str,
    kind: ExpressionKind,
    values: Option<&'a crate::AttributeMap>,
    prefixed: bool,
) -> Result<Option<AttributeTypeError<'a>>, String> {
    use crate::AttributeValue;

    let Some(values) = values else {
        return Ok(None);
    };
    let mut next = [0, 0];
    let mut attribute_type_error = None;
    for (open, _) in expression.match_indices('(') {
        for (index, name) in ["begins_with", "attribute_type"].into_iter().enumerate() {
            let start = open.saturating_sub(name.len());
            if start < next[index]
                || !expression
                    .get(start..open)
                    .is_some_and(|text| text.eq_ignore_ascii_case(name))
            {
                continue;
            }
            let Some(close) = closing_paren(expression, open) else {
                next[index] = expression.len();
                continue;
            };
            next[index] = close + 1;
            let Some(operand) =
                split_top_level_args(expression.get(open + 1..close).unwrap_or_default())
                    .nth(1)
                    .map(str::trim)
                    .filter(|operand| operand.starts_with(':'))
                    .and_then(|operand| values.get(operand))
            else {
                continue;
            };
            if index == 0 {
                if !matches!(operand, AttributeValue::S(_) | AttributeValue::B(_)) {
                    return Err(validation_message(
                        format!(
                            "Invalid {kind}: Incorrect operand type for operator or function; \
                             operator or function: begins_with, operand type: {}",
                            operand.variant_name()
                        ),
                        prefixed,
                    ));
                }
            } else {
                attribute_type_error = match operand {
                    AttributeValue::S(name)
                        if matches!(
                            name.as_str(),
                            "S" | "SS" | "N" | "NS" | "B" | "BS" | "BOOL" | "NULL" | "L" | "M"
                        ) =>
                    {
                        None
                    }
                    AttributeValue::S(name) => Some(AttributeTypeError::Name(name)),
                    _ => Some(AttributeTypeError::Operand),
                };
                if attribute_type_error.is_some() {
                    next[index] = expression.len();
                }
            }
        }
    }
    Ok(attribute_type_error)
}

fn attribute_type_operand_error(kind: ExpressionKind) -> String {
    format!(
        "Invalid {kind}: Incorrect operand type for operator or function; operator or function: \
         attribute_type, operand type: \
         {{FS,NULL,DICT,DOUBLESET,M,DOUBLE,SS,DECIMALSET,S,INT,HDS,FLOAT,B,INTSET,L,DECIMAL,N,NS,\
         BOOL,BS,HD}}"
    )
}

/// `<`, `<=`, `>` and `>=` order only strings, numbers and binaries. A
/// placeholder directly beside the operator that holds another type is refused
/// with the operator's text. Operands of `size()` comparisons are not checked:
/// a type mismatch there evaluates false (probes P15, P16).
pub(super) fn validate_operator_value_operands(
    expression: &str,
    kind: ExpressionKind,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    if kind == ExpressionKind::Projection {
        return Ok(());
    }
    let Some(values) = values else {
        return Ok(());
    };
    let bytes = expression.as_bytes();
    let arithmetic = kind == ExpressionKind::Update;
    let mut index = 0usize;
    while index < bytes.len() {
        let byte = bytes[index];
        let is_operator = if arithmetic {
            matches!(byte, b'+' | b'-')
        } else {
            matches!(byte, b'<' | b'>')
        };
        if !is_operator {
            index += 1;
            continue;
        }
        let operator_start = index;
        index += 1;
        if !arithmetic && byte == b'<' && bytes.get(index) == Some(&b'>') {
            index += 1;
            continue;
        }
        if !arithmetic && bytes.get(index) == Some(&b'=') {
            index += 1;
        }
        let Some(operator) = expression.get(operator_start..index) else {
            continue;
        };
        let left_end = expression
            .get(..operator_start)
            .map_or(0, |left| left.trim_end().len());
        let left = &bytes[..left_end];
        // Keep the existing grouped-path behavior; function results still check
        // literal operands.
        if expression
            .get(..left_end)
            .is_some_and(is_parenthesized_path)
        {
            continue;
        }
        let left_start = left
            .iter()
            .rposition(|byte| !is_placeholder_byte(*byte))
            .map_or(0, |position| position + 1);
        let right_start = index
            + bytes[index..]
                .iter()
                .take_while(|byte| byte.is_ascii_whitespace())
                .count();
        let right_end = right_start
            + bytes[right_start..]
                .iter()
                .take_while(|byte| is_placeholder_byte(**byte))
                .count();
        for key in [
            expression.get(left_start..left_end),
            expression.get(right_start..right_end),
        ]
        .into_iter()
        .flatten()
        .filter(|key| key.starts_with(':'))
        {
            if let Some(value) = values.get(key)
                && !(matches!(value, crate::AttributeValue::N(_))
                    || (!arithmetic
                        && matches!(
                            value,
                            crate::AttributeValue::S(_) | crate::AttributeValue::B(_)
                        )))
            {
                return Err(validation_message(
                    format!(
                        "Invalid {kind}: Incorrect operand type for operator or function; \
                         operator or function: {operator}, operand type: {}",
                        value.variant_name()
                    ),
                    prefixed,
                ));
            }
        }
    }
    Ok(())
}

/// Split at top-level commas, including empty and trailing operands.
pub(super) fn split_top_level_args(args: &str) -> impl Iterator<Item = &str> + Clone {
    let mut start = 0;
    top_level_delimiters(args, b',')
        .chain(std::iter::once(args.len()))
        .map(move |end| {
            let part = args.get(start..end).unwrap_or_default();
            start = end + 1;
            part
        })
}

pub(super) fn top_level_delimiters(
    expression: &str,
    separator: u8,
) -> impl Iterator<Item = usize> + Clone {
    let mut parentheses = 0usize;
    let mut brackets = 0usize;
    expression
        .bytes()
        .enumerate()
        .filter_map(move |(index, byte)| {
            match byte {
                b'(' => parentheses += 1,
                b')' => parentheses = parentheses.saturating_sub(1),
                b'[' => brackets += 1,
                b']' => brackets = brackets.saturating_sub(1),
                _ => {}
            }
            (byte == separator && parentheses == 0 && brackets == 0).then_some(index)
        })
}

pub(super) fn validate_list_append_value_operands(
    expression: &str,
    kind: ExpressionKind,
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    if kind != ExpressionKind::Update {
        return Ok(());
    }
    let Some(values) = values else { return Ok(()) };
    for (open, _) in expression.match_indices('(').filter(|(open, _)| {
        expression
            .get(..*open)
            .is_some_and(|prefix| prefix.ends_with("list_append"))
    }) {
        let Some(close) = closing_paren(expression, open) else {
            continue;
        };
        let Some(args) = expression.get(open + 1..close) else {
            continue;
        };
        for argument in split_top_level_args(args).filter(|arg| !arg.trim().is_empty()) {
            if let Some(value) = values.get(argument.trim())
                && !matches!(value, crate::AttributeValue::L(_))
            {
                return Err(validation_message(
                    format!(
                        "Invalid {kind}: Incorrect operand type for operator or function; \
                         operator or function: list_append, operand type: {}",
                        value.variant_name()
                    ),
                    prefixed,
                ));
            }
        }
    }
    Ok(())
}
fn is_document_path_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '#' | '.' | '[' | ']')
}

fn is_placeholder_byte(byte: u8) -> bool {
    byte == b':' || byte == b'_' || byte.is_ascii_alphanumeric()
}

pub(super) fn non_distinct_operand_error(
    expression: &str,
    kind: ExpressionKind,
    names: Option<&crate::VecMap<String, String>>,
) -> Option<String> {
    if !matches!(kind, ExpressionKind::Condition | ExpressionKind::Filter) {
        return None;
    }
    let mut lexer = Lexer::<false>::new(expression);
    let tokens = std::iter::from_fn(move || {
        let token = lexer.next_token(None);
        (token.kind != TokenKind::Eof).then(|| (token.kind, lexer.text(token)))
    })
    .collect::<SmallVec<[_; 64]>>();
    let operands = OperandScan {
        tokens: &tokens,
        names,
    };
    for function in ["contains", "begins_with", "attribute_type"] {
        for (at, window) in tokens.windows(2).enumerate() {
            if window[0].1 != function || window[1].0 != TokenKind::LeftParen {
                continue;
            }
            let Some((first, comma)) = operands.path_from(at + 2, TokenKind::Comma) else {
                continue;
            };
            let Some((second, _)) = operands.path_from(comma + 1, TokenKind::RightParen) else {
                continue;
            };
            if let Some(error) = distinct_error(kind, &first, &second, function) {
                return Some(error);
            }
        }
    }
    for (at, &(token, operator)) in tokens.iter().enumerate() {
        if token == TokenKind::Ident
            && let Some(error) = operands.repeated_in_range_or_list(at, kind)
        {
            return Some(error);
        }
        if token.comparison().is_none() {
            continue;
        }
        if let (Some(first), Some(second)) = (
            operands.path_ending_at(at),
            operands.path_starting_at(at + 1),
        ) && let Some(error) = distinct_error(kind, &first, &second, operator)
        {
            return Some(error);
        }
    }
    None
}

fn distinct_error<'a>(
    kind: ExpressionKind,
    first: &OperandPath<'a>,
    second: &OperandPath<'a>,
    operator: &str,
) -> Option<String> {
    (first == second).then(|| {
        format!(
            "Invalid {kind}: The first operand must be distinct from the remaining operands for \
             this operator or function; operator: {operator}, first operand: [{}]",
            message_path(first)
        )
    })
}

/// One element of an operand's path, borrowed from the expression or its names.
#[derive(PartialEq, Eq)]
enum OperandElement<'a> {
    Name(&'a str),
    Index(usize),
}

/// The elements of the `AttributePath` that the condition parser builds.
type OperandPath<'a> = SmallVec<[OperandElement<'a>; 8]>;

/// Reads path operands around a token.
struct OperandScan<'a> {
    tokens: &'a [(TokenKind, &'a str)],
    names: Option<&'a crate::VecMap<String, String>>,
}

impl<'a> OperandScan<'a> {
    fn kind(&self, at: usize) -> Option<TokenKind> {
        self.tokens.get(at).map(|token| token.0)
    }

    fn name(&self, at: usize) -> Option<&'a str> {
        match *self.tokens.get(at)? {
            (TokenKind::Ident, name) => Some(name),
            (TokenKind::Name, name) => self.names?.get(name).map(String::as_str),
            _ => None,
        }
    }

    /// The path starting at `at` and the position after it.
    fn path(&self, mut at: usize) -> Option<(OperandPath<'a>, usize)> {
        let mut path = OperandPath::new();
        path.push(OperandElement::Name(self.name(at)?));
        at += 1;
        loop {
            match self.kind(at) {
                Some(TokenKind::Dot) => {
                    path.push(OperandElement::Name(self.name(at + 1)?));
                    at += 2;
                }
                Some(TokenKind::LeftBracket) => {
                    path.push(OperandElement::Index(
                        self.tokens.get(at + 1)?.1.parse().ok()?,
                    ));
                    at += 3;
                }
                // A function call is not a path.
                Some(TokenKind::LeftParen) => return None,
                _ => return Some((path, at)),
            }
        }
    }

    /// A function argument: a path in any parentheses, ended by `end`.
    fn path_from(&self, mut at: usize, end: TokenKind) -> Option<(OperandPath<'a>, usize)> {
        let mut open = 0;
        while self.kind(at) == Some(TokenKind::LeftParen) {
            open += 1;
            at += 1;
        }
        let (path, mut at) = self.path(at)?;
        for _ in 0..open {
            (self.kind(at) == Some(TokenKind::RightParen)).then_some(())?;
            at += 1;
        }
        (self.kind(at) == Some(end)).then_some((path, at))
    }

    fn path_starting_at(&self, mut at: usize) -> Option<OperandPath<'a>> {
        while self.kind(at) == Some(TokenKind::LeftParen) {
            at += 1;
        }
        self.path(at).map(|(path, _)| path)
    }

    /// The keyword at `at` when it repeats its left path among the operands
    /// of `BETWEEN` or `IN`.
    fn repeated_in_range_or_list(&self, at: usize, kind: ExpressionKind) -> Option<String> {
        let word = self.tokens.get(at)?.1;
        let (operator, mut others) = if word.eq_ignore_ascii_case("BETWEEN") {
            let and = self
                .tokens
                .iter()
                .skip(at)
                .position(|token| token.1.eq_ignore_ascii_case("AND"))?
                + at;
            (
                "BETWEEN",
                SmallVec::<[usize; 8]>::from_slice(&[at + 1, and + 1]),
            )
        } else if word.eq_ignore_ascii_case("IN") {
            ("IN", SmallVec::from_slice(&[at + 2]))
        } else {
            return None;
        };
        let first = self.path_ending_at(at)?;
        if operator == "IN" {
            let mut depth = 0usize;
            for (position, token) in self.tokens.iter().enumerate().skip(at + 1) {
                match token.0 {
                    TokenKind::LeftParen => depth += 1,
                    TokenKind::RightParen if depth <= 1 => break,
                    TokenKind::RightParen => depth -= 1,
                    TokenKind::Comma if depth == 1 => others.push(position + 1),
                    _ => {}
                }
            }
        }
        others.into_iter().find_map(|position| {
            let other = self.path_starting_at(position)?;
            distinct_error(kind, &first, &other, operator)
        })
    }

    /// The path operand just before the operator at `operator`.
    fn path_ending_at(&self, operator: usize) -> Option<OperandPath<'a>> {
        let mut start = operator;
        let mut closed = 0;
        while self.kind(start.checked_sub(1)?) == Some(TokenKind::RightParen) {
            start -= 1;
            closed += 1;
        }
        let end = start;
        loop {
            start = start.checked_sub(1)?;
            if self.kind(start) == Some(TokenKind::RightBracket) {
                start = start.checked_sub(2)?;
                continue;
            }
            match start.checked_sub(1).and_then(|before| self.kind(before)) {
                Some(TokenKind::Dot) => start -= 1,
                _ => break,
            }
        }
        let (path, path_end) = self.path(start)?;
        (path_end == end).then_some(())?;
        for _ in 0..closed {
            start = start.checked_sub(1)?;
            (self.kind(start) == Some(TokenKind::LeftParen)).then_some(())?;
        }
        // `size(a) = a` compares a size, not the path inside the call.
        let called = closed > 0
            && start.checked_sub(1).is_some_and(|before| {
                let (kind, word) = self.tokens[before];
                kind == TokenKind::Ident
                    && !["AND", "OR", "NOT"]
                        .iter()
                        .any(|keyword| word.eq_ignore_ascii_case(keyword))
            });
        (!called).then_some(path)
    }
}

fn message_path(path: &[OperandElement<'_>]) -> String {
    let mut text = String::new();
    for (position, element) in path.iter().enumerate() {
        if position > 0 {
            text.push_str(", ");
        }
        match element {
            OperandElement::Name(name) => text.push_str(name),
            OperandElement::Index(index) => {
                let _ = write!(text, "[{index}]");
            }
        }
    }
    text
}

fn is_parenthesized_path(expression: &str) -> bool {
    let Some(inner_end) = expression.strip_suffix(')') else {
        return false;
    };
    let Some((prefix, path)) = inner_end.rsplit_once('(') else {
        return false;
    };
    let prefix = prefix.trim_end();
    let preceding_word = prefix
        .rsplit(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        .next()
        .unwrap_or_default();
    if FUNCTIONS
        .iter()
        .any(|(function, _)| preceding_word == *function)
    {
        return false;
    }
    let path = path.trim();
    !path.is_empty() && path.chars().all(is_document_path_char)
}
