use std::collections::HashMap;

use crate::{
    AttributeValue, AttributeValueLookup, VecMap,
    condition::{
        AttributePath, Condition, Operand, PathElement, SizeComparison,
        evaluate_condition::attribute_size, helpers::validate_between_bounds,
    },
    expression_grammar::ExpressionGrammar,
    expression_tokens::{Lexer as ExpressionLexer, TokenKind},
};

pub(super) trait ExpressionNameLookup {
    fn get_expression_name(&self, placeholder: &str) -> Option<&String>;
}

// Legacy SQL/KV callers and their tests still use this lookup. The new
// operation path calls the VecMap/AttributeMap parser; remove this adapter
// with those callers at the public cutover.
impl ExpressionNameLookup for HashMap<String, String> {
    fn get_expression_name(&self, placeholder: &str) -> Option<&String> {
        self.get(placeholder)
    }
}

impl ExpressionNameLookup for VecMap<String, String> {
    fn get_expression_name(&self, placeholder: &str) -> Option<&String> {
        self.get(placeholder)
    }
}

#[derive(Clone, PartialEq)]
pub(super) enum Token<'a> {
    Identifier(&'a str),
    AttributeName(&'a str),
    AttributeValue(&'a str),
    String(String),
    Number(&'a str),
    Kind(TokenKind),
}

impl std::fmt::Debug for Token<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (label, value): (&str, &dyn std::fmt::Debug) = match self {
            Self::Identifier(value) => ("Identifier", value),
            Self::AttributeName(value) => ("AttributeName", value),
            Self::AttributeValue(value) => ("AttributeValue", value),
            Self::String(value) => ("String", value),
            Self::Number(value) => ("Number", value),
            Self::Kind(kind) => return std::fmt::Debug::fmt(kind, formatter),
        };
        formatter.debug_tuple(label).field(value).finish()
    }
}

pub(super) type Lexer<'a> = ExpressionLexer<'a, true>;

impl<'a> ExpressionLexer<'a, true> {
    pub(super) fn next_condition_token(&mut self) -> Result<Token<'a>, String> {
        let mut literal = String::new();
        let token = self.next_token(Some(&mut literal));
        let text = || self.text(token);
        Ok(match token.kind {
            TokenKind::Ident => Token::Identifier(text()),
            TokenKind::Name => Token::AttributeName(text()),
            TokenKind::Value => Token::AttributeValue(text()),
            TokenKind::Number => Token::Number(text()),
            TokenKind::String => Token::String(literal),
            TokenKind::UnterminatedString => return Err("Unterminated string literal".to_string()),
            TokenKind::Invalid | TokenKind::Plus | TokenKind::Minus => {
                return Err(format!(
                    "Unexpected character: {}",
                    text().chars().next().unwrap_or_default()
                ));
            }
            kind => Token::Kind(kind),
        })
    }
}

impl Token<'_> {
    fn comparison_operator(&self) -> Option<SizeComparison> {
        match self {
            Self::Kind(kind) => kind.comparison(),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct ConditionBindings<'a> {
    pub names: Option<&'a dyn ExpressionNameLookup>,
    pub values: Option<&'a dyn AttributeValueLookup>,
}

impl<'a> ConditionBindings<'a> {
    pub(super) fn name(self, token: &str) -> Option<&'a String> {
        self.names?.get_expression_name(token)
    }

    pub(super) fn value(self, token: &str) -> Option<&'a AttributeValue> {
        self.values?.get_attribute_value(token)
    }
}

pub(super) trait ConditionTokenObserver<'a> {
    type Checkpoint;

    fn checkpoint(&self) -> Self::Checkpoint;

    fn restore(&mut self, checkpoint: Self::Checkpoint);

    fn accepts_binding(_token: &str) -> bool {
        true
    }

    fn observe(&mut self, _token: &Token<'a>, _bindings: ConditionBindings<'a>) {}
}

impl<'a> ConditionTokenObserver<'a> for () {
    type Checkpoint = ();

    fn checkpoint(&self) {}

    fn restore(&mut self, (): ()) {}
}

pub(super) struct Parser<'a, Observe> {
    lexer: Lexer<'a>,
    current_token: Token<'a>,
    bindings: ConditionBindings<'a>,
    observer: Observe,
}

impl<'a, Observe: ConditionTokenObserver<'a>> Parser<'a, Observe> {
    pub(super) fn new(
        mut lexer: Lexer<'a>,
        bindings: ConditionBindings<'a>,
        mut observer: Observe,
    ) -> Result<Self, String> {
        let current_token = lexer.next_condition_token()?;
        observer.observe(&current_token, bindings);
        Ok(Self {
            lexer,
            current_token,
            bindings,
            observer,
        })
    }

    pub(super) fn into_observer(self) -> Observe {
        self.observer
    }

    fn advance(&mut self) -> Result<(), String> {
        self.current_token = self.lexer.next_condition_token()?;
        self.observer.observe(&self.current_token, self.bindings);
        Ok(())
    }

    fn name(&self, token: &str) -> Option<&'a String> {
        if Observe::accepts_binding(token) {
            self.bindings.name(token)
        } else {
            None
        }
    }

    fn value(&self, token: &str) -> Option<&'a AttributeValue> {
        if Observe::accepts_binding(token) {
            self.bindings.value(token)
        } else {
            None
        }
    }

    fn expect_token(&mut self, expected: TokenKind) -> Result<(), String> {
        if self.current_token == Token::Kind(expected) {
            self.advance()
        } else {
            Err(format!(
                "Expected {expected:?}, found {:?}",
                self.current_token
            ))
        }
    }

    /// The left operand of `(operand) <comparison>`. On any other shape the
    /// parser is rewound so the parenthesis opens a condition group.
    fn try_parse_parenthesized_operand(&mut self) -> Option<Operand> {
        let lexer = self.lexer;
        let token = self.current_token.clone();
        let checkpoint = self.observer.checkpoint();
        if let Ok(operand) = self.parse_grouped_operand()
            && (self.current_token.comparison_operator().is_some()
                || matches!(
                    self.current_token,
                    Token::Kind(TokenKind::Between | TokenKind::In)
                ))
        {
            return Some(operand);
        }
        self.lexer = lexer;
        self.current_token = token;
        self.observer.restore(checkpoint);
        None
    }

    fn parse_grouped_operand(&mut self) -> Result<Operand, String> {
        self.expect_token(TokenKind::LeftParen)?;
        // One level only: retrying every depth of `((((` would be quadratic.
        if self.current_token == Token::Kind(TokenKind::LeftParen) {
            return Err("Expected operand".to_string());
        }
        let operand = self.operand()?;
        self.expect_token(TokenKind::RightParen)?;
        Ok(operand)
    }

    fn parse_function_field(&mut self) -> Result<AttributePath, String> {
        self.advance()?;
        self.expect_token(TokenKind::LeftParen)?;
        self.path()
    }

    /// A path, a value or `size(path)`, in any number of parentheses.
    fn operand(&mut self) -> Result<Operand, String> {
        match self.current_token {
            Token::Kind(TokenKind::Size) => self.size_operand(),
            Token::Identifier(_) | Token::AttributeName(_) => self.path().map(Operand::Path),
            Token::Kind(TokenKind::LeftParen) => {
                self.advance()?;
                let operand = self.operand()?;
                self.expect_token(TokenKind::RightParen)?;
                Ok(operand)
            }
            _ => self.parse_attribute_value().map(Operand::Value),
        }
    }

    /// `size(path)`, or the size of a literal, which is a literal itself.
    fn size_operand(&mut self) -> Result<Operand, String> {
        self.advance()?;
        self.expect_token(TokenKind::LeftParen)?;
        let operand = if matches!(
            self.current_token,
            Token::Identifier(_) | Token::AttributeName(_)
        ) {
            Operand::Size(self.path()?)
        } else {
            let size = attribute_size(&self.parse_attribute_value()?).ok_or_else(|| {
                "Invalid ConditionExpression: Incorrect operand type for operator or function; \
                 operator or function: size"
                    .to_string()
            })?;
            Operand::Value(AttributeValue::N(size.to_string()))
        };
        self.expect_token(TokenKind::RightParen)?;
        Ok(operand)
    }

    /// The two operands of `begins_with` and `contains`, after the function
    /// name. A path may not be repeated.
    fn function_operands(&mut self, function: &str) -> Result<(Operand, Operand), String> {
        self.advance()?;
        self.expect_token(TokenKind::LeftParen)?;
        let first = self.function_argument()?;
        self.expect_token(TokenKind::Comma)?;
        let second = self.function_argument()?;
        require_distinct(function, &first, &second)?;
        self.expect_token(TokenKind::RightParen)?;
        Ok((first, second))
    }

    fn function_argument(&mut self) -> Result<Operand, String> {
        if self.current_token == Token::Kind(TokenKind::Size) {
            return Err(format!("Expected value, found {:?}", self.current_token));
        }
        self.operand()
    }

    fn parse_path_name(&mut self, expected: &str) -> Result<String, String> {
        let name = match &self.current_token {
            Token::AttributeName(name) => self
                .name(name)
                .ok_or_else(|| {
                    format!("Attribute name {name} not found in ExpressionAttributeNames")
                })?
                .clone(),
            Token::Identifier(name) => (*name).to_string(),
            other => return Err(format!("Expected {expected}, found {other:?}")),
        };
        self.advance()?;
        Ok(name)
    }

    fn parse_attribute_value(&mut self) -> Result<AttributeValue, String> {
        match &self.current_token {
            Token::Kind(TokenKind::LeftParen) => {
                self.advance()?;
                let value = self.parse_attribute_value()?;
                self.expect_token(TokenKind::RightParen)?;
                Ok(value)
            }
            Token::AttributeValue(name) => {
                let value = self.value(name).ok_or_else(|| {
                    format!("Attribute value {name} not found in ExpressionAttributeValues")
                })?;
                self.advance()?;
                Ok(value.clone())
            }
            Token::String(_) => {
                let Token::String(value) =
                    std::mem::replace(&mut self.current_token, Token::Kind(TokenKind::Eof))
                else {
                    unreachable!("current token was checked as a string")
                };
                self.advance()?;
                Ok(AttributeValue::S(value))
            }
            Token::Number(value) => {
                let value = (*value).to_string();
                self.advance()?;
                Ok(AttributeValue::N(value))
            }
            _ => Err(format!("Expected value, found {:?}", self.current_token)),
        }
    }

    fn parse_in_values(&mut self) -> Result<Vec<Operand>, String> {
        // Read the next token before a missing first binding, preserving
        // lexical error order.
        let first = if let Token::AttributeValue(name) = self.current_token {
            let value = self.value(name);
            self.advance()?;
            Operand::Value(
                value
                    .ok_or_else(|| {
                        format!("Attribute value {name} not found in ExpressionAttributeValues")
                    })?
                    .clone(),
            )
        } else {
            self.operand()?
        };
        let mut values = vec![first];
        loop {
            match self.current_token {
                Token::Kind(TokenKind::Comma) => {
                    self.advance()?;
                    values.push(self.operand()?);
                }
                Token::Kind(TokenKind::RightParen) => return Ok(values),
                ref other => {
                    return Err(format!(
                        "Expected ',' or ')' in value list, found {other:?}"
                    ));
                }
            }
        }
    }

    fn parse_between_operands(&mut self) -> Result<(Operand, Operand), String> {
        self.advance()?;
        let lower = self.operand()?;
        self.expect_token(TokenKind::And)?;
        let upper = self.operand()?;
        validate_between_bounds(literal(&lower), literal(&upper), "ConditionExpression")?;
        Ok((lower, upper))
    }

    /// Everything that can follow a left operand.
    fn parse_comparison(&mut self, left: Operand) -> Result<Condition, String> {
        if let Some(operator) = self.current_token.comparison_operator() {
            self.advance()?;
            let right = self.operand()?;
            require_distinct(operator_symbol(operator), &left, &right)?;
            return Ok(compare(left, operator, right));
        }
        match self.current_token {
            Token::Kind(TokenKind::Between) => {
                let (lower, upper) = self.parse_between_operands()?;
                require_distinct("BETWEEN", &left, &lower)?;
                require_distinct("BETWEEN", &left, &upper)?;
                Ok(between(left, lower, upper))
            }
            Token::Kind(TokenKind::In) => {
                self.advance()?;
                self.expect_token(TokenKind::LeftParen)?;
                let values = self.parse_in_values()?;
                self.expect_token(TokenKind::RightParen)?;
                for value in &values {
                    require_distinct("IN", &left, value)?;
                }
                Ok(member_of(left, values))
            }
            _ => Err(match left {
                Operand::Path(field) => format!(
                    "Expected comparison operator after field {field}, found {:?}",
                    self.current_token
                ),
                Operand::Value(_) => format!(
                    "Expected comparison operator after value, found {:?}",
                    self.current_token
                ),
                Operand::Size(_) => {
                    "SIZE function must be followed by comparison operator".to_string()
                }
            }),
        }
    }

    pub(super) fn parse(&mut self) -> Result<Condition, String> {
        let condition = self.parse_condition_chain::<false>()?;

        if !matches!(self.current_token, Token::Kind(TokenKind::Eof)) {
            return Err(format!(
                "Unexpected token at end of expression: {:?}",
                self.current_token
            ));
        }

        Ok(condition)
    }
}

impl<'a, Observe: ConditionTokenObserver<'a>> ExpressionGrammar for Parser<'a, Observe> {
    type Error = String;
    type Condition = Condition;
    type Path = AttributePath;

    fn at(&self, kind: TokenKind) -> bool {
        self.current_token == Token::Kind(kind)
    }

    fn advance_token(&mut self) -> Result<(), String> {
        self.advance()
    }

    fn negate(condition: Condition) -> Condition {
        Condition::Not {
            condition: Box::new(condition),
        }
    }

    fn combine<const AND: bool>(left: Condition, right: Condition) -> Condition {
        let conditions = match (AND, left) {
            (true, Condition::And { mut conditions })
            | (false, Condition::Or { mut conditions }) => {
                conditions.push(right);
                conditions
            }
            (_, left) => vec![left, right],
        };
        if AND {
            Condition::And { conditions }
        } else {
            Condition::Or { conditions }
        }
    }

    fn path_root(&mut self) -> Result<AttributePath, String> {
        self.parse_path_name("attribute path")
            .map(AttributePath::top)
    }

    fn path_member(&mut self, path: &mut AttributePath) -> Result<(), String> {
        path.push(PathElement::Name(
            self.parse_path_name("attribute path segment")?,
        ));
        Ok(())
    }

    fn path_index(&mut self, path: &mut AttributePath) -> Result<(), String> {
        self.advance()?;
        let index = match &self.current_token {
            Token::Number(value) => value
                .parse::<usize>()
                .map_err(|_| format!("Expected list index in attribute path, found {value}"))?,
            other => {
                return Err(format!(
                    "Expected list index in attribute path, found {other:?}"
                ));
            }
        };
        self.advance()?;
        self.expect_token(TokenKind::RightBracket)?;
        path.push(PathElement::Index(index));
        Ok(())
    }

    fn primary_condition(&mut self) -> Result<Condition, String> {
        match &self.current_token {
            Token::Kind(TokenKind::LeftParen) => {
                if let Some(operand) = self.try_parse_parenthesized_operand() {
                    return self.parse_comparison(operand);
                }
                self.advance()?;
                let condition = self.parse_condition_chain::<false>()?;
                self.expect_token(TokenKind::RightParen)?;
                Ok(condition)
            }

            Token::Kind(TokenKind::AttributeExists) => {
                let field = self.parse_function_field()?;
                self.expect_token(TokenKind::RightParen)?;
                Ok(Condition::Exists { field })
            }

            Token::Kind(TokenKind::AttributeNotExists) => {
                let field = self.parse_function_field()?;
                self.expect_token(TokenKind::RightParen)?;
                Ok(Condition::NotExists { field })
            }

            Token::Kind(TokenKind::BeginsWith) => {
                Ok(match self.function_operands("begins_with")? {
                    (Operand::Path(field), Operand::Value(prefix)) => {
                        Condition::BeginsWith { field, prefix }
                    }
                    (value, prefix) => Condition::BeginsWithOperands { value, prefix },
                })
            }

            Token::Kind(TokenKind::Contains) => Ok(match self.function_operands("contains")? {
                (Operand::Path(field), Operand::Value(value)) => {
                    Condition::Contains { field, value }
                }
                (container, member) => Condition::ContainsOperands { container, member },
            }),

            Token::Kind(TokenKind::AttributeType) => {
                let field = self.parse_function_field()?;
                self.expect_token(TokenKind::Comma)?;
                let attribute_type = match self.parse_attribute_value()? {
                    AttributeValue::S(attribute_type) => attribute_type,
                    _ => {
                        return Err("Invalid ConditionExpression: Incorrect operand type for \
                                    operator or function; operator or function: attribute_type"
                            .to_string());
                    }
                };
                self.expect_token(TokenKind::RightParen)?;
                Ok(Condition::AttributeType {
                    field,
                    attribute_type,
                })
            }

            _ => {
                let left = self.operand()?;
                self.parse_comparison(left)
            }
        }
    }
}

fn literal(operand: &Operand) -> Option<&AttributeValue> {
    match operand {
        Operand::Value(value) => Some(value),
        Operand::Path(_) | Operand::Size(_) => None,
    }
}

fn operator_symbol(operator: SizeComparison) -> &'static str {
    match operator {
        SizeComparison::Equal => "=",
        SizeComparison::NotEqual => "<>",
        SizeComparison::LessThan => "<",
        SizeComparison::LessThanEqual => "<=",
        SizeComparison::GreaterThan => ">",
        SizeComparison::GreaterThanEqual => ">=",
    }
}

/// A path first operand may not appear again among the others.
fn require_distinct(operator: &str, first: &Operand, other: &Operand) -> Result<(), String> {
    if let (Operand::Path(field), Operand::Path(other)) = (first, other)
        && field == other
    {
        return Err(format!(
            "Invalid ConditionExpression: The first operand must be distinct from the remaining \
             operands for this operator or function; operator: {operator}, first operand: \
             [{field}]"
        ));
    }
    Ok(())
}

/// The operator that keeps the meaning when the two operands change sides.
fn mirrored(operator: SizeComparison) -> SizeComparison {
    match operator {
        SizeComparison::Equal | SizeComparison::NotEqual => operator,
        SizeComparison::LessThan => SizeComparison::GreaterThan,
        SizeComparison::LessThanEqual => SizeComparison::GreaterThanEqual,
        SizeComparison::GreaterThan => SizeComparison::LessThan,
        SizeComparison::GreaterThanEqual => SizeComparison::LessThanEqual,
    }
}

/// A path, or its size, compared to one literal keeps its own variant: key
/// bounds and the evaluator's allocation-free path match on those.
fn compare(left: Operand, operator: SizeComparison, right: Operand) -> Condition {
    match (left, right) {
        (Operand::Path(field), Operand::Value(value)) => compare_field(field, operator, value),
        (Operand::Value(value), Operand::Path(field)) => {
            compare_field(field, mirrored(operator), value)
        }
        (Operand::Size(field), Operand::Value(value)) => compare_size(field, operator, value),
        (Operand::Value(value), Operand::Size(field)) => {
            compare_size(field, mirrored(operator), value)
        }
        (left, right) => Condition::Compare {
            left,
            operator,
            right,
        },
    }
}

fn compare_field(
    field: AttributePath,
    operator: SizeComparison,
    value: AttributeValue,
) -> Condition {
    match operator {
        SizeComparison::Equal => Condition::Equal { field, value },
        SizeComparison::NotEqual => Condition::NotEqual { field, value },
        SizeComparison::LessThan => Condition::LessThan { field, value },
        SizeComparison::LessThanEqual => Condition::LessThanEqual { field, value },
        SizeComparison::GreaterThan => Condition::GreaterThan { field, value },
        SizeComparison::GreaterThanEqual => Condition::GreaterThanEqual { field, value },
    }
}

/// `size()` compares as a number with an `N` operand; any other type is a
/// mismatch, which the evaluator treats as unequal.
fn compare_size(
    field: AttributePath,
    operator: SizeComparison,
    value: AttributeValue,
) -> Condition {
    let size = match value {
        AttributeValue::N(number) => Some(number),
        _ => None,
    };
    if operator == SizeComparison::Equal {
        Condition::Size { field, size }
    } else {
        Condition::SizeCompare {
            field,
            operator,
            size,
        }
    }
}

fn between(left: Operand, lower: Operand, upper: Operand) -> Condition {
    match (left, lower, upper) {
        (Operand::Path(field), Operand::Value(min), Operand::Value(max)) => {
            Condition::Between { field, min, max }
        }
        (left, lower, upper) => Condition::And {
            conditions: vec![
                compare(left.clone(), SizeComparison::GreaterThanEqual, lower),
                compare(left, SizeComparison::LessThanEqual, upper),
            ],
        },
    }
}

fn member_of(left: Operand, members: Vec<Operand>) -> Condition {
    match left {
        Operand::Path(field) if members.iter().all(|member| literal(member).is_some()) => {
            Condition::In {
                field,
                values: members
                    .into_iter()
                    .filter_map(|member| match member {
                        Operand::Value(value) => Some(value),
                        Operand::Path(_) | Operand::Size(_) => None,
                    })
                    .collect(),
            }
        }
        left => Condition::Or {
            conditions: members
                .into_iter()
                .map(|member| compare(left.clone(), SizeComparison::Equal, member))
                .collect(),
        },
    }
}
