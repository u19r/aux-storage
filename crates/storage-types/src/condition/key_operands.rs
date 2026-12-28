//! Key operand types that must survive the condition tree's scalar conversion.

use smallvec::SmallVec;

use super::parser_impl::{ConditionBindings, ConditionTokenObserver, Lexer, Token};
use crate::{
    AttributeValue, KeyAttributeType, StorageError, StorageResult, expression_tokens::TokenKind,
};

pub const KEY_CONDITION_TYPE_MISMATCH: &str = "One or more parameter values were invalid: \
                                               Condition parameter type does not match schema type";

type OperandTypes = SmallVec<[Option<KeyAttributeType>; 2]>;

fn key_operand_type(value: &AttributeValue) -> Option<KeyAttributeType> {
    match value {
        AttributeValue::S(_) => Some(KeyAttributeType::S),
        AttributeValue::N(_) => Some(KeyAttributeType::N),
        AttributeValue::B(_) => Some(KeyAttributeType::B),
        _ => None,
    }
}

fn validate_operand_types(
    field: &str,
    types: &OperandTypes,
    key_type: &impl Fn(&str) -> Option<KeyAttributeType>,
) -> StorageResult<()> {
    for kind in types {
        if key_type(field).is_some_and(|expected| *kind != Some(expected)) {
            return Err(StorageError::validation(KEY_CONDITION_TYPE_MISMATCH));
        }
    }
    Ok(())
}

/// Token clauses end at AND, except for BETWEEN's AND. Preserve the lexical
/// exclusions used by Query before schema and filter validation.
#[derive(Clone, Default)]
pub(super) struct OperandClause<'a> {
    field: Option<&'a str>,
    types: OperandTypes,
    ignored: bool,
    between_and_pending: bool,
}

impl<'a> OperandClause<'a> {
    fn observe(
        &mut self,
        token: &Token<'a>,
        bindings: ConditionBindings<'a>,
    ) -> Option<(&'a str, OperandTypes)> {
        match token {
            Token::Kind(TokenKind::And) if self.between_and_pending => {
                self.between_and_pending = false
            }
            Token::Kind(TokenKind::And) | Token::Kind(TokenKind::Eof) => {
                let clause = std::mem::take(self);
                if !clause.ignored && !clause.types.is_empty() {
                    return clause.field.map(|field| (field, clause.types));
                }
            }
            Token::Kind(TokenKind::Between) => self.between_and_pending = true,
            Token::Identifier(name) if self.field.is_none() => self.field = Some(name),
            Token::AttributeName(name) if self.field.is_none() => {
                self.field = bindings.name(name).map(String::as_str);
            }
            Token::Kind(TokenKind::Dot)
            | Token::Kind(TokenKind::LeftBracket)
            | Token::Kind(TokenKind::Size)
            | Token::Kind(TokenKind::Contains)
            | Token::Kind(TokenKind::AttributeType)
            | Token::Kind(TokenKind::AttributeExists)
            | Token::Kind(TokenKind::AttributeNotExists)
            | Token::Kind(TokenKind::In)
            | Token::Kind(TokenKind::Or)
            | Token::Kind(TokenKind::Not)
            | Token::Kind(TokenKind::NotEqual) => self.ignored = true,
            Token::AttributeValue(name) if !self.ignored => {
                if let Some(value) = bindings.value(name) {
                    self.types.push(key_operand_type(value));
                }
            }
            _ => {}
        }
        None
    }
}

/// Placeholder requirements collected with a Query's key condition. The
/// current table definitions are still checked in each native attempt.
pub struct KeyConditionOperandTypes(SmallVec<[(String, OperandTypes); 2]>);

impl KeyConditionOperandTypes {
    pub fn validate(
        &self,
        key_type: impl Fn(&str) -> Option<KeyAttributeType>,
    ) -> StorageResult<()> {
        self.0
            .iter()
            .try_for_each(|(field, types)| validate_operand_types(field, types, &key_type))
    }
}

#[derive(Default)]
pub(super) struct KeyOperandCollector<'a> {
    clause: OperandClause<'a>,
    completed: SmallVec<[(&'a str, OperandTypes); 2]>,
}

impl<'a> ConditionTokenObserver<'a> for KeyOperandCollector<'a> {
    type Checkpoint = (OperandClause<'a>, usize);

    fn checkpoint(&self) -> Self::Checkpoint {
        (self.clause.clone(), self.completed.len())
    }

    fn restore(&mut self, (clause, completed): Self::Checkpoint) {
        self.clause = clause;
        self.completed.truncate(completed);
    }

    fn accepts_binding(token: &str) -> bool {
        // Query's previous subset maps contained only nonempty ASCII bindings.
        token.len() > 1 && token.is_ascii()
    }

    fn observe(&mut self, token: &Token<'a>, bindings: ConditionBindings<'a>) {
        if let Some(requirement) = self.clause.observe(token, bindings) {
            self.completed.push(requirement);
        }
    }
}

impl KeyOperandCollector<'_> {
    pub(super) fn finish(self) -> KeyConditionOperandTypes {
        KeyConditionOperandTypes(
            self.completed
                .into_iter()
                .map(|(field, operand_type)| (field.to_owned(), operand_type))
                .collect(),
        )
    }
}

pub(super) fn validate_key_operands(
    expression: &str,
    bindings: ConditionBindings<'_>,
    key_type: impl Fn(&str) -> Option<KeyAttributeType>,
) -> StorageResult<()> {
    let mut lexer = Lexer::new(expression);
    let mut clause = OperandClause::default();
    loop {
        let token = lexer
            .next_condition_token()
            .map_err(StorageError::validation)?;
        if let Some((field, types)) = clause.observe(&token, bindings) {
            validate_operand_types(field, &types, &key_type)?;
        }
        if matches!(token, Token::Kind(TokenKind::Eof)) {
            return Ok(());
        }
    }
}
