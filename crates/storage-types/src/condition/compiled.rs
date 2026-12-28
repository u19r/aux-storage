use super::{
    Condition, KeyConditionOperandTypes, evaluate_condition, evaluate_wire_condition,
    key_operands::KeyOperandCollector,
    parse_condition_expression_opt, parse_condition_expression_typed,
    parser_impl::{ConditionBindings, ExpressionNameLookup, Lexer, Parser},
};
use crate::{AttributeMap, AttributeValueLookup, StorageError, StorageResult, VecMap, WireItem};

/// A condition expression parsed once by the request owner. Every attempt and
/// every item of the request evaluates this value; nothing parses it again.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct CompiledCondition {
    condition: Condition,
}

impl CompiledCondition {
    /// `ConditionExpression` of PutItem, UpdateItem, DeleteItem and a
    /// transaction `ConditionCheck`. A parse error is the validation error
    /// "Invalid condition string" (`parse_condition_expression_opt`).
    pub fn compile_write(
        expression: Option<String>,
        names: Option<VecMap<String, String>>,
        values: Option<AttributeMap>,
    ) -> StorageResult<Option<Self>> {
        parse_condition_expression_opt(expression, names, values)
            .map(|condition| condition.map(|condition| Self { condition }))
    }

    /// `FilterExpression` of Query and Scan.
    pub fn compile_filter(
        expression: &str,
        names: Option<&VecMap<String, String>>,
        values: Option<&AttributeMap>,
    ) -> StorageResult<Self> {
        parse_condition_expression_typed(expression, names, values)
            .map(|condition| Self { condition })
            .map_err(|message| {
                StorageError::validation(message.replace("ConditionExpression", "FilterExpression"))
            })
    }

    /// `KeyConditionExpression` of Query. The key-schema rules
    /// (`validate_key_condition`) need the bound table and stay with it.
    pub fn compile_key_condition(
        expression: &str,
        names: Option<&VecMap<String, String>>,
        values: Option<&AttributeMap>,
    ) -> StorageResult<Self> {
        parse_condition_expression_typed(expression, names, values)
            .map(|condition| Self { condition })
            .map_err(key_condition_parse_error)
    }

    /// Prepare a checked Query's condition and retain its placeholder types
    /// for the schema check at the native attempt boundary.
    pub fn prepare_query_key(
        expression: &str,
        names: Option<&VecMap<String, String>>,
        values: Option<&AttributeMap>,
    ) -> StorageResult<(Self, KeyConditionOperandTypes)> {
        let mut parser = Parser::new(
            Lexer::new(expression),
            ConditionBindings {
                names: names.map(|names| names as &dyn ExpressionNameLookup),
                values: values.map(|values| values as &dyn AttributeValueLookup),
            },
            KeyOperandCollector::default(),
        )
        .map_err(key_condition_parse_error)?;
        let condition = parser.parse().map_err(key_condition_parse_error)?;
        Ok((Self { condition }, parser.into_observer().finish()))
    }

    #[must_use]
    pub fn condition(&self) -> &Condition {
        &self.condition
    }

    /// Evaluate against the protected old image of a write (`None`: no item).
    /// Borrowing keeps the successful path from cloning the image; callers
    /// clone only after a failed condition when the public error needs the old
    /// item.
    pub fn check_borrowed(&self, old: Option<&WireItem>) -> StorageResult<bool> {
        evaluate_wire_condition(old, &self.condition)
    }

    /// Evaluate a filter against one decoded item.
    #[must_use]
    pub fn matches(&self, item: &impl AttributeValueLookup) -> bool {
        evaluate_condition(item, &self.condition)
    }
}

fn key_condition_parse_error(error: String) -> StorageError {
    StorageError::validation(format!("Invalid key condition expression: {error}"))
}
