use std::collections::HashMap;

use crate::{
    AttributeMap, AttributeValue, AttributeValueLookup, KeyAttributeType, KeySchemaElement,
    KeyType, StorageError, StorageResult, VecMap,
    condition::{
        AttributePath, Condition,
        key_operands::validate_key_operands,
        parser_impl::{ConditionBindings, ExpressionNameLookup, Lexer, Parser},
    },
};

pub fn parse_condition_expression_opt(
    condition_expression: Option<String>,
    expression_attribute_names: Option<VecMap<String, String>>,
    expression_attribute_values: Option<AttributeMap>,
) -> StorageResult<Option<Condition>> {
    let Some(condition_expression) = condition_expression else {
        return Ok(None);
    };
    parse_condition_expression_typed(
        &condition_expression,
        expression_attribute_names.as_ref(),
        expression_attribute_values.as_ref(),
    )
    .map(Some)
    .map_err(|error| invalid_condition_parse_error(&error))
}

/// Returns an error if the condition expression cannot be parsed.
pub fn parse_condition_expression(
    condition_expression: &str,
    expression_attribute_names: Option<&HashMap<String, String>>,
    expression_attribute_values: Option<&HashMap<String, AttributeValue>>,
) -> Result<Condition, String> {
    parse_condition_expression_with_lookups(
        condition_expression,
        expression_attribute_names.map(|names| names as &dyn ExpressionNameLookup),
        expression_attribute_values.map(|values| values as &dyn AttributeValueLookup),
    )
}

pub fn parse_condition_expression_typed(
    condition_expression: &str,
    expression_attribute_names: Option<&VecMap<String, String>>,
    expression_attribute_values: Option<&AttributeMap>,
) -> Result<Condition, String> {
    parse_condition_expression_with_lookups(
        condition_expression,
        expression_attribute_names.map(|names| names as &dyn ExpressionNameLookup),
        expression_attribute_values.map(|values| values as &dyn AttributeValueLookup),
    )
}

fn parse_condition_expression_with_lookups(
    condition_expression: &str,
    expression_attribute_names: Option<&dyn ExpressionNameLookup>,
    expression_attribute_values: Option<&dyn AttributeValueLookup>,
) -> Result<Condition, String> {
    Parser::new(
        Lexer::new(condition_expression),
        ConditionBindings {
            names: expression_attribute_names,
            values: expression_attribute_values,
        },
        (),
    )?
    .parse()
}

/// Rejects a key-condition operand whose type differs from the type of the
/// key attribute it is compared to. `key_type` returns the declared type of a
/// key attribute and `None` for other attributes.
pub fn validate_key_condition_operand_types(
    key_condition_expression: &str,
    expression_attribute_names: Option<&VecMap<String, String>>,
    expression_attribute_values: Option<&AttributeMap>,
    key_type: impl Fn(&str) -> Option<KeyAttributeType>,
) -> StorageResult<()> {
    validate_key_operands(
        key_condition_expression,
        ConditionBindings {
            names: expression_attribute_names.map(|names| names as &dyn ExpressionNameLookup),
            values: expression_attribute_values.map(|values| values as &dyn AttributeValueLookup),
        },
        key_type,
    )
}

/// Validates the subset of condition expressions accepted as a DynamoDB
/// `KeyConditionExpression`.
///
/// The parser intentionally accepts the broader condition grammar because the
/// same AST is also used for filters and conditional writes.  Key conditions
/// add the partition-key equality and sort-key operator rules at this boundary.
pub fn validate_key_condition(
    condition: &Condition,
    key_schema: &[KeySchemaElement],
) -> Result<(), String> {
    let count = count_key_conditions(condition)?;
    let partition_count = key_schema
        .iter()
        .filter(|key| key.key_type == KeyType::Hash)
        .count();
    if partition_count > 1 || key_schema.len() - partition_count > 1 {
        return validate_multi_attribute_key_condition(condition, key_schema);
    }
    let mut validator = KeyConditionValidator::new(key_schema, count)?;
    validator.visit(condition)?;
    validator.finish()
}

fn count_key_conditions(condition: &Condition) -> Result<usize, String> {
    match condition {
        Condition::And { conditions } => conditions
            .iter()
            .try_fold(0, |count, clause| Ok(count + count_key_conditions(clause)?)),
        Condition::Equal { field, .. }
        | Condition::LessThan { field, .. }
        | Condition::LessThanEqual { field, .. }
        | Condition::GreaterThan { field, .. }
        | Condition::GreaterThanEqual { field, .. }
        | Condition::Between { field, .. }
        | Condition::BeginsWith { field, .. }
            if field.top_level().is_none() =>
        {
            Err("KeyConditionExpressions cannot have conditions on nested attributes".to_string())
        }
        _ => Ok(1),
    }
}

struct KeyConditionValidator<'a> {
    condition_count: usize,
    hash_key: &'a str,
    range_key: Option<&'a str>,
    hash_equality_seen: bool,
    range_condition_seen: bool,
    non_key_condition_seen: bool,
}

const INVALID_OPERATOR: &str =
    "Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression";
const NESTED_OPERATIONS: &str =
    "Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested operations";
const ONE_CONDITION_PER_KEY: &str = "Invalid KeyConditionExpression: KeyConditionExpressions must \
                                     only contain one condition per key";

impl<'a> KeyConditionValidator<'a> {
    fn new(key_schema: &'a [KeySchemaElement], condition_count: usize) -> Result<Self, String> {
        let hash_key = key_schema
            .iter()
            .find(|key| key.key_type == KeyType::Hash)
            .map(|key| key.attribute_name.as_str())
            .ok_or_else(|| "table hash key schema missing".to_string())?;
        let range_key = key_schema
            .iter()
            .find(|key| key.key_type == KeyType::Range)
            .map(|key| key.attribute_name.as_str());
        Ok(Self {
            condition_count,
            hash_key,
            range_key,
            hash_equality_seen: false,
            range_condition_seen: false,
            non_key_condition_seen: false,
        })
    }

    fn visit(&mut self, condition: &Condition) -> Result<(), String> {
        match condition {
            Condition::And { conditions } => self.visit_and(conditions),
            Condition::Equal { field, .. } if field == self.hash_key => {
                if self.hash_equality_seen {
                    return Err(ONE_CONDITION_PER_KEY.to_string());
                }
                self.hash_equality_seen = true;
                Ok(())
            }
            Condition::Equal { field, .. }
            | Condition::LessThan { field, .. }
            | Condition::LessThanEqual { field, .. }
            | Condition::GreaterThan { field, .. }
            | Condition::GreaterThanEqual { field, .. }
            | Condition::Between { field, .. }
            | Condition::BeginsWith { field, .. } => self.visit_range(field),
            Condition::Size { .. } | Condition::SizeCompare { .. } => {
                Err(NESTED_OPERATIONS.to_string())
            }
            _ => Err(INVALID_OPERATOR.to_string()),
        }
    }

    fn visit_and(&mut self, conditions: &[Condition]) -> Result<(), String> {
        if conditions.is_empty() {
            return Err("Invalid key condition expression: empty AND condition".to_string());
        }
        for condition in conditions {
            self.visit(condition)?;
        }
        Ok(())
    }

    fn visit_range(&mut self, field: &AttributePath) -> Result<(), String> {
        if self.range_key.is_none() && field.top_level() != Some(self.hash_key) {
            return Err(format!(
                "The number of query conditions ({}) exceeds the number of key attributes defined \
                 in the schema (1)",
                self.condition_count
            ));
        }
        match (field.top_level(), self.range_key) {
            (Some(field), Some(range)) if field == range => {
                if self.range_condition_seen {
                    return Err(ONE_CONDITION_PER_KEY.to_string());
                }
                self.range_condition_seen = true;
            }
            (Some(field), Some(_)) if field != self.hash_key => self.non_key_condition_seen = true,
            _ => return Err("Query key condition not supported".to_string()),
        }
        Ok(())
    }

    fn finish(self) -> Result<(), String> {
        if !self.hash_equality_seen {
            return Err(format!(
                "Query condition missed key schema element: {}",
                self.hash_key
            ));
        }
        match self.range_key {
            Some(range) if self.non_key_condition_seen => {
                if self.range_condition_seen && self.condition_count > 2 {
                    Err(format!(
                        "The number of query conditions ({}) exceeds the number of key attributes \
                         defined in the schema (2)",
                        self.condition_count
                    ))
                } else if self.range_condition_seen {
                    Err("Query key condition not supported".to_string())
                } else {
                    Err(format!(
                        "Query condition missed key schema element: {range}"
                    ))
                }
            }
            _ => Ok(()),
        }
    }
}

#[cold]
#[inline(never)]
fn invalid_condition_parse_error(_: &str) -> StorageError {
    StorageError::validation("Invalid condition string")
}

fn validate_multi_attribute_key_condition(
    condition: &Condition,
    schema: &[KeySchemaElement],
) -> Result<(), String> {
    let mut comparisons = vec![None; schema.len()];
    collect_key_comparisons(condition, schema, &mut comparisons)?;
    for (field, comparison) in schema.iter().zip(&comparisons) {
        if field.key_type != KeyType::Hash {
            continue;
        }
        match comparison {
            Some(true) => {}
            None => {
                let missing = schema
                    .iter()
                    .zip(&comparisons)
                    .filter(|(key, comparison)| {
                        key.key_type == KeyType::Hash && comparison.is_none()
                    })
                    .map(|(key, _)| key.attribute_name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "HASH key attributes {missing} must have equality conditions specified in the \
                     query"
                ));
            }
            Some(false) => return Err("Query key condition not supported".into()),
        }
    }
    let mut has_gap = false;
    let mut has_terminal_condition = false;
    for (position, (field, comparison)) in schema.iter().zip(&comparisons).enumerate() {
        if field.key_type != KeyType::Range {
            continue;
        }
        match comparison {
            None => has_gap = true,
            Some(_) if has_gap || has_terminal_condition => {
                let required = schema[..position]
                    .iter()
                    .zip(&comparisons[..position])
                    .filter(|(key, comparison)| {
                        key.key_type == KeyType::Range && **comparison != Some(true)
                    })
                    .map(|(key, _)| key.attribute_name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(format!(
                    "RANGE key attributes {required} must have equality conditions specified in \
                     the query because a condition is present on key attribute {}",
                    field.attribute_name
                ));
            }
            Some(is_equality) => has_terminal_condition = !is_equality,
        }
    }
    Ok(())
}

fn collect_key_comparisons(
    condition: &Condition,
    schema: &[KeySchemaElement],
    comparisons: &mut [Option<bool>],
) -> Result<(), String> {
    let (field, is_equality) = match condition {
        Condition::And { conditions } => {
            if conditions.is_empty() {
                return Err("Invalid key condition expression: empty AND condition".into());
            }
            return conditions
                .iter()
                .try_for_each(|condition| collect_key_comparisons(condition, schema, comparisons));
        }
        Condition::Equal { field, .. } => (field, true),
        Condition::LessThan { field, .. }
        | Condition::LessThanEqual { field, .. }
        | Condition::GreaterThan { field, .. }
        | Condition::GreaterThanEqual { field, .. }
        | Condition::Between { field, .. }
        | Condition::BeginsWith { field, .. } => (field, false),
        Condition::Size { .. } | Condition::SizeCompare { .. } => {
            return Err(NESTED_OPERATIONS.into());
        }
        _ => return Err(INVALID_OPERATOR.into()),
    };
    let position = schema
        .iter()
        .position(|key| field == key.attribute_name.as_str())
        .ok_or_else(|| "Query key condition not supported".to_string())?;
    if comparisons[position].replace(is_equality).is_some() {
        return Err(ONE_CONDITION_PER_KEY.into());
    }
    Ok(())
}
