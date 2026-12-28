use std::{borrow::Cow, sync::Arc};

use storage_types::{
    AttributeMap, AttributeValue, StorageError, StorageResult, condition::AttributePath,
};

use crate::update_logic::path::resolve_document_path;

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub(crate) enum UpdateValuePlan {
    Placeholder(Arc<str>),
    Literal(AttributeValue),
    Path(Arc<AttributePath>),
    IfNotExists {
        path: Arc<AttributePath>,
        operand: Box<UpdateValuePlan>,
    },
    ListAppend {
        operand1: Box<UpdateValuePlan>,
        operand2: Box<UpdateValuePlan>,
    },
    Arithmetic {
        lhs: Box<UpdateValuePlan>,
        operator: ArithmeticOperator,
        rhs: Box<UpdateValuePlan>,
    },
}

// Owned and request-borrowed operands retain distinct public enums. Only leaf
// conversion differs; recursive binding and evaluation have one definition.
macro_rules! define_update_operand {
    ($name:ident $(<$lifetime:lifetime>)?, $value:ty, $bind:ident, $evaluate:ident,
     $placeholder:expr, $literal:expr, $copy:expr) => {
        #[derive(Clone)]
        #[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
        pub enum $name $(<$lifetime>)? {
            Value($value),
            Path(Arc<AttributePath>),
            IfNotExists {
                path: Arc<AttributePath>,
                operand: Box<$name $(<$lifetime>)?>,
            },
            ListAppend {
                operand1: Box<$name $(<$lifetime>)?>,
                operand2: Box<$name $(<$lifetime>)?>,
            },
            Arithmetic {
                lhs: Box<$name $(<$lifetime>)?>,
                operator: ArithmeticOperator,
                rhs: Box<$name $(<$lifetime>)?>,
            },
        }

        pub(crate) fn $bind $(<$lifetime>)?(
            plan: &UpdateValuePlan,
            expression_attribute_values: Option<& $($lifetime)? storage_types::AttributeMap>,
        ) -> StorageResult<$name $(<$lifetime>)?> {
            match plan {
                UpdateValuePlan::Placeholder(name) => Ok($name::Value(
                    ($placeholder)(resolve_planned_attribute_value_ref(name, expression_attribute_values)?),
                )),
                UpdateValuePlan::Literal(value) => Ok($name::Value(($literal)(value))),
                UpdateValuePlan::Path(path) => Ok($name::Path(Arc::clone(path))),
                UpdateValuePlan::IfNotExists { path, operand } => {
                    let operand = $bind(operand, expression_attribute_values)?;
                    Ok($name::IfNotExists {
                        path: Arc::clone(path),
                        operand: Box::new(operand),
                    })
                }
                UpdateValuePlan::ListAppend { operand1, operand2 } => {
                    let operand1 = $bind(operand1, expression_attribute_values)?;
                    let operand2 = $bind(operand2, expression_attribute_values)?;
                    Ok($name::ListAppend {
                        operand1: Box::new(operand1),
                        operand2: Box::new(operand2),
                    })
                }
                UpdateValuePlan::Arithmetic { lhs, operator, rhs } => {
                    let lhs = $bind(lhs, expression_attribute_values)?;
                    let rhs = $bind(rhs, expression_attribute_values)?;
                    Ok($name::Arithmetic {
                        lhs: Box::new(lhs),
                        operator: *operator,
                        rhs: Box::new(rhs),
                    })
                }
            }
        }

        pub(crate) fn $evaluate $(<$lifetime>)?(
            item: &AttributeMap,
            operand: &$name $(<$lifetime>)?,
        ) -> StorageResult<AttributeValue> {
            match operand {
                $name::Value(value) => Ok(($copy)(value)),
                $name::Path(path) => path.lookup(item).cloned().ok_or_else(|| {
                    StorageError::validation(
                        "The provided expression refers to an attribute that does not exist in the item",
                    )
                }),
                $name::IfNotExists { path, operand } => {
                    if let Some(value) = path.lookup(item) {
                        Ok(value.clone())
                    } else {
                        $evaluate(item, operand)
                    }
                }
                $name::ListAppend { operand1, operand2 } => {
                    let operand1 = $evaluate(item, operand1)?;
                    let operand2 = $evaluate(item, operand2)?;
                    list_append_owned_values(operand1, operand2)
                }
                $name::Arithmetic { lhs, operator, rhs } => {
                    let lhs = $evaluate(item, lhs)?;
                    let rhs = $evaluate(item, rhs)?;
                    apply_set_arithmetic(&lhs, *operator, &rhs)
                }
            }
        }

    };
}

define_update_operand!(
    UpdateOperand,
    AttributeValue,
    bind_update_value_plan,
    evaluate_update_operand,
    AttributeValue::clone,
    AttributeValue::clone,
    AttributeValue::clone
);
define_update_operand!(
    BoundUpdateOperand<'a>,
    Cow<'a, AttributeValue>,
    bind_borrowed_update_value_plan,
    evaluate_bound_update_operand,
    Cow::Borrowed,
    |value: &AttributeValue| Cow::Owned(value.clone()),
    |value: &Cow<'_, AttributeValue>| value.clone().into_owned()
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArithmeticOperator {
    Add,
    Subtract,
}

pub(crate) fn resolve_attribute_value_plan(
    value_expr: &str,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
) -> StorageResult<UpdateValuePlan> {
    // Request validation rejects quoted literals; values are placeholders.
    if value_expr.contains('"') {
        return Err(StorageError::validation(format!(
            "Invalid value expression: {value_expr}"
        )));
    }
    if let Some(inner) = strip_enclosing_parentheses(value_expr) {
        return resolve_attribute_value_plan(inner, expression_attribute_names);
    }
    if let Some((lhs, operator, rhs)) = split_top_level_arithmetic(value_expr) {
        let lhs = resolve_attribute_value_plan(lhs, expression_attribute_names)?;
        let rhs = resolve_attribute_value_plan(rhs, expression_attribute_names)?;
        return Ok(UpdateValuePlan::Arithmetic {
            lhs: Box::new(lhs),
            operator,
            rhs: Box::new(rhs),
        });
    }

    if value_expr.starts_with(':') {
        return Ok(UpdateValuePlan::Placeholder(Arc::from(value_expr)));
    }

    if let Some(inner) = value_expr
        .strip_prefix("if_not_exists(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (path_part, operand_part) = split_top_level_comma_pair(inner).ok_or_else(|| {
            StorageError::validation(format!(
                "if_not_exists requires exactly 2 arguments: {value_expr}"
            ))
        })?;

        let path = Arc::new(resolve_document_path(
            path_part.trim(),
            expression_attribute_names,
        )?);
        let operand =
            resolve_attribute_value_plan(operand_part.trim(), expression_attribute_names)?;

        return Ok(UpdateValuePlan::IfNotExists {
            path,
            operand: Box::new(operand),
        });
    }

    if let Some(inner) = value_expr
        .strip_prefix("list_append(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let (op1_part, op2_part) = split_top_level_comma_pair(inner).ok_or_else(|| {
            StorageError::validation(format!(
                "list_append requires exactly 2 arguments: {value_expr}"
            ))
        })?;

        let operand1 = resolve_attribute_value_plan(op1_part.trim(), expression_attribute_names)?;
        let operand2 = resolve_attribute_value_plan(op2_part.trim(), expression_attribute_names)?;

        return Ok(UpdateValuePlan::ListAppend {
            operand1: Box::new(operand1),
            operand2: Box::new(operand2),
        });
    }

    if is_document_path_expression(value_expr) {
        let path = Arc::new(resolve_document_path(
            value_expr.trim(),
            expression_attribute_names,
        )?);
        return Ok(UpdateValuePlan::Path(path));
    }

    match serde_json::from_str::<serde_json::Value>(value_expr) {
        Ok(json_value) => {
            let value = match json_value {
                serde_json::Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        AttributeValue::N(i.to_string())
                    } else if let Some(f) = n.as_f64() {
                        AttributeValue::N(f.to_string())
                    } else {
                        return Err(StorageError::validation(format!("Invalid number: {n}")));
                    }
                }
                serde_json::Value::Bool(b) => AttributeValue::BOOL(b),
                _ => {
                    return Err(StorageError::validation(format!(
                        "Unsupported literal value: {value_expr}"
                    )));
                }
            };
            Ok(UpdateValuePlan::Literal(value))
        }
        Err(_) => {
            if value_expr.starts_with(['{', '[']) {
                return Err(StorageError::validation(format!(
                    "Invalid value expression: {value_expr}"
                )));
            }
            let path = Arc::new(resolve_document_path(
                value_expr.trim(),
                expression_attribute_names,
            )?);
            Ok(UpdateValuePlan::Path(path))
        }
    }
}

fn is_document_path_expression(value_expr: &str) -> bool {
    let value_expr = value_expr.trim();
    if value_expr.starts_with('#') || value_expr.contains(['.', '[']) {
        return true;
    }
    let Some(first) = value_expr.as_bytes().first().copied() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && !matches!(value_expr, "true" | "false" | "null")
        && !value_expr.starts_with("if_not_exists(")
        && !value_expr.starts_with("list_append(")
}

/// The text inside one pair of parentheses that encloses the whole operand.
fn strip_enclosing_parentheses(value_expr: &str) -> Option<&str> {
    let value_expr = value_expr.trim();
    let inner = value_expr.strip_prefix('(')?.strip_suffix(')')?;
    let mut depth = 0usize;
    for ch in inner.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = depth.checked_sub(1)?,
            _ => {}
        }
    }
    (depth == 0).then(|| inner.trim())
}

fn split_top_level_arithmetic(value_expr: &str) -> Option<(&str, ArithmeticOperator, &str)> {
    let (index, separator) = top_level_separators(value_expr, |index, character| {
        index > 0 && matches!(character, '+' | '-')
    })
    .next()?;
    let lhs = value_expr.get(..index)?.trim();
    let rhs = value_expr.get(index + 1..)?.trim();
    if lhs.is_empty() || rhs.is_empty() {
        return None;
    }
    let operator = if separator == '+' {
        ArithmeticOperator::Add
    } else {
        ArithmeticOperator::Subtract
    };
    Some((lhs, operator, rhs))
}

fn split_top_level_comma_pair(value: &str) -> Option<(&str, &str)> {
    let mut commas = top_level_separators(value, |_, character| character == ',');
    let (index, _) = commas.next()?;
    if commas.next().is_some() {
        return None;
    }
    Some((value.get(..index)?, value.get(index + 1..)?))
}

fn top_level_separators(
    source: &str,
    mut is_separator: impl FnMut(usize, char) -> bool,
) -> impl Iterator<Item = (usize, char)> {
    let mut paren_depth = 0usize;
    source.char_indices().filter_map(move |(index, character)| {
        match character {
            '(' => paren_depth += 1,
            ')' => paren_depth = paren_depth.saturating_sub(1),
            _ if paren_depth == 0 && is_separator(index, character) => {
                return Some((index, character));
            }
            _ => {}
        }
        None
    })
}

pub(crate) fn bind_scalar_update_value_plan(
    plan: &UpdateValuePlan,
    expression_attribute_values: Option<&storage_types::AttributeMap>,
) -> StorageResult<AttributeValue> {
    match bind_update_value_plan(plan, expression_attribute_values)? {
        UpdateOperand::Value(value) => Ok(value),
        _ => Err(StorageError::validation(
            "Update operation does not support document paths or function calls",
        )),
    }
}

pub(crate) fn bind_borrowed_scalar_update_value_plan<'a>(
    plan: &UpdateValuePlan,
    expression_attribute_values: Option<&'a storage_types::AttributeMap>,
) -> StorageResult<Cow<'a, AttributeValue>> {
    match bind_borrowed_update_value_plan(plan, expression_attribute_values)? {
        BoundUpdateOperand::Value(value) => Ok(value),
        _ => Err(StorageError::validation(
            "Update operation does not support document paths or function calls",
        )),
    }
}

fn resolve_planned_attribute_value_ref<'a>(
    name: &str,
    expression_attribute_values: Option<&'a storage_types::AttributeMap>,
) -> StorageResult<&'a AttributeValue> {
    let Some(values) = expression_attribute_values else {
        return Err(StorageError::validation(format!(
            "Attribute value {name} requires ExpressionAttributeValues"
        )));
    };
    values.get(name).ok_or_else(|| {
        StorageError::validation(format!(
            "Attribute value {name} not found in ExpressionAttributeValues"
        ))
    })
}

pub(crate) fn evaluate_bound_set_arithmetic(
    item: &AttributeMap,
    lhs: &BoundUpdateOperand<'_>,
    operator: ArithmeticOperator,
    rhs: &BoundUpdateOperand<'_>,
) -> StorageResult<AttributeValue> {
    let lhs = evaluate_bound_update_operand(item, lhs)?;
    let rhs = evaluate_bound_update_operand(item, rhs)?;
    apply_set_arithmetic(&lhs, operator, &rhs)
}

pub(crate) fn list_append_values(
    operand1: &AttributeValue,
    operand2: &AttributeValue,
) -> StorageResult<AttributeValue> {
    let (AttributeValue::L(list1), AttributeValue::L(list2)) = (operand1, operand2) else {
        return Err(StorageError::validation(
            "An operand in the update expression has an incorrect data type",
        ));
    };
    let mut result = Vec::with_capacity(list1.len() + list2.len());
    result.extend(list1.iter().cloned());
    result.extend(list2.iter().cloned());
    Ok(AttributeValue::L(result))
}

pub(crate) fn list_append_owned_values(
    operand1: AttributeValue,
    operand2: AttributeValue,
) -> StorageResult<AttributeValue> {
    let (AttributeValue::L(mut list1), AttributeValue::L(list2)) = (operand1, operand2) else {
        return Err(StorageError::validation(
            "An operand in the update expression has an incorrect data type",
        ));
    };
    list1.extend(list2);
    Ok(AttributeValue::L(list1))
}

fn apply_set_arithmetic(
    lhs: &AttributeValue,
    operator: ArithmeticOperator,
    rhs: &AttributeValue,
) -> StorageResult<AttributeValue> {
    let (AttributeValue::N(lhs), AttributeValue::N(rhs)) = (lhs, rhs) else {
        return Err(StorageError::validation(
            "An operand in the update expression has an incorrect data type",
        ));
    };
    let value = match operator {
        ArithmeticOperator::Add => add_arithmetic_numbers(lhs, rhs)?,
        ArithmeticOperator::Subtract => subtract_arithmetic_numbers(lhs, rhs)?,
    };
    Ok(AttributeValue::N(value))
}

pub(crate) fn add_arithmetic_numbers(lhs: &str, rhs: &str) -> StorageResult<String> {
    let lhs = DynamoDecimal::parse(lhs)?;
    let rhs = DynamoDecimal::parse(rhs)?;
    lhs.add(&rhs)?.format()
}

pub(crate) fn subtract_arithmetic_numbers(lhs: &str, rhs: &str) -> StorageResult<String> {
    let lhs = DynamoDecimal::parse(lhs)?;
    let rhs = DynamoDecimal::parse(rhs)?;
    lhs.subtract(&rhs)?.format()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynamoDecimal {
    pub(crate) negative: bool,
    pub(crate) digits: Vec<u8>,
    pub(crate) scale: i32,
}

impl DynamoDecimal {
    pub(crate) fn parse(value: &str) -> StorageResult<Self> {
        let (mantissa, exponent) = if let Some((mantissa, exponent)) = value.split_once(['e', 'E'])
        {
            let exponent = exponent.parse::<i32>().map_err(|_| {
                StorageError::validation(
                    "An operand in the update expression has an incorrect data type",
                )
            })?;
            (mantissa, exponent)
        } else {
            (value, 0)
        };

        let mut chars = mantissa.chars();
        let negative = matches!(chars.clone().next(), Some('-'));
        if matches!(chars.clone().next(), Some('-' | '+')) {
            chars.next();
        }

        let mut digits = Vec::new();
        let mut fractional_digits = 0i32;
        let mut after_decimal = false;
        let mut saw_digit = false;
        for ch in chars {
            match ch {
                '0'..='9' => {
                    saw_digit = true;
                    digits.push(ch as u8 - b'0');
                    if after_decimal {
                        fractional_digits += 1;
                    }
                }
                '.' if !after_decimal => after_decimal = true,
                _ => {
                    return Err(StorageError::validation(
                        "An operand in the update expression has an incorrect data type",
                    ));
                }
            }
        }

        if !saw_digit {
            return Err(StorageError::validation(
                "An operand in the update expression has an incorrect data type",
            ));
        }

        let scale = fractional_digits - exponent;
        let value = Self {
            negative,
            digits,
            scale,
        }
        .normalized();
        value.validate_range()?;
        Ok(value)
    }

    pub(crate) fn add(&self, rhs: &Self) -> StorageResult<Self> {
        let scale = self.scale.max(rhs.scale);
        let value = if self.negative == rhs.negative {
            Self {
                negative: self.negative,
                digits: add_abs_digits_aligned(self, rhs, scale),
                scale,
            }
        } else {
            self.subtract_abs_with_sign(rhs)
        }
        .normalized();
        value.validate_range()?;
        Ok(value)
    }

    fn subtract(&self, rhs: &Self) -> StorageResult<Self> {
        let scale = self.scale.max(rhs.scale);
        let value = if self.negative != rhs.negative {
            Self {
                negative: self.negative,
                digits: add_abs_digits_aligned(self, rhs, scale),
                scale,
            }
        } else {
            self.subtract_abs_with_sign(rhs)
        }
        .normalized();
        value.validate_range()?;
        Ok(value)
    }

    fn subtract_abs_with_sign(&self, rhs: &Self) -> Self {
        let scale = self.scale.max(rhs.scale);
        match compare_abs_digits_aligned(self, rhs, scale) {
            std::cmp::Ordering::Greater => Self {
                negative: self.negative,
                digits: subtract_abs_digits_aligned(self, rhs, scale),
                scale,
            },
            std::cmp::Ordering::Less => Self {
                negative: !self.negative,
                digits: subtract_abs_digits_aligned(rhs, self, scale),
                scale,
            },
            std::cmp::Ordering::Equal => Self::zero(),
        }
    }

    pub(crate) fn normalized(mut self) -> Self {
        let first_non_zero = self.digits.iter().position(|digit| *digit != 0);
        let Some(first_non_zero) = first_non_zero else {
            return Self::zero();
        };
        if first_non_zero > 0 {
            self.digits.drain(..first_non_zero);
        }
        while self.digits.len() > 1 && self.digits.last() == Some(&0) {
            self.digits.pop();
            self.scale -= 1;
        }
        self
    }

    pub(crate) fn validate_range(&self) -> StorageResult<()> {
        if self.is_zero() {
            return Ok(());
        }
        let adjusted_exponent = self.digits.len() as i32 - self.scale - 1;
        if self.digits.len() > 38 || adjusted_exponent > 125 {
            return Err(StorageError::validation(
                "Number overflow. Attempting to store a number with magnitude larger than \
                 supported range",
            ));
        }
        if adjusted_exponent < -130 {
            return Err(StorageError::validation(
                "Number underflow. Attempting to store a number with magnitude smaller than \
                 supported range",
            ));
        }
        Ok(())
    }

    pub(crate) fn format(&self) -> StorageResult<String> {
        self.validate_range()?;
        if self.is_zero() {
            return Ok("0".to_string());
        }

        let mut value = String::new();
        if self.negative {
            value.push('-');
        }
        if self.scale <= 0 {
            value.extend(self.digits.iter().map(|digit| char::from(b'0' + *digit)));
            value.extend(std::iter::repeat_n('0', (-self.scale) as usize));
            return Ok(value);
        }

        let scale = self.scale as usize;
        if self.digits.len() > scale {
            let split = self.digits.len() - scale;
            value.extend(
                self.digits[..split]
                    .iter()
                    .map(|digit| char::from(b'0' + *digit)),
            );
            value.push('.');
            value.extend(
                self.digits[split..]
                    .iter()
                    .map(|digit| char::from(b'0' + *digit)),
            );
        } else {
            value.push_str("0.");
            value.extend(std::iter::repeat_n('0', scale - self.digits.len()));
            value.extend(self.digits.iter().map(|digit| char::from(b'0' + *digit)));
        }
        Ok(value)
    }

    fn is_zero(&self) -> bool {
        self.digits == [0]
    }

    fn zero() -> Self {
        Self {
            negative: false,
            digits: vec![0],
            scale: 0,
        }
    }
}

fn add_abs_digits_aligned(lhs: &DynamoDecimal, rhs: &DynamoDecimal, scale: i32) -> Vec<u8> {
    let lhs_len = aligned_len(lhs, scale);
    let rhs_len = aligned_len(rhs, scale);
    let mut result = Vec::with_capacity(lhs_len.max(rhs_len) + 1);
    let mut carry = 0u8;
    for index in 0..lhs_len.max(rhs_len) {
        let lhs_digit = aligned_digit_from_right(lhs, scale, index);
        let rhs_digit = aligned_digit_from_right(rhs, scale, index);
        let sum = lhs_digit + rhs_digit + carry;
        result.push(sum % 10);
        carry = sum / 10;
    }
    if carry > 0 {
        result.push(carry);
    }
    result.reverse();
    result
}

fn subtract_abs_digits_aligned(lhs: &DynamoDecimal, rhs: &DynamoDecimal, scale: i32) -> Vec<u8> {
    let lhs_len = aligned_len(lhs, scale);
    let rhs_len = aligned_len(rhs, scale);
    let mut result = Vec::with_capacity(lhs_len);
    let mut borrow = 0i8;
    for index in 0..lhs_len {
        let lhs_digit = aligned_digit_from_right(lhs, scale, index) as i8;
        let rhs_digit = if index < rhs_len {
            aligned_digit_from_right(rhs, scale, index) as i8
        } else {
            0
        };
        let mut digit = lhs_digit - borrow - rhs_digit;
        if digit < 0 {
            digit += 10;
            borrow = 1;
        } else {
            borrow = 0;
        }
        result.push(digit as u8);
    }
    result.reverse();
    result
}

fn compare_abs_digits_aligned(
    lhs: &DynamoDecimal,
    rhs: &DynamoDecimal,
    scale: i32,
) -> std::cmp::Ordering {
    let lhs_len = aligned_len(lhs, scale);
    let rhs_len = aligned_len(rhs, scale);
    lhs_len.cmp(&rhs_len).then_with(|| {
        (0..lhs_len)
            .map(|index| {
                aligned_digit_from_left(lhs, scale, index)
                    .cmp(&aligned_digit_from_left(rhs, scale, index))
            })
            .find(|ordering| *ordering != std::cmp::Ordering::Equal)
            .unwrap_or(std::cmp::Ordering::Equal)
    })
}

fn aligned_len(value: &DynamoDecimal, scale: i32) -> usize {
    value.digits.len() + (scale - value.scale) as usize
}

fn aligned_digit_from_right(value: &DynamoDecimal, scale: i32, index: usize) -> u8 {
    if index >= aligned_len(value, scale) {
        return 0;
    }
    let padding = (scale - value.scale) as usize;
    if index < padding {
        0
    } else {
        value.digits[value.digits.len() - 1 - (index - padding)]
    }
}

fn aligned_digit_from_left(value: &DynamoDecimal, scale: i32, index: usize) -> u8 {
    value.digits.get(index).copied().unwrap_or_else(|| {
        debug_assert!(index < aligned_len(value, scale));
        0
    })
}

pub(crate) fn parse_add_number(field: &AttributePath, value: &str) -> StorageResult<DynamoDecimal> {
    DynamoDecimal::parse(value).map_err(|err| {
        if err.to_string().starts_with("Number ") {
            err
        } else {
            StorageError::validation(format!(
                "ADD operation requires a valid number for field {field}"
            ))
        }
    })
}

pub(crate) fn add_add_expression_with_rhs(
    field: &AttributePath,
    lhs: &str,
    rhs: &DynamoDecimal,
) -> StorageResult<String> {
    let lhs = parse_add_number(field, lhs)?;
    lhs.add(rhs)?.format()
}

pub(crate) fn validate_add_number(field: &AttributePath, value: &str) -> StorageResult<()> {
    parse_add_number(field, value).map(|_| ())
}
