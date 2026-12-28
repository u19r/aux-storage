use std::{borrow::Cow, cmp::Ordering, collections::HashSet};

use smallvec::SmallVec;

use crate::{
    AttributeValue, AttributeValueLookup, StorageResult, WireItem, compare_dynamodb_numbers,
    condition::{ComparisonOperator, Condition, Operand, SizeComparison},
    dynamodb_binary::canonical_binary_text,
};

#[must_use]
pub fn evaluate_condition(item: &impl AttributeValueLookup, condition: &Condition) -> bool {
    match condition {
        Condition::Exists { field } => field.lookup(item).is_some(),
        Condition::NotExists { field } => field.lookup(item).is_none(),
        Condition::LessThan { field, value } => field
            .lookup(item)
            .and_then(|stored| ordered_comparison(stored, value))
            .is_some_and(Ordering::is_lt),
        Condition::LessThanEqual { field, value } => field
            .lookup(item)
            .and_then(|stored| ordered_comparison(stored, value))
            .is_some_and(Ordering::is_le),
        Condition::GreaterThan { field, value } => field
            .lookup(item)
            .and_then(|stored| ordered_comparison(stored, value))
            .is_some_and(Ordering::is_gt),
        Condition::GreaterThanEqual { field, value } => field
            .lookup(item)
            .and_then(|stored| ordered_comparison(stored, value))
            .is_some_and(Ordering::is_ge),
        Condition::Equal { field, value } => {
            if let Some(field_value) = field.lookup(item) {
                dynamodb_attribute_values_equal(field_value, value)
            } else {
                false
            }
        }
        Condition::NotEqual { field, value } => {
            if let Some(field_value) = field.lookup(item) {
                !dynamodb_attribute_values_equal(field_value, value)
            } else {
                // Field doesn't exist, so it's not equal to any specific value
                true
            }
        }
        Condition::Between { field, min, max } => field.lookup(item).is_some_and(|stored| {
            ordered_comparison(stored, min).is_some_and(Ordering::is_ge)
                && ordered_comparison(stored, max).is_some_and(Ordering::is_le)
        }),
        Condition::In { field, values } => {
            if let Some(field_value) = field.lookup(item) {
                values
                    .iter()
                    .any(|value| dynamodb_attribute_values_equal(field_value, value))
            } else {
                false
            }
        }
        Condition::Compare {
            left,
            operator,
            right,
        } => compare_operands(
            operand_value(item, left).as_deref(),
            *operator,
            operand_value(item, right).as_deref(),
        ),
        Condition::ContainsOperands { container, member } => operand_value(item, container)
            .zip(operand_value(item, member))
            .is_some_and(|(container, member)| contains_attribute(&container, &member)),
        Condition::BeginsWithOperands { value, prefix } => operand_value(item, value)
            .zip(operand_value(item, prefix))
            .is_some_and(|(value, prefix)| begins_with(&value, &prefix)),
        Condition::Contains { field, value } => {
            let Some(field_value) = field.lookup(item) else {
                return false;
            };
            contains_attribute(field_value, value)
        }
        Condition::BeginsWith { field, prefix } => field
            .lookup(item)
            .is_some_and(|stored| begins_with(stored, prefix)),
        Condition::AttributeType {
            field,
            attribute_type,
        } => field.lookup(item).is_some_and(|value| {
            !matches!(value, AttributeValue::NULL(false)) && value.variant_name() == attribute_type
        }),
        Condition::Size { field, size } => {
            field
                .lookup(item)
                .and_then(attribute_size)
                .is_some_and(|actual| {
                    compare_size(actual, size.as_deref()).is_some_and(Ordering::is_eq)
                })
        }
        Condition::SizeCompare {
            field,
            operator,
            size,
        } => {
            let ordering = field
                .lookup(item)
                .and_then(attribute_size)
                .and_then(|actual| compare_size(actual, size.as_deref()));
            match operator {
                SizeComparison::NotEqual => ordering.is_none_or(Ordering::is_ne),
                SizeComparison::Equal => ordering.is_some_and(Ordering::is_eq),
                SizeComparison::LessThan => ordering.is_some_and(Ordering::is_lt),
                SizeComparison::LessThanEqual => ordering.is_some_and(Ordering::is_le),
                SizeComparison::GreaterThan => ordering.is_some_and(Ordering::is_gt),
                SizeComparison::GreaterThanEqual => ordering.is_some_and(Ordering::is_ge),
            }
        }
        Condition::And { conditions } => {
            // All conditions must be true
            conditions.iter().all(|cond| evaluate_condition(item, cond))
        }
        Condition::Or { conditions } => {
            // At least one condition must be true
            conditions.iter().any(|cond| evaluate_condition(item, cond))
        }
        Condition::Not { condition } => !evaluate_condition(item, condition),
    }
}

fn operand_value<'a>(
    item: &'a impl AttributeValueLookup,
    operand: &'a Operand,
) -> Option<Cow<'a, AttributeValue>> {
    match operand {
        Operand::Path(path) => path.lookup(item).map(Cow::Borrowed),
        Operand::Value(value) => Some(Cow::Borrowed(value)),
        Operand::Size(path) => path
            .lookup(item)
            .and_then(attribute_size)
            .map(|size| Cow::Owned(AttributeValue::N(size.to_string()))),
    }
}

fn compare_operands(
    left: Option<&AttributeValue>,
    operator: ComparisonOperator,
    right: Option<&AttributeValue>,
) -> bool {
    let values = left.zip(right);
    let ordering = || values.and_then(|(left, right)| ordered_comparison(left, right));
    match operator {
        ComparisonOperator::Equal => {
            values.is_some_and(|(left, right)| dynamodb_attribute_values_equal(left, right))
        }
        ComparisonOperator::NotEqual => {
            values.is_none_or(|(left, right)| !dynamodb_attribute_values_equal(left, right))
        }
        ComparisonOperator::LessThan => ordering().is_some_and(Ordering::is_lt),
        ComparisonOperator::LessThanEqual => ordering().is_some_and(Ordering::is_le),
        ComparisonOperator::GreaterThan => ordering().is_some_and(Ordering::is_gt),
        ComparisonOperator::GreaterThanEqual => ordering().is_some_and(Ordering::is_ge),
    }
}

fn begins_with(value: &AttributeValue, prefix: &AttributeValue) -> bool {
    match (value, prefix) {
        (AttributeValue::S(value), AttributeValue::S(prefix)) => value.starts_with(prefix),
        (AttributeValue::B(value), AttributeValue::B(prefix)) => {
            decoded_binary_starts_with(value, prefix)
        }
        _ => false,
    }
}

pub fn evaluate_wire_condition(
    item: Option<&WireItem>,
    condition: &Condition,
) -> StorageResult<bool> {
    let Some(item) = item else {
        return Ok(evaluate_condition(
            &SelectedConditionItem {
                fields: &[],
                values: &[],
            },
            condition,
        ));
    };
    let mut fields = SmallVec::<[&str; 8]>::new();
    condition.visit_root_names(&mut |root| {
        if !fields.contains(&root) {
            fields.push(root);
        }
    });
    let values = item.select_attribute_values(&fields)?;
    Ok(evaluate_condition(
        &SelectedConditionItem {
            fields: &fields,
            values: &values,
        },
        condition,
    ))
}

struct SelectedConditionItem<'a> {
    fields: &'a [&'a str],
    values: &'a [Option<AttributeValue>],
}

impl AttributeValueLookup for SelectedConditionItem<'_> {
    fn attribute_count(&self) -> usize {
        self.values.iter().filter(|value| value.is_some()).count()
    }

    fn get_attribute_value(&self, name: &str) -> Option<&AttributeValue> {
        self.fields
            .iter()
            .zip(self.values)
            .find_map(|(field, value)| (*field == name).then_some(value.as_ref()).flatten())
    }
}

impl Condition {
    /// Top-level attribute names this condition reads; a name can repeat.
    pub fn visit_root_names<'a>(&'a self, visit: &mut impl FnMut(&'a str)) {
        self.visit_attribute_paths(&mut |path| visit(path.root()));
    }
}

fn ordered_comparison(left: &AttributeValue, right: &AttributeValue) -> Option<Ordering> {
    match (left, right) {
        (AttributeValue::S(left), AttributeValue::S(right)) => Some(left.cmp(right)),
        (AttributeValue::N(left), AttributeValue::N(right)) => {
            compare_dynamodb_numbers(left, right).ok()
        }
        (AttributeValue::B(left), AttributeValue::B(right)) => Some(compare_binary(left, right)),
        _ => None,
    }
}

/// Binary values are stored as base64 text; DynamoDB orders them by unsigned
/// bytes. Undecodable text falls back to text order.
fn compare_binary(left: &str, right: &str) -> Ordering {
    match (
        crate::dynamodb_binary::decode_base64_string(left),
        crate::dynamodb_binary::decode_base64_string(right),
    ) {
        (Ok(left), Ok(right)) => left.cmp(&right),
        _ => left.cmp(right),
    }
}

fn contains_attribute(field_value: &AttributeValue, value: &AttributeValue) -> bool {
    match field_value {
        AttributeValue::S(s) => matches!(value, AttributeValue::S(v) if s.contains(v)),
        AttributeValue::B(b) => {
            let AttributeValue::B(value) = value else {
                return false;
            };
            decoded_binary_contains(b, value)
        }
        AttributeValue::SS(ss) => matches!(value, AttributeValue::S(v) if ss.contains(v)),
        AttributeValue::NS(ns) => matches!(value, AttributeValue::N(value)
            if ns.iter().any(|member| compare_dynamodb_numbers(member, value).is_ok_and(Ordering::is_eq))),
        AttributeValue::BS(bs) => matches!(value, AttributeValue::B(value)
            if bs.iter().any(|member| canonical_binary_text(member) == canonical_binary_text(value))),
        AttributeValue::L(l) => l
            .iter()
            .any(|elem| dynamodb_attribute_values_equal(elem, value)),
        _ => false,
    }
}

pub(crate) fn dynamodb_attribute_values_equal(
    left: &AttributeValue,
    right: &AttributeValue,
) -> bool {
    match (left, right) {
        (AttributeValue::N(left), AttributeValue::N(right)) => {
            compare_dynamodb_numbers(left, right).is_ok_and(Ordering::is_eq)
        }
        (AttributeValue::B(left), AttributeValue::B(right)) => {
            canonical_binary_text(left) == canonical_binary_text(right)
        }
        (AttributeValue::SS(left), AttributeValue::SS(right)) => {
            string_sets_equal(left, right, |s| s)
        }
        (AttributeValue::BS(left), AttributeValue::BS(right)) => {
            string_sets_equal(left, right, canonical_binary_text)
        }
        (AttributeValue::NS(left), AttributeValue::NS(right)) => number_sets_equal(left, right),
        (AttributeValue::L(left), AttributeValue::L(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| dynamodb_attribute_values_equal(left, right))
        }
        (AttributeValue::M(left), AttributeValue::M(right)) => {
            left.len() == right.len()
                && left.iter().all(|(name, value)| {
                    right
                        .get(name)
                        .is_some_and(|other| dynamodb_attribute_values_equal(value, other))
                })
        }
        _ => left == right,
    }
}

/// Sets with at most this many members compare by linear scan. Measured in
/// release: the scan beats building a `HashSet` up to about 16 members.
const LINEAR_SET_MEMBERS: usize = 16;

fn string_sets_equal(left: &[String], right: &[String], value: fn(&str) -> &str) -> bool {
    if left.len() != right.len() {
        return false;
    }
    if right.len() <= LINEAR_SET_MEMBERS {
        return left.iter().all(|member| {
            let member = value(member);
            right.iter().any(|other| value(other) == member)
        });
    }
    let right = right
        .iter()
        .map(|member| value(member))
        .collect::<HashSet<_>>();
    left.iter().all(|member| right.contains(value(member)))
}

fn number_sets_equal(left: &[String], right: &[String]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let Ok(right) = right
        .iter()
        .map(|value| crate::canonical_dynamodb_number(value))
        .collect::<Result<HashSet<_>, _>>()
    else {
        return false;
    };
    left.iter().all(|value| {
        crate::canonical_dynamodb_number(value).is_ok_and(|canonical| right.contains(&canonical))
    })
}

/// Orders an item's size against a DynamoDB number operand without allocating.
fn compare_size(size: usize, operand: Option<&str>) -> Option<Ordering> {
    let mut digits = [0u8; 20];
    let mut start = digits.len();
    let mut rest = size;
    loop {
        start -= 1;
        digits[start] = b'0' + u8::try_from(rest % 10).unwrap_or(0);
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    let size = std::str::from_utf8(&digits[start..]).ok()?;
    compare_dynamodb_numbers(size, operand?).ok()
}

pub(super) fn attribute_size(value: &AttributeValue) -> Option<usize> {
    match value {
        AttributeValue::S(s) => Some(s.encode_utf16().count()),
        AttributeValue::B(b) => crate::dynamodb_binary::is_base64_text(b)
            .then(|| crate::dynamodb_binary::decoded_binary_len(b)),
        AttributeValue::SS(ss) => Some(ss.len()),
        AttributeValue::NS(ns) => Some(ns.len()),
        AttributeValue::BS(bs) => Some(bs.len()),
        AttributeValue::L(l) => Some(l.len()),
        AttributeValue::M(m) => Some(m.len()),
        _ => None,
    }
}

fn decoded_binary_contains(value: &str, operand: &str) -> bool {
    let Ok(value) = crate::dynamodb_binary::decode_base64_string(value) else {
        return false;
    };
    let Ok(operand) = crate::dynamodb_binary::decode_base64_string(operand) else {
        return false;
    };
    !operand.is_empty() && value.windows(operand.len()).any(|window| window == operand)
}

fn decoded_binary_starts_with(value: &str, operand: &str) -> bool {
    let Ok(value) = crate::dynamodb_binary::decode_base64_string(value) else {
        return false;
    };
    let Ok(operand) = crate::dynamodb_binary::decode_base64_string(operand) else {
        return false;
    };
    value.starts_with(&operand)
}
