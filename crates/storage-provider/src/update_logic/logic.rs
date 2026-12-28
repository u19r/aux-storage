use std::{
    borrow::{Borrow, Cow},
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

use storage_types::{
    AttributeMap, AttributeValue, StorageError, StorageResult,
    condition::{AttributePath, Condition, parse_condition_expression_typed},
};

#[allow(unused_imports)]
pub use crate::update_logic::value::{ArithmeticOperator, UpdateOperand};
use crate::{
    constants::UPDATE_SECTION_KEYWORDS,
    update_logic::{
        path::{
            remove_attribute_value, require_update_parent, resolve_document_path,
            set_attribute_value,
        },
        value::{
            BoundUpdateOperand, UpdateValuePlan, add_add_expression_with_rhs,
            bind_borrowed_scalar_update_value_plan, bind_borrowed_update_value_plan,
            bind_scalar_update_value_plan, bind_update_value_plan, evaluate_bound_set_arithmetic,
            evaluate_bound_update_operand, evaluate_update_operand, list_append_values,
            parse_add_number, resolve_attribute_value_plan, validate_add_number,
        },
    },
};

// Retain the public variants for callers that build operations directly. The
// borrowed form can also hold a top-level arithmetic expression without boxing
// its operands.
macro_rules! define_update_operation {
    (
        $name:ident $(<$lifetime:lifetime>)?,
        $value:ty,
        $operand:ident,
        $bind:ident,
        $bind_value:ident,
        $bind_scalar:ident,
        $apply:ident,
        $evaluate:ident
        $(, $arithmetic:ident($arithmetic_operand:ty) => $evaluate_arithmetic:ident)?
    ) => {
        /// One bound action in a DynamoDB update expression.
        #[derive(Clone)]
        #[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
        pub enum $name $(<$lifetime>)? {
            Set {
                field: Arc<AttributePath>,
                value: $value,
            },
            SetExpression {
                field: Arc<AttributePath>,
                value: $operand $(<$lifetime>)?,
            },
            $(
                $arithmetic {
                    field: Arc<AttributePath>,
                    lhs: $arithmetic_operand,
                    rhs: $arithmetic_operand,
                    operator: ArithmeticOperator,
                },
            )?
            SetIfNotExists {
                field: Arc<AttributePath>,
                path: Arc<AttributePath>,
                operand: $value,
            },
            SetListAppend {
                field: Arc<AttributePath>,
                operand1: $value,
                operand2: $value,
            },
            Add {
                field: Arc<AttributePath>,
                value: $value,
            },
            Remove {
                field: Arc<AttributePath>,
            },
            Delete {
                field: Arc<AttributePath>,
                value: $value,
            },
        }

        impl $(<$lifetime>)? $name $(<$lifetime>)? {
            #[must_use]
            pub fn field_path(&self) -> &AttributePath {
                self.path_arc()
            }

            fn path_arc(&self) -> &Arc<AttributePath> {
                match self {
                    Self::Set { field, .. }
                    | Self::SetExpression { field, .. }
                    $(| Self::$arithmetic { field, .. })?
                    | Self::SetIfNotExists { field, .. }
                    | Self::SetListAppend { field, .. }
                    | Self::Add { field, .. }
                    | Self::Remove { field }
                    | Self::Delete { field, .. } => field,
                }
            }
        }

        fn $bind $(<$lifetime>)?(
            plan: &[UpdateOperationPlan],
            values: Option<& $($lifetime)? AttributeMap>,
        ) -> StorageResult<Vec<$name $(<$lifetime>)?>> {
            let mut operations = Vec::with_capacity(plan.len());
            for operation in plan {
                let operation = match operation {
                    UpdateOperationPlan::Set { field, value } => match value {
                        $(
                            UpdateValuePlan::Arithmetic { lhs, operator, rhs } => {
                                let lhs = $bind_value(lhs, values)?;
                                let rhs = $bind_value(rhs, values)?;
                                $name::$arithmetic {
                                    field: Arc::clone(field),
                                    lhs,
                                    rhs,
                                    operator: *operator,
                                }
                            }
                        )?
                        UpdateValuePlan::IfNotExists { path, operand } if is_scalar_plan(operand) => {
                            $name::SetIfNotExists {
                                field: Arc::clone(field),
                                path: Arc::clone(path),
                                operand: $bind_scalar(operand, values)?,
                            }
                        }
                        UpdateValuePlan::ListAppend { operand1, operand2 }
                            if is_scalar_plan(operand1) && is_scalar_plan(operand2) =>
                        {
                            $name::SetListAppend {
                                field: Arc::clone(field),
                                operand1: $bind_scalar(operand1, values)?,
                                operand2: $bind_scalar(operand2, values)?,
                            }
                        }
                        _ => match $bind_value(value, values)? {
                            $operand::Value(value) => $name::Set {
                                field: Arc::clone(field),
                                value,
                            },
                            value => $name::SetExpression {
                                field: Arc::clone(field),
                                value,
                            },
                        },
                    },
                    UpdateOperationPlan::Add { field, value } => $name::Add {
                        field: Arc::clone(field),
                        value: $bind_scalar(value, values)?,
                    },
                    UpdateOperationPlan::Remove { field } => $name::Remove {
                        field: Arc::clone(field),
                    },
                    UpdateOperationPlan::Delete { field, value } => $name::Delete {
                        field: Arc::clone(field),
                        value: $bind_scalar(value, values)?,
                    },
                };
                operations.push(operation);
            }
            Ok(operations)
        }

        /// Apply update operations in DynamoDB action order.
        pub fn $apply $(<$lifetime>)?(
            mut item: AttributeMap,
            operations: &[$name $(<$lifetime>)?],
        ) -> StorageResult<AttributeMap> {
            // Every SET right-hand side reads the item as it was before the update.
            let mut staged = Vec::with_capacity(operations.len());
            for operation in operations {
                let (field, value) = match operation {
                    $name::Set { field, value } => {
                        (field, Borrow::<AttributeValue>::borrow(value).clone())
                    }
                    $name::SetExpression { field, value } => (field, $evaluate(&item, value)?),
                    $(
                        $name::$arithmetic { field, lhs, rhs, operator } => {
                            (field, $evaluate_arithmetic(&item, lhs, *operator, rhs)?)
                        }
                    )?
                    $name::SetIfNotExists { field, path, operand } => {
                        let value = path.lookup(&item)
                            .unwrap_or_else(|| Borrow::<AttributeValue>::borrow(operand))
                            .clone();
                        (field, value)
                    }
                    $name::SetListAppend { field, operand1, operand2 } => {
                        (field, list_append_values(operand1.borrow(), operand2.borrow())?)
                    }
                    _ => continue,
                };
                staged.push((field, value));
            }
            staged.sort_unstable_by(|(left, _), (right, _)| compare_document_paths(left, right));
            for (field, value) in staged {
                set_attribute_value(&mut item, field, value)?;
            }

            remove_in_resolution_order(
                &mut item,
                operations.iter().filter_map(|operation| match operation {
                    $name::Remove { field } => Some(&**field),
                    _ => None,
                }),
            )?;

            for operation in operations {
                if let $name::Add { field, value } = operation {
                    apply_add_operation(&mut item, field, value.borrow())?;
                }
            }
            for operation in operations {
                if let $name::Delete { field, value } = operation {
                    apply_delete_operation(&mut item, field, value.borrow())?;
                }
            }

            Ok(item)
        }
    };
}

define_update_operation!(
    UpdateOperation,
    AttributeValue,
    UpdateOperand,
    bind_update_expression_plan,
    bind_update_value_plan,
    bind_scalar_update_value_plan,
    apply_update_operations,
    evaluate_update_operand
);
define_update_operation!(
    BoundUpdateOperation<'a>,
    Cow<'a, AttributeValue>,
    BoundUpdateOperand,
    bind_borrowed_update_expression_plan,
    bind_borrowed_update_value_plan,
    bind_borrowed_scalar_update_value_plan,
    apply_bound_update_operations,
    evaluate_bound_update_operand,
    SetArithmetic(BoundUpdateOperand<'a>) => evaluate_bound_set_arithmetic
);

impl BoundUpdateOperation<'_> {
    #[must_use]
    pub fn field_path_arc(&self) -> Arc<AttributePath> {
        Arc::clone(self.path_arc())
    }
}

fn is_scalar_plan(plan: &UpdateValuePlan) -> bool {
    matches!(
        plan,
        UpdateValuePlan::Placeholder(_) | UpdateValuePlan::Literal(_)
    )
}

fn split_operation_parts_preserving_functions(expression: &str) -> Vec<&str> {
    let mut parts = Vec::with_capacity(4);
    let mut current_start = 0;
    let mut paren_depth = 0;
    let bytes = expression.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        let ch = bytes[i] as char;
        match ch {
            '(' => {
                paren_depth += 1;
                i += 1;
            }
            ')' => {
                paren_depth -= 1;
                i += 1;
            }
            ',' => {
                if paren_depth == 0 {
                    if let Some(part) = expression.get(current_start..i).map(str::trim)
                        && !part.is_empty()
                    {
                        parts.push(part);
                    }
                    current_start = i + 1;
                }
                i += 1;
            }
            _ => {
                if paren_depth == 0
                    && ch == ' '
                    && let Some((keyword, advance)) = split_keyword(&bytes[i..])
                {
                    if let Some(part) = expression.get(current_start..i).map(str::trim)
                        && !part.is_empty()
                    {
                        parts.push(part);
                    }
                    current_start = i + advance - keyword.len();
                    i += advance;
                    continue;
                }
                i += 1;
            }
        }
    }

    let part = expression.get(current_start..).unwrap_or("").trim();
    if !part.is_empty() {
        parts.push(part);
    }

    parts
}

/// Parse an update expression into individual operations
pub fn parse_update_expression(
    update_expression: &str,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
    expression_attribute_values: Option<&storage_types::AttributeMap>,
) -> StorageResult<Vec<UpdateOperation>> {
    let plan = cached_update_expression_plan(update_expression, expression_attribute_names)?;
    bind_update_expression_plan(&plan, expression_attribute_values)
}

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
struct CachedUpdateExpressionPlan {
    attribute_names: Vec<(String, String)>,
    plan: Arc<Vec<UpdateOperationPlan>>,
}

#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
enum UpdateOperationPlan {
    Set {
        field: Arc<AttributePath>,
        value: UpdateValuePlan,
    },
    Add {
        field: Arc<AttributePath>,
        value: UpdateValuePlan,
    },
    Remove {
        field: Arc<AttributePath>,
    },
    Delete {
        field: Arc<AttributePath>,
        value: UpdateValuePlan,
    },
}

const MAX_CACHED_UPDATE_EXPRESSIONS: usize = 1024;
/// Variants of one expression text are searched in order.
const MAX_CACHED_NAME_VARIANTS: usize = 8;

fn cached_update_expression_plan(
    update_expression: &str,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
) -> StorageResult<Arc<Vec<UpdateOperationPlan>>> {
    static UPDATE_EXPRESSION_PLAN_CACHE: OnceLock<
        RwLock<HashMap<String, Vec<CachedUpdateExpressionPlan>>>,
    > = OnceLock::new();

    let cache = UPDATE_EXPRESSION_PLAN_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read()
        && let Some(plans) = guard.get(update_expression)
        && let Some(cached) = plans.iter().find(|cached| {
            attribute_names_match(expression_attribute_names, &cached.attribute_names)
        })
    {
        return Ok(Arc::clone(&cached.plan));
    }

    let plan = Arc::new(parse_update_expression_plan(
        update_expression,
        expression_attribute_names,
    )?);
    if let Ok(mut guard) = cache.write() {
        // Names and literals that vary per request would otherwise add plans
        // for ever; a program's fixed expressions stay far below the bounds.
        if guard.len() >= MAX_CACHED_UPDATE_EXPRESSIONS && !guard.contains_key(update_expression) {
            guard.clear();
        }
        let plans = guard.entry(update_expression.to_string()).or_default();
        if let Some(cached) = plans.iter().find(|cached| {
            attribute_names_match(expression_attribute_names, &cached.attribute_names)
        }) {
            return Ok(Arc::clone(&cached.plan));
        }
        if plans.len() >= MAX_CACHED_NAME_VARIANTS {
            plans.clear();
        }
        plans.push(CachedUpdateExpressionPlan {
            attribute_names: sorted_attribute_names(expression_attribute_names),
            plan: Arc::clone(&plan),
        });
    }
    Ok(plan)
}

fn attribute_names_match(
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
    cached_names: &[(String, String)],
) -> bool {
    let Some(names) = expression_attribute_names else {
        return cached_names.is_empty();
    };
    names.len() == cached_names.len()
        && cached_names
            .iter()
            .all(|(key, value)| names.get(key) == Some(value))
}

fn parse_update_expression_plan(
    update_expression: &str,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
) -> StorageResult<Vec<UpdateOperationPlan>> {
    let normalized_expression = normalize_update_section_keywords(update_expression);
    let parts = split_operation_parts_preserving_functions(&normalized_expression);
    let mut operations = Vec::with_capacity(parts.len());

    for part in parts {
        if part == "SET" {
            return Err(StorageError::validation(
                "Invalid UpdateExpression: Syntax error; token: \"<EOF>\", near: \"SET\"",
            ));
        }
        let operation = match part.split_once(' ') {
            Some(("SET", assignment)) => {
                parse_set_plan(assignment.trim(), expression_attribute_names)?
            }
            Some(("ADD", assignment)) => {
                AddDeleteAction::Add.parse(assignment.trim(), expression_attribute_names)?
            }
            Some(("DELETE", assignment)) => {
                AddDeleteAction::Delete.parse(assignment.trim(), expression_attribute_names)?
            }
            Some(("REMOVE", field)) => parse_remove_plan(field.trim(), expression_attribute_names)?,
            _ if operations.is_empty() => {
                return Err(StorageError::validation(format!(
                    "Unknown update operation: {part}"
                )));
            }
            _ if part.contains('=') => parse_set_plan(part, expression_attribute_names)?,
            Some(_) => AddDeleteAction::ContinueAdd.parse(part, expression_attribute_names)?,
            None => parse_remove_plan(part, expression_attribute_names)?,
        };
        operations.push(operation);
    }
    Ok(operations)
}

fn parse_set_plan(
    assignment: &str,
    names: Option<&storage_types::VecMap<String, String>>,
) -> StorageResult<UpdateOperationPlan> {
    let (field, value) = split_assignment(assignment)
        .ok_or_else(|| StorageError::validation(format!("Invalid SET operation: {assignment}")))?;
    let field = Arc::new(resolve_document_path(field, names)?);
    let value = resolve_attribute_value_plan(value, names)?;
    Ok(UpdateOperationPlan::Set { field, value })
}

fn parse_remove_plan(
    name: &str,
    names: Option<&storage_types::VecMap<String, String>>,
) -> StorageResult<UpdateOperationPlan> {
    Ok(UpdateOperationPlan::Remove {
        field: Arc::new(resolve_document_path(name, names)?),
    })
}

enum AddDeleteAction {
    Add,
    Delete,
    ContinueAdd,
}

impl AddDeleteAction {
    fn parse(
        self,
        assignment: &str,
        names: Option<&storage_types::VecMap<String, String>>,
    ) -> StorageResult<UpdateOperationPlan> {
        let (field, value) = assignment.split_once(' ').ok_or_else(|| {
            StorageError::validation(format!("Invalid {}: {assignment}", self.label()))
        })?;
        let field = Arc::new(resolve_document_path(field.trim(), names)?);
        let value = resolve_attribute_value_plan(value.trim(), names)?;
        if matches!(
            value,
            UpdateValuePlan::IfNotExists { .. } | UpdateValuePlan::ListAppend { .. }
        ) {
            return Err(StorageError::validation(format!(
                "{} does not support function calls: {assignment}",
                self.label()
            )));
        }
        Ok(match self {
            Self::Add | Self::ContinueAdd => UpdateOperationPlan::Add { field, value },
            Self::Delete => UpdateOperationPlan::Delete { field, value },
        })
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Add => "ADD operation",
            Self::Delete => "DELETE operation",
            Self::ContinueAdd => "ADD operation continuation",
        }
    }
}

fn split_assignment(assignment: &str) -> Option<(&str, &str)> {
    let (field, value_expr) = assignment.split_once('=')?;
    Some((field.trim(), value_expr.trim()))
}

fn normalize_update_section_keywords(expression: &str) -> String {
    let mut normalized = String::with_capacity(expression.len());
    let mut index = 0;
    let mut paren_depth = 0usize;

    while index < expression.len() {
        let Some(ch) = expression.get(index..).and_then(|tail| tail.chars().next()) else {
            break;
        };
        match ch {
            '(' => {
                paren_depth += 1;
                normalized.push(ch);
                index += ch.len_utf8();
            }
            ')' => {
                paren_depth = paren_depth.saturating_sub(1);
                normalized.push(ch);
                index += ch.len_utf8();
            }
            _ if paren_depth == 0 => {
                if let Some((keyword, consumed)) = update_section_keyword_at(expression, index) {
                    while normalized.ends_with(char::is_whitespace) {
                        normalized.pop();
                    }
                    if !normalized.is_empty() && !normalized.ends_with(',') {
                        normalized.push(' ');
                    }
                    normalized.push_str(keyword);
                    normalized.push(' ');
                    index += consumed;
                    while expression
                        .get(index..)
                        .and_then(|tail| tail.chars().next())
                        .is_some_and(char::is_whitespace)
                    {
                        index += expression
                            .get(index..)
                            .and_then(|tail| tail.chars().next())
                            .map_or(0, char::len_utf8);
                    }
                    continue;
                }
                normalized.push(ch);
                index += ch.len_utf8();
            }
            _ => {
                normalized.push(ch);
                index += ch.len_utf8();
            }
        }
    }

    normalized
}

fn update_section_keyword_at(expression: &str, index: usize) -> Option<(&'static str, usize)> {
    if index > 0 {
        let previous = expression.get(..index)?.chars().next_back()?;
        if !previous.is_whitespace() && previous != ',' {
            return None;
        }
    }
    let remaining = expression.get(index..)?;
    for keyword in ["SET", "REMOVE", "ADD", "DELETE"] {
        let candidate = remaining.get(..keyword.len())?;
        if !candidate.eq_ignore_ascii_case(keyword) {
            continue;
        }
        let after_keyword = remaining.get(keyword.len()..)?;
        let Some(next) = after_keyword.chars().next() else {
            continue;
        };
        if next.is_whitespace() {
            return Some((keyword, keyword.len()));
        }
    }
    None
}

fn split_keyword(bytes: &[u8]) -> Option<(&'static str, usize)> {
    for (pattern, keyword) in UPDATE_SECTION_KEYWORDS {
        if bytes.starts_with(pattern) {
            return Some((keyword, pattern.len()));
        }
    }
    None
}

fn sorted_attribute_names(
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
) -> Vec<(String, String)> {
    let mut names = expression_attribute_names
        .into_iter()
        .flat_map(|names| names.iter())
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// REMOVE paths resolve against the original item: list indices are removed
/// from the highest down and a child path before its parent.
fn remove_in_resolution_order<'a>(
    item: &mut AttributeMap,
    paths: impl Iterator<Item = &'a AttributePath>,
) -> StorageResult<()> {
    let mut paths = paths.collect::<Vec<_>>();
    if paths.len() > 1 {
        paths.sort_by(|left, right| compare_document_paths(right, left));
    }
    for path in paths {
        remove_attribute_value(item, path)?;
    }
    Ok(())
}

fn compare_document_paths(left: &AttributePath, right: &AttributePath) -> std::cmp::Ordering {
    use std::cmp::Ordering;

    use storage_types::condition::PathElement;

    for (left, right) in left.elements().iter().zip(right.elements()) {
        let ordering = match (left, right) {
            (PathElement::Name(left), PathElement::Name(right)) => left.cmp(right),
            (PathElement::Index(left), PathElement::Index(right)) => left.cmp(right),
            (PathElement::Name(_), PathElement::Index(_)) => Ordering::Less,
            (PathElement::Index(_), PathElement::Name(_)) => Ordering::Greater,
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    left.elements().len().cmp(&right.elements().len())
}

/// A top-level DELETE target is taken out of the item and put back only when
/// members remain; a nested target is read, edited and written at its path.
fn apply_delete_operation(
    item: &mut AttributeMap,
    field: &AttributePath,
    value: &AttributeValue,
) -> StorageResult<()> {
    let Some(name) = field.top_level() else {
        let Some(existing_value) = field.lookup(item) else {
            return require_update_parent(item, field);
        };
        let mut existing_value = existing_value.clone();
        return if apply_delete_set_operation(&mut existing_value, value)? {
            remove_attribute_value(item, field)
        } else {
            set_attribute_value(item, field, existing_value)
        };
    };
    let Some(mut existing_value) = item.remove(name) else {
        return Ok(());
    };
    if !apply_delete_set_operation(&mut existing_value, value)? {
        item.insert(name.to_string(), existing_value);
    }
    Ok(())
}

fn apply_add_operation(
    item: &mut AttributeMap,
    field: &AttributePath,
    value: &AttributeValue,
) -> StorageResult<()> {
    // Validate the operand before touching state so malformed numbers fail
    // even when the target attribute is absent.
    if let AttributeValue::N(number) = value {
        parse_add_number(field, number)?;
    } else {
        validate_add_operand(field, value)?;
    }

    // A failed update drops its working item, so a top-level value is edited
    // in place; a nested one is read, edited and written at its path.
    if let Some(name) = field.top_level() {
        return match item.get_mut(name) {
            Some(existing_value) => add_to_value(existing_value, field, value),
            None => set_attribute_value(item, field, value.clone()),
        };
    }
    let Some(existing_value) = field.lookup(item) else {
        return set_attribute_value(item, field, value.clone());
    };
    let mut updated_value = existing_value.clone();
    add_to_value(&mut updated_value, field, value)?;
    set_attribute_value(item, field, updated_value)
}

fn add_to_value(
    existing_value: &mut AttributeValue,
    field: &AttributePath,
    value: &AttributeValue,
) -> StorageResult<()> {
    match (existing_value, value) {
        (AttributeValue::N(existing_num), AttributeValue::N(add_num)) => {
            let parsed = parse_add_number(field, add_num)?;
            *existing_num = add_add_expression_with_rhs(field, existing_num, &parsed)?;
        }
        (AttributeValue::SS(existing_set), AttributeValue::SS(add_set)) => {
            append_unique_values(existing_set, add_set, string_set_members_equal);
        }
        (AttributeValue::BS(existing_set), AttributeValue::BS(add_set)) => {
            append_unique_values(existing_set, add_set, binary_set_members_equal);
        }
        (AttributeValue::NS(existing_set), AttributeValue::NS(add_set)) => {
            append_unique_values(existing_set, add_set, numeric_set_members_equal);
        }
        _ => {
            return Err(update_operand_type_error());
        }
    }
    Ok(())
}

fn validate_add_operand(field: &AttributePath, value: &AttributeValue) -> StorageResult<()> {
    match value {
        AttributeValue::N(num) => {
            validate_add_number(field, num)?;
            Ok(())
        }
        AttributeValue::SS(values) | AttributeValue::NS(values) | AttributeValue::BS(values) => {
            if values.is_empty() {
                return Err(StorageError::validation(format!(
                    "ADD operation requires a non-empty set operand for field {field}"
                )));
            }
            Ok(())
        }
        _ => Err(StorageError::validation(format!(
            "ADD operation requires a number or set operand for field {field}, got {}",
            attribute_value_type_name(value),
        ))),
    }
}

fn append_unique_values(
    existing: &mut Vec<String>,
    values_to_add: &[String],
    is_same: fn(&str, &str) -> bool,
) {
    for value in values_to_add {
        if !existing.iter().any(|member| is_same(member, value)) {
            existing.push(value.clone());
        }
    }
}

fn apply_delete_set_operation(
    existing_value: &mut AttributeValue,
    delete_value: &AttributeValue,
) -> StorageResult<bool> {
    match (existing_value, delete_value) {
        (AttributeValue::SS(existing_set), AttributeValue::SS(delete_set)) => {
            remove_set_members(existing_set, delete_set, string_set_members_equal);
            Ok(existing_set.is_empty())
        }
        (AttributeValue::BS(existing_set), AttributeValue::BS(delete_set)) => {
            remove_set_members(existing_set, delete_set, binary_set_members_equal);
            Ok(existing_set.is_empty())
        }
        (AttributeValue::NS(existing_set), AttributeValue::NS(delete_set)) => {
            remove_set_members(existing_set, delete_set, numeric_set_members_equal);
            Ok(existing_set.is_empty())
        }
        _ => Err(update_operand_type_error()),
    }
}

fn update_operand_type_error() -> StorageError {
    StorageError::validation("An operand in the update expression has an incorrect data type")
}

pub(super) fn remove_set_members(
    existing_set: &mut Vec<String>,
    delete_set: &[String],
    is_same: fn(&str, &str) -> bool,
) {
    existing_set.retain(|member| !delete_set.iter().any(|value| is_same(member, value)));
}

pub(super) fn string_set_members_equal(left: &str, right: &str) -> bool {
    left == right
}

/// A request may leave out Base64 padding, so two spellings can name the same
/// bytes.
fn binary_set_members_equal(left: &str, right: &str) -> bool {
    use storage_types::dynamodb_binary::canonical_binary_text;
    canonical_binary_text(left) == canonical_binary_text(right)
}

fn attribute_value_type_name(value: &AttributeValue) -> &'static str {
    match value {
        AttributeValue::S(_) => "S",
        AttributeValue::N(_) => "N",
        AttributeValue::B(_) => "B",
        AttributeValue::SS(_) => "SS",
        AttributeValue::NS(_) => "NS",
        AttributeValue::BS(_) => "BS",
        AttributeValue::BOOL(_) => "BOOL",
        AttributeValue::NULL(_) => "NULL",
        AttributeValue::L(_) => "L",
        AttributeValue::M(_) => "M",
    }
}

/// Execute an update item operation with condition checking and retry logic
pub fn before_update_item<'a>(
    update_expression: &str,
    condition_expression: Option<&str>,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
    expression_attribute_values: Option<&'a storage_types::AttributeMap>,
) -> StorageResult<(Vec<BoundUpdateOperation<'a>>, Option<Condition>)> {
    before_update_item_optional(
        Some(update_expression),
        condition_expression,
        expression_attribute_names,
        expression_attribute_values,
    )
}

pub fn before_update_item_optional<'a>(
    update_expression: Option<&str>,
    condition_expression: Option<&str>,
    expression_attribute_names: Option<&storage_types::VecMap<String, String>>,
    expression_attribute_values: Option<&'a storage_types::AttributeMap>,
) -> StorageResult<(Vec<BoundUpdateOperation<'a>>, Option<Condition>)> {
    let operations = if let Some(update_expression) = update_expression {
        let plan = cached_update_expression_plan(update_expression, expression_attribute_names)?;
        bind_borrowed_update_expression_plan(&plan, expression_attribute_values)?
    } else {
        Vec::new()
    };

    let condition = condition_expression
        .map(|expression| {
            parse_condition_expression_typed(
                expression,
                expression_attribute_names,
                expression_attribute_values,
            )
            .map_err(StorageError::validation)
        })
        .transpose()?;

    Ok((operations, condition))
}

fn numeric_set_members_equal(left: &str, right: &str) -> bool {
    storage_types::compare_dynamodb_numbers(left, right).is_ok_and(std::cmp::Ordering::is_eq)
}
