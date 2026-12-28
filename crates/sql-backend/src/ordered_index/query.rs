use storage_provider::{BoundRangeReadPage, BoundRangeReadPlan};
use storage_types::{
    AttributeValue, BoundTableInfo, KeyType, StorageError, StorageResult, condition::Condition,
};

use super::{
    OrderedRange, index_key, key_layout::append_component, prefix_upper_bound,
    projection::projection_scope, range_statement,
};
use crate::{SqlLayout, SqlStatement};

pub(crate) fn projection_range_statement(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    page: &BoundRangeReadPage<'_>,
) -> StorageResult<SqlStatement> {
    let index = bound
        .index
        .as_ref()
        .ok_or_else(|| StorageError::internal("ordered GSI range has no index"))?;
    let scope = projection_scope(table, &index.index_name)?;
    let (mut lower, mut upper) = if let Some(condition) = page.condition {
        let mut prefix = Vec::new();
        for field in index
            .key_schema
            .iter()
            .filter(|field| field.key_type == KeyType::Hash)
        {
            let Some(Condition::Equal { value, .. }) = comparison(condition, &field.attribute_name)
            else {
                return Err(StorageError::internal(
                    "checked GSI query lacks a partition equality",
                ));
            };
            append_component(&mut prefix, value, false)?;
        }
        let mut interval = None;
        for field in index
            .key_schema
            .iter()
            .filter(|field| field.key_type == KeyType::Range)
        {
            let Some(comparison) = comparison(condition, &field.attribute_name) else {
                break;
            };
            if let Condition::Equal { value, .. } = comparison {
                append_component(&mut prefix, value, false)?;
                continue;
            }
            let exact = |value: &AttributeValue| -> StorageResult<Vec<u8>> {
                let mut bytes = prefix.clone();
                append_component(&mut bytes, value, false)?;
                Ok(bytes)
            };
            let mut lower = Some(prefix.clone());
            let mut upper = prefix_upper_bound(&prefix);
            match comparison {
                Condition::LessThan { value, .. } => upper = Some(exact(value)?),
                Condition::LessThanEqual { value, .. } => {
                    upper = prefix_upper_bound(&exact(value)?)
                }
                Condition::GreaterThan { value, .. } => lower = prefix_upper_bound(&exact(value)?),
                Condition::GreaterThanEqual { value, .. } => lower = Some(exact(value)?),
                Condition::Between { min, max, .. } => {
                    lower = Some(exact(min)?);
                    upper = prefix_upper_bound(&exact(max)?);
                }
                Condition::BeginsWith { prefix: value, .. } => {
                    let mut bytes = prefix.clone();
                    append_component(&mut bytes, value, true)?;
                    upper = prefix_upper_bound(&bytes);
                    lower = Some(bytes);
                }
                _ => {
                    return Err(StorageError::internal(
                        "checked GSI sort comparison is unsupported",
                    ));
                }
            }
            interval = Some((lower, upper));
            break;
        }
        interval.unwrap_or_else(|| (Some(prefix.clone()), prefix_upper_bound(&prefix)))
    } else {
        (None, None)
    };
    if let Some(start) = &page.start {
        let mut cursor = index_key(start)?;
        if page.forward {
            cursor.push(0);
            if lower.as_ref().is_none_or(|lower| cursor > *lower) {
                lower = Some(cursor);
            }
        } else if upper.as_ref().is_none_or(|upper| cursor < *upper) {
            upper = Some(cursor);
        }
    }
    range_statement(
        engine,
        OrderedRange {
            scope: &scope,
            lower: lower.as_deref(),
            upper: upper.as_deref(),
            forward: page.forward,
            items: page.budget.max_items,
            bytes: page.budget.max_evaluated_bytes,
        },
    )
}

fn comparison<'a>(condition: &'a Condition, field: &str) -> Option<&'a Condition> {
    match condition {
        Condition::And { conditions } => conditions.iter().find_map(|part| comparison(part, field)),
        Condition::Equal { field: name, .. }
        | Condition::LessThan { field: name, .. }
        | Condition::LessThanEqual { field: name, .. }
        | Condition::GreaterThan { field: name, .. }
        | Condition::GreaterThanEqual { field: name, .. }
        | Condition::Between { field: name, .. }
        | Condition::BeginsWith { field: name, .. }
            if name == field =>
        {
            Some(condition)
        }
        _ => None,
    }
}
