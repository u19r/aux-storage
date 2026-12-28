//! Ordered KV spans for table and GSI Query and Scan pages.

use std::ops::Bound;

use storage_provider::{BoundRangeReadPage, BoundRangeReadPlan, RangeSortBounds};
use storage_types::{
    AttributeValue, BoundTableInfo, IndexName, ItemKey, StorageError, StorageResult,
    condition::Condition,
};

use crate::{
    catalog::table_id_from_history,
    gsi::ordered_projection_key,
    item_read::primary_item_key,
    range::prefix_upper_bound,
    table_key_layout::{TableSubFamily, table_prefix},
};

pub(super) fn index_id(table: &BoundTableInfo, name: &IndexName) -> StorageResult<u16> {
    table
        .binding
        .gsi(name)
        .map(|index| index.index_id)
        .ok_or_else(|| StorageError::internal("KV index binding is absent"))
}

pub(super) struct PhysicalSpan {
    pub(super) begin: Vec<u8>,
    pub(super) end: Vec<u8>,
}

pub(super) fn physical_span(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    page: &BoundRangeReadPage<'_>,
) -> StorageResult<PhysicalSpan> {
    let index_id = bound
        .index_name
        .as_ref()
        .map(|name| index_id(table, name))
        .transpose()?;
    let mut span = condition_span(table, index_id, bound, page.condition)?;
    if let Some(start) = page.start.as_ref() {
        let physical = physical_item_key(table, bound, start)?;
        if page.forward {
            span.begin = span.begin.max(after_key(physical));
        } else {
            span.end = span.end.min(physical);
        }
    }
    Ok(span)
}

fn condition_span(
    table: &BoundTableInfo,
    index_id: Option<u16>,
    bound: &BoundRangeReadPlan<'_>,
    condition: Option<&Condition>,
) -> StorageResult<PhysicalSpan> {
    if let (Some(index), Some(index_id), Some(condition)) = (&bound.index, index_id, condition) {
        return super::index_key_layout::index_condition_span(table, index, index_id, condition);
    }
    let prefix = range_prefix(table, index_id)?;
    let mut span = PhysicalSpan {
        begin: prefix.clone(),
        end: prefix_upper_bound(&prefix)
            .ok_or_else(|| StorageError::internal("KV range prefix has no upper bound"))?,
    };
    if let Some(bounds) = bound.key_bounds(condition)? {
        let partition = table_key_prefix(table, bounds.partition, None)?;
        span.end = prefix_upper_bound(&partition)
            .ok_or_else(|| StorageError::internal("KV range prefix has no upper bound"))?;
        span.begin = partition;
        if let Some((_, sort)) = bounds.sort {
            let [begin, end] = encode_sort_bounds(table, bounds.partition, sort)?;
            if let Some(begin) = begin {
                span.begin = span.begin.max(begin);
            }
            if let Some(end) = end {
                span.end = span.end.min(end);
            }
        }
    }
    Ok(span)
}

pub(super) fn hash_equality<'a>(
    condition: &'a Condition,
    field: &str,
) -> Option<&'a AttributeValue> {
    match condition {
        Condition::Equal { field: name, value } if name.top_level() == Some(field) => Some(value),
        Condition::And { conditions } => conditions
            .iter()
            .find_map(|part| hash_equality(part, field)),
        _ => None,
    }
}

pub(super) fn find_sort_condition<'a>(
    condition: &'a Condition,
    field: &str,
) -> Option<&'a Condition> {
    match condition {
        Condition::And { conditions } => conditions
            .iter()
            .find_map(|part| find_sort_condition(part, field)),
        Condition::Equal { field: name, .. }
        | Condition::LessThan { field: name, .. }
        | Condition::LessThanEqual { field: name, .. }
        | Condition::GreaterThan { field: name, .. }
        | Condition::GreaterThanEqual { field: name, .. }
        | Condition::Between { field: name, .. }
        | Condition::BeginsWith { field: name, .. }
            if name.top_level() == Some(field) =>
        {
            Some(condition)
        }
        _ => None,
    }
}

fn encode_sort_bounds(
    table: &BoundTableInfo,
    hash: &AttributeValue,
    bounds: RangeSortBounds<'_>,
) -> StorageResult<[Option<Vec<u8>>; 2]> {
    let exact = |value: &AttributeValue| {
        let mut key = table_key_prefix(table, hash, Some(value))?;
        key.push(0x14);
        Ok::<_, StorageError>(key)
    };
    match bounds {
        RangeSortBounds::Equal(value) => {
            let key = exact(value)?;
            Ok([Some(key.clone()), Some(after_key(key))])
        }
        RangeSortBounds::Interval { lower, upper } => {
            let lower = match lower {
                Bound::Included(value) => Some(exact(value)?),
                Bound::Excluded(value) => Some(after_key(exact(value)?)),
                Bound::Unbounded => None,
            };
            let upper = match upper {
                Bound::Included(value) => Some(after_key(exact(value)?)),
                Bound::Excluded(value) => Some(exact(value)?),
                Bound::Unbounded => None,
            };
            Ok([lower, upper])
        }
        RangeSortBounds::Prefix(prefix) => {
            let mut low = table_key_prefix(table, hash, Some(prefix))?;
            if low.len() > table_key_prefix(table, hash, None)?.len() {
                low.pop();
            }
            let high = prefix_upper_bound(&low);
            Ok([Some(low), high])
        }
    }
}

fn range_prefix(table: &BoundTableInfo, index_id: Option<u16>) -> StorageResult<Vec<u8>> {
    let family = if index_id.is_some() {
        TableSubFamily::GsiEntry
    } else {
        TableSubFamily::Item
    };
    let mut prefix = Vec::new();
    prefix.extend_from_slice(&table_prefix(
        table_id_from_history(table.history_id)?,
        family,
    ));
    if let Some(index_id) = index_id {
        prefix.extend_from_slice(&index_id.to_be_bytes());
    }
    Ok(prefix)
}

fn table_key_prefix(
    table: &BoundTableInfo,
    hash: &AttributeValue,
    sort: Option<&AttributeValue>,
) -> StorageResult<Vec<u8>> {
    let mut prefix = range_prefix(table, None)?;
    let key = ItemKey::table_key(table.table_name.clone(), hash.clone(), sort.cloned());
    prefix.extend_from_slice(&crate::primary_key_layout::encode_suffix(
        &key.sorted_storage_suffix()?,
    )?);
    Ok(prefix)
}

pub(super) fn after_key(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}

pub(super) fn physical_item_key(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
    key: &ItemKey,
) -> StorageResult<Vec<u8>> {
    if let Some(name) = &bound.index_name {
        ordered_projection_key(
            table_id_from_history(table.history_id)?,
            index_id(table, name)?,
            key,
        )
    } else {
        primary_item_key(
            table_id_from_history(table.history_id)?,
            table,
            &key.key_attributes(&table.info)?,
        )
    }
}
