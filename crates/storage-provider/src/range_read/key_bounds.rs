//! Checked logical Query bounds, shared by SQL predicates and KV byte ranges.

use std::ops::Bound;

use storage_types::{
    AttributeValue, KeySchemaElement, StorageError, StorageResult,
    condition::{AttributePath, Condition},
};

use super::BoundRangeReadPlan;

pub struct RangeKeyBounds<'a> {
    pub partition: &'a AttributeValue,
    pub sort: Option<(&'a str, RangeSortBounds<'a>)>,
}

#[derive(Clone, Copy)]
pub enum RangeSortBounds<'a> {
    Equal(&'a AttributeValue),
    Interval {
        lower: Bound<&'a AttributeValue>,
        upper: Bound<&'a AttributeValue>,
    },
    Prefix(&'a AttributeValue),
}

impl BoundRangeReadPlan<'_> {
    /// Lower an already validated condition. Scans have no key bounds.
    pub fn key_bounds<'a>(
        &'a self,
        condition: Option<&'a Condition>,
    ) -> StorageResult<Option<RangeKeyBounds<'a>>> {
        let Some(condition) = condition else {
            return Ok(None);
        };
        let schema = self
            .index
            .as_ref()
            .map_or(self.table.key_schema.as_slice(), |index| {
                index.key_schema.as_slice()
            });
        let mut keys = KeySchemaElement::ordered(schema);
        let hash = keys
            .next()
            .ok_or_else(|| StorageError::internal("range schema lacks a hash key"))?;
        let partition = find_condition(condition, |part| match part {
            Condition::Equal { field, value }
                if field.top_level() == Some(hash.attribute_name.as_str()) =>
            {
                Some(value)
            }
            _ => None,
        })
        .ok_or_else(|| StorageError::internal("validated query lacks a hash equality"))?;
        let sort = keys.next().and_then(|key| {
            find_condition(condition, |part| {
                let (path, bounds) = RangeSortBounds::from_condition(part)?;
                (path.top_level() == Some(key.attribute_name.as_str()))
                    .then_some((key.attribute_name.as_str(), bounds))
            })
        });
        Ok(Some(RangeKeyBounds { partition, sort }))
    }
}

fn find_condition<'a, T>(
    condition: &'a Condition,
    find: impl Fn(&'a Condition) -> Option<T> + Copy,
) -> Option<T> {
    if let Condition::And { conditions } = condition {
        return conditions
            .iter()
            .find_map(|part| find_condition(part, find));
    }
    find(condition)
}

impl<'a> RangeSortBounds<'a> {
    pub fn from_condition(condition: &'a Condition) -> Option<(&'a AttributePath, Self)> {
        use Bound::{Excluded, Included, Unbounded};
        let (field, lower, upper) = match condition {
            Condition::Equal { field, value } => return Some((field, Self::Equal(value))),
            Condition::LessThan { field, value } => (field, Unbounded, Excluded(value)),
            Condition::LessThanEqual { field, value } => (field, Unbounded, Included(value)),
            Condition::GreaterThan { field, value } => (field, Excluded(value), Unbounded),
            Condition::GreaterThanEqual { field, value } => (field, Included(value), Unbounded),
            Condition::Between { field, min, max } => (field, Included(min), Included(max)),
            Condition::BeginsWith { field, prefix } => return Some((field, Self::Prefix(prefix))),
            _ => return None,
        };
        Some((field, Self::Interval { lower, upper }))
    }
}
