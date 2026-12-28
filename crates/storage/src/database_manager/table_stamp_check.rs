//! The read half of the table stamp: in single-table mode every full item a
//! manager entry returns must carry the stamp of the table it came from
//! (`storage_types::table_stamp`), and the entry removes the stamp once it is
//! checked, so no decoder, projection or caller sees `_tn`. Projected reads add
//! `_tn` to their projection so they are checked too. A missing or foreign
//! stamp is an internal error. The diagnostic identifies the table.
//!
//! The one exemption is a table this manager reads but never writes, such as
//! an application's own source table written by a plain DynamoDB-compatible
//! client: `get_unstamped_item` and `query_unstamped_table` name that choice
//! at the call site, so every other entry stays checked.
use storage_types::{
    AttributeMap, StorageEnum, StorageError, StorageResult, TableName, VecMap, WireItem,
    context::WrappedError as _, single_table_entity::TABLE_STAMP_ATTR, table_stamp,
};

use super::DatabaseManager;
use crate::entity_envelope_apply::names_attribute;

impl DatabaseManager {
    /// The table whose stamp this manager writes and checks: `Some` only in
    /// single-table mode.
    pub(super) fn stamped_table(&self, table: &TableName) -> Option<TableName> {
        self.single_table_mode_enabled().then(|| table.clone())
    }

    /// Checks and strips the full image a write returns, or the one its
    /// condition failure carries.
    pub(super) fn verify_write_response<R>(
        &self,
        table: Option<&TableName>,
        response: StorageResult<R>,
        image: impl FnOnce(&mut R) -> Option<&mut AttributeMap>,
    ) -> StorageResult<R> {
        let Some(table) = table else {
            return response;
        };
        match response {
            Ok(mut response) => {
                if let Some(item) = image(&mut response) {
                    verify_attribute_map(table, item)?;
                }
                Ok(response)
            }
            Err(error) => Err(verify_error_images(error, |_| Some(table))),
        }
    }
}

/// Checks and strips every item read from `table`.
pub(super) fn verify_read_items<'a>(
    table: &TableName,
    items: impl IntoIterator<Item = &'a mut WireItem>,
) -> StorageResult<()> {
    let stamp = table_stamp::TableStamp::of(table);
    for item in items {
        if let Err(error) = table_stamp::verify_and_strip_wire_item(stamp, item) {
            tracing::error!(table = %table, "stored item table stamp check failed");
            return Err(error);
        }
    }
    Ok(())
}

/// Checks and strips a full image already decoded into an attribute map.
pub(super) fn verify_attribute_map(
    table: &TableName,
    item: &mut AttributeMap,
) -> StorageResult<()> {
    verify_stamped_map(table, table_stamp::TableStamp::of(table), item)
}

/// `verify_attribute_map` for a page whose table stamp is already known.
pub(super) fn verify_stamped_map(
    table: &TableName,
    stamp: table_stamp::TableStamp,
    item: &mut AttributeMap,
) -> StorageResult<()> {
    table_stamp::verify_and_strip_attribute_map(stamp, item).inspect_err(|_| {
        tracing::error!(table = %table, "stored item table stamp check failed");
    })
}

/// Checks and strips the stamp an `UPDATED_OLD` or `UPDATED_NEW` image holds.
/// The image holds only updated attributes, so a stamp is not required; one
/// left empty is absent, as without a stamp.
pub(super) fn verify_partial_image(
    table: &TableName,
    image: &mut Option<AttributeMap>,
) -> StorageResult<()> {
    let Some(item) = image
        .as_mut()
        .filter(|item| item.contains_key(TABLE_STAMP_ATTR))
    else {
        return Ok(());
    };
    verify_attribute_map(table, item)?;
    if item.is_empty() {
        *image = None;
    }
    Ok(())
}

/// Checks and strips the old images a condition failure returns; a failing
/// image replaces the failure with the check's error. `table_of` names the
/// table of transaction member `index` (a single write ignores it).
pub(super) fn verify_error_images<'a>(
    error: StorageError,
    table_of: impl Fn(usize) -> Option<&'a TableName>,
) -> StorageError {
    let carries_image = match error.to_enum() {
        StorageEnum::ConditionalCheckFailedWithItem { .. } => true,
        StorageEnum::TransactionCanceled { reasons } => {
            reasons.iter().any(|reason| reason.item.is_some())
        }
        _ => false,
    };
    if !carries_image {
        return error;
    }
    let mut failed = None;
    let error = error.map_base(|base| failed = verify_base_images(base, &table_of).err());
    failed.unwrap_or(error)
}

fn verify_base_images<'a>(
    base: &mut StorageEnum,
    table_of: &impl Fn(usize) -> Option<&'a TableName>,
) -> StorageResult<()> {
    match base {
        StorageEnum::ConditionalCheckFailedWithItem { item } => match table_of(0) {
            Some(table) => verify_attribute_map(table, item),
            None => Ok(()),
        },
        StorageEnum::TransactionCanceled { reasons } => {
            for (index, reason) in reasons.iter_mut().enumerate() {
                if let (Some(table), Some(item)) = (table_of(index), reason.item.as_mut()) {
                    verify_attribute_map(table, item)?;
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Adds `_tn` to a projection that does not name it, so a projected read
/// still returns the stamp it is checked against.
pub(crate) fn project_table_stamp(
    projection_expression: &mut Option<String>,
    attributes_to_get: Option<&mut Vec<String>>,
    names: Option<&VecMap<String, String>>,
) {
    if let Some(projection) = projection_expression.as_mut()
        && !projection.trim().is_empty()
        && !names_attribute(projection, names, TABLE_STAMP_ATTR)
    {
        projection.push_str(", ");
        projection.push_str(TABLE_STAMP_ATTR);
    }
    if let Some(attributes) = attributes_to_get
        && !attributes.is_empty()
        && !attributes.iter().any(|name| name == TABLE_STAMP_ATTR)
    {
        attributes.push(TABLE_STAMP_ATTR.to_string());
    }
}
