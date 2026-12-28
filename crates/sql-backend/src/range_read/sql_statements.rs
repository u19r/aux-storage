//! SQL text and bindings for bounded Query and Scan pages.

use std::{borrow::Cow, ops::Bound};

use storage_provider::{BoundRangeReadPage, BoundRangeReadPlan, RangeSortBounds};
use storage_types::{
    AttributeName, AttributeValue, BoundTableInfo, KeyAttributeType, KeySchemaElement,
    StorageError, StorageResult, condition::Condition,
};

use super::projection::RangeProjection;
use crate::{SqlEngine, SqlLayout, SqlStatement, SqlValue, item_read::encode_key_value};

pub(super) struct KeyColumn {
    pub logical: String,
    pub(super) physical: String,
    pub kind: KeyAttributeType,
}

/// The page key in index order. A GSI page reads the item relation through
/// the GSI partial index: `(gsi pk[, gsi sk], pk[, sk])`.
pub(super) fn ordered_columns(
    table: &BoundTableInfo,
    bound: &BoundRangeReadPlan<'_>,
) -> StorageResult<Vec<KeyColumn>> {
    let mut columns = Vec::new();
    if let Some(index) = bound.index.as_ref() {
        let gsi = table
            .binding
            .gsi(&index.index_name)
            .ok_or_else(|| StorageError::internal("SQL GSI is absent from the catalog binding"))?;
        columns.extend(
            crate::item_schema::ordered_gsi_columns(&table.info, gsi)?
                .into_iter()
                .map(|column| KeyColumn {
                    logical: column.attribute.clone(),
                    physical: crate::item_schema::key_column_identifier(column),
                    kind: column.kind,
                }),
        );
    }
    columns.extend(schema_columns(table, &table.info.key_schema));
    Ok(columns)
}

fn schema_columns(
    table: &BoundTableInfo,
    schema: &[KeySchemaElement],
) -> impl Iterator<Item = KeyColumn> {
    KeySchemaElement::ordered(schema).map(move |key| {
        let kind = table
            .info
            .attribute_definitions
            .iter()
            .find(|definition| definition.attribute_name == key.attribute_name)
            .map_or(KeyAttributeType::S, |definition| definition.attribute_type);
        KeyColumn {
            logical: key.attribute_name.clone(),
            physical: AttributeName::new(&key.attribute_name)
                .sanitized()
                .to_owned(),
            kind,
        }
    })
}

/// The GSI projection that a GSI page applies before the FilterExpression,
/// the page byte limit. `KEYS_ONLY` selects only key
/// columns, so the partial index covers the page; with table stamps it reads
/// the image, like `INCLUDE`, to return the stored stamp.
pub(super) enum GsiRowShape {
    KeysOnly,
    Include(Vec<String>),
    All,
}

impl GsiRowShape {
    pub(super) fn for_index(
        table: &BoundTableInfo,
        index: &storage_types::GlobalSecondaryIndex,
        has_table_stamps: bool,
    ) -> Self {
        match index.projection.projection_type.as_ref() {
            Some(storage_types::ProjectionType::KeysOnly) if !has_table_stamps => Self::KeysOnly,
            Some(
                storage_types::ProjectionType::KeysOnly | storage_types::ProjectionType::Include,
            ) => Self::Include(
                storage_common::gsi_projection_fields(
                    Some(&index.projection),
                    &table.info.key_schema,
                    &index.key_schema,
                )
                .into_iter()
                .map(str::to_owned)
                .collect(),
            ),
            Some(storage_types::ProjectionType::All) | None => Self::All,
        }
    }

    pub(super) const fn reads_image(&self) -> bool {
        !matches!(self, Self::KeysOnly)
    }
}

pub(super) struct RangeStatementInput<'a, 'b> {
    pub table: &'a BoundTableInfo,
    pub bound: &'a BoundRangeReadPlan<'b>,
    pub page: &'a BoundRangeReadPage<'b>,
    pub columns: &'a [KeyColumn],
    pub gsi: Option<&'a GsiRowShape>,
}

pub(super) fn range_statement<P: RangeProjection>(
    engine: impl SqlLayout,
    input: &RangeStatementInput<'_, '_>,
) -> StorageResult<SqlStatement> {
    let content: &[&str] = match input.gsi {
        Some(shape) if shape.reads_image() => &["item_value"],
        Some(_) => &[],
        None => &[P::EVALUATED_BYTES, P::COLUMNS],
    };
    select_range(engine, input, content)
}

pub(super) fn select_range(
    engine: impl SqlLayout,
    input: &RangeStatementInput<'_, '_>,
    content: &[&str],
) -> StorageResult<SqlStatement> {
    let RangeStatementInput {
        table,
        bound,
        page,
        columns,
        ..
    } = input;
    let physical = engine.item_table_name(table.history_id);
    let mut binds = Vec::new();
    let mut predicates = Vec::new();
    if let Some(index) = bound.index.as_ref() {
        // The predicate of the partial index; sparse items are absent.
        predicates.extend(
            columns[..index.key_schema.len()]
                .iter()
                .map(|column| format!("\"{}\" IS NOT NULL", column.physical)),
        );
    }
    if engine.engine() == SqlEngine::Postgres
        && bound.index.is_none()
        && let Some(condition) = page.condition
    {
        binds.push(SqlValue::Blob(
            crate::primary_key_layout::query_partition_digest(table, condition)?,
        ));
        predicates.push(format!(
            "\"{}\"={}",
            crate::primary_key_layout::PARTITION_KEY_COLUMN,
            engine.engine().placeholder(binds.len())
        ));
    }
    if let Some(condition) = page.condition {
        predicates.push(compile_key_bounds(engine, condition, columns, &mut binds)?);
    }
    if let Some(start) = page.start.as_ref() {
        let attributes = start.key_attributes(&table.info)?;
        let left = columns
            .iter()
            .map(|column| format!("\"{}\"", column.physical))
            .collect::<Vec<_>>()
            .join(", ");
        let mut right = Vec::with_capacity(columns.len());
        for column in columns.iter() {
            let value = attributes.get(&column.logical).ok_or_else(|| {
                StorageError::internal("bound range continuation lacks a key field")
            })?;
            right.push(bind_key(engine, column, value, &mut binds)?);
        }
        let comparison = if page.forward { ">" } else { "<" };
        predicates.push(format!("({left}) {comparison} ({})", right.join(", ")));
    }
    let where_clause = if predicates.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", predicates.join(" AND "))
    };
    let keys = columns.iter().enumerate().map(|(ordinal, column)| {
        let physical = format!("\"{}\"", column.physical);
        if engine.engine() == SqlEngine::Postgres && column.kind == KeyAttributeType::N {
            format!("CAST({physical} AS TEXT) AS \"__aux_decoded_key_{ordinal}\"")
        } else {
            physical
        }
    });
    let selected = keys
        .chain(content.iter().map(|column| (*column).to_owned()))
        .collect::<Vec<_>>()
        .join(", ");
    let direction = if page.forward { "ASC" } else { "DESC" };
    let order = columns
        .iter()
        .map(|column| format!("\"{}\" {direction}", column.physical))
        .collect::<Vec<_>>()
        .join(", ");
    let limit = page.budget.max_items.saturating_add(1);
    binds.push(SqlValue::Integer(i64::from(limit)));
    let sql = format!(
        "SELECT {selected} FROM \"{physical}\" {where_clause} ORDER BY {order} LIMIT {}",
        engine.engine().placeholder(binds.len()),
    );
    Ok(SqlStatement::new(sql, binds))
}

pub(super) fn compile_key_bounds(
    engine: impl SqlLayout,
    condition: &Condition,
    columns: &[KeyColumn],
    binds: &mut Vec<SqlValue>,
) -> StorageResult<String> {
    // Retain the checked expression's grouping and bind order. Only the
    // physical rendering lives here; logical bounds are shared with KV.
    if let Condition::And { conditions } = condition
        && !conditions.is_empty()
    {
        return conditions
            .iter()
            .map(|condition| compile_key_bounds(engine, condition, columns, binds))
            .collect::<StorageResult<Vec<_>>>()
            .map(|parts| format!("({})", parts.join(" AND ")));
    }
    let (path, sort) = RangeSortBounds::from_condition(condition)
        .ok_or_else(|| StorageError::internal("bound key condition has an unsupported operator"))?;
    let name = path.top_level().ok_or_else(|| {
        StorageError::internal("bound key condition names a nested attribute path")
    })?;
    let column = columns
        .iter()
        .find(|column| column.logical == name)
        .ok_or_else(|| {
            StorageError::internal("bound key condition field is absent from the key schema")
        })?;
    match sort {
        RangeSortBounds::Equal(value) => {
            let value = bind_key(engine, column, value, binds)?;
            Ok(format!("\"{}\" = {value}", column.physical))
        }
        RangeSortBounds::Interval {
            lower: Bound::Included(min),
            upper: Bound::Included(max),
        } => {
            let lower = bind_key(engine, column, min, binds)?;
            let upper = bind_key(engine, column, max, binds)?;
            Ok(format!(
                "\"{}\" BETWEEN {lower} AND {upper}",
                column.physical
            ))
        }
        RangeSortBounds::Interval { lower, upper } => {
            let (value, comparison) = match (lower, upper) {
                (Bound::Included(value), Bound::Unbounded) => (value, ">="),
                (Bound::Excluded(value), Bound::Unbounded) => (value, ">"),
                (Bound::Unbounded, Bound::Included(value)) => (value, "<="),
                (Bound::Unbounded, Bound::Excluded(value)) => (value, "<"),
                _ => return Err(StorageError::internal("bound sort interval is unsupported")),
            };
            let value = bind_key(engine, column, value, binds)?;
            Ok(format!("\"{}\" {comparison} {value}", column.physical))
        }
        RangeSortBounds::Prefix(prefix) => compile_prefix(engine, column, prefix, binds),
    }
}

fn compile_prefix(
    engine: impl SqlLayout,
    column: &KeyColumn,
    prefix: &AttributeValue,
    binds: &mut Vec<SqlValue>,
) -> StorageResult<String> {
    match (column.kind, prefix) {
        (KeyAttributeType::S, AttributeValue::S(value)) => {
            let lower = bind_key(engine, column, prefix, binds)?;
            if let Some(upper) = string_prefix_upper_bound(value) {
                let high = bind_key(engine, column, &AttributeValue::S(upper), binds)?;
                Ok(format!(
                    "(\"{}\" >= {lower} AND \"{}\" < {high})",
                    column.physical, column.physical
                ))
            } else {
                Ok(format!("\"{}\" >= {lower}", column.physical))
            }
        }
        (KeyAttributeType::B, AttributeValue::B(value)) => {
            let bytes = storage_types::dynamodb_binary::decode_base64_string(value)
                .map_err(|_| StorageError::internal("bound binary key prefix is invalid"))?;
            let lower = bind_raw_bytes(engine, bytes.clone(), binds);
            let mut upper = bytes;
            while upper.last() == Some(&0xff) {
                upper.pop();
            }
            if let Some(last) = upper.pop() {
                upper.push(last + 1);
                let high = bind_raw_bytes(engine, upper, binds);
                Ok(format!(
                    "(\"{}\" >= {lower} AND \"{}\" < {high})",
                    column.physical, column.physical
                ))
            } else {
                Ok(format!("\"{}\" >= {lower}", column.physical))
            }
        }
        _ => Err(StorageError::internal(
            "bound key prefix has another key type",
        )),
    }
}

fn string_prefix_upper_bound(prefix: &str) -> Option<String> {
    for (index, character) in prefix.char_indices().rev() {
        let next = u32::from(character) + 1;
        let next = if next == 0xd800 { 0xe000 } else { next };
        if let Some(next) = char::from_u32(next) {
            let mut upper = prefix.get(..index)?.to_owned();
            upper.push(next);
            return Some(upper);
        }
    }
    None
}

fn bind_raw_bytes(
    engine: impl SqlLayout,
    bytes: Vec<u8>,
    binds: &mut Vec<SqlValue>,
) -> Cow<'static, str> {
    binds.push(SqlValue::Blob(bytes));
    engine.engine().placeholder(binds.len())
}

fn bind_key(
    engine: impl SqlLayout,
    column: &KeyColumn,
    value: &AttributeValue,
    binds: &mut Vec<SqlValue>,
) -> StorageResult<Cow<'static, str>> {
    binds.push(encode_key_value(engine, value)?);
    let placeholder = engine.engine().placeholder(binds.len());
    if engine.engine() == SqlEngine::Postgres && column.kind == KeyAttributeType::N {
        Ok(format!("CAST({placeholder} AS TEXT)::NUMERIC").into())
    } else {
        Ok(placeholder)
    }
}

pub(super) fn primary_scan_statement<P: RangeProjection>(
    engine: impl SqlLayout,
    input: &RangeStatementInput<'_, '_>,
    protection: storage_types::ReadProtection,
) -> StorageResult<SqlStatement> {
    let mut selected = input
        .columns
        .iter()
        .map(|column| {
            let physical = format!("stored.\"{}\"", column.physical);
            if column.kind == KeyAttributeType::N {
                format!("CAST({physical} AS TEXT)")
            } else {
                physical
            }
        })
        .collect::<Vec<_>>();
    selected.push(format!("stored.{}", P::EVALUATED_BYTES));
    selected.extend(
        P::COLUMNS
            .split(',')
            .map(|column| format!("stored.{}", column.trim())),
    );
    let start = input
        .page
        .start
        .as_ref()
        .map(|key| {
            crate::primary_key_layout::primary_address(
                input.table,
                &key.key_attributes(&input.table.info)?,
            )
            .map(|address| address.ordered)
        })
        .transpose()?;
    crate::ordered_index::primary_page_statement(
        engine,
        crate::ordered_index::PrimaryPage {
            table: input.table,
            start,
            forward: input.page.forward,
            items: input.page.budget.max_items,
            bytes: input.page.budget.max_evaluated_bytes,
            columns: &selected,
            protection,
        },
    )
}
