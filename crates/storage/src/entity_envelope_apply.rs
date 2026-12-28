//! The storage-owned envelope that writes add at the `DatabaseManager`
//! boundary:
//! - `u_at`, the last write time, on single-table puts and non-empty updates;
//! - `_fv`, the entity format version, on library updates keyed by `pk`/`sk`
//!   (entity puts already encode it);
//! - `_tn`, the table stamp, on every single-table put and on every
//!   single-table update keyed by `pk`/`sk`, so reads can prove which table an
//!   item belongs to (`storage_types::table_stamp`).
//!
//! The stamps are deterministic for a given table and format version, so a
//! replayed job effect writes the same item. Each put is rewritten at most
//! once and each update expression is rebuilt at most once.
use storage_types::{
    AttributeMap, AttributeValue, KeyAttributes, StorageError, StorageResult, TableName,
    TimestampMillis, VecMap, WireItem,
    single_table_entity::{
        CREATED_AT_ALIAS_ATTR, CREATED_AT_ATTR, ENTITY_FORMAT_VERSION_ATTR,
        ENTITY_FORMAT_VERSION_NUMBER, EXPIRES_AT_ALIAS_ATTR, EXPIRES_AT_ATTR, TABLE_STAMP_ATTR,
        UPDATED_AT_ALIAS_ATTR, UPDATED_AT_ATTR,
    },
    table_stamp,
};

use crate::constants::{
    FORMAT_VERSION_NAME_PLACEHOLDER_BASE, FORMAT_VERSION_VALUE_PLACEHOLDER_BASE,
    TABLE_STAMP_NAME_PLACEHOLDER_BASE, TABLE_STAMP_VALUE_PLACEHOLDER_BASE,
    UPDATED_AT_NAME_PLACEHOLDER_BASE, UPDATED_AT_VALUE_PLACEHOLDER_BASE,
};

/// What a put gains: the table stamp in single-table mode, and `u_at` when the
/// item has no update time yet.
#[derive(Clone, Copy)]
pub(crate) struct PutEnvelope<'a> {
    pub table: Option<&'a TableName>,
    pub updated_at_ms: Option<i64>,
}

/// What an update gains.
#[derive(Clone, Copy)]
pub(crate) struct UpdateEnvelope {
    /// Library entries record the entity format version; wire entries do not.
    pub format_version: bool,
    /// Single-table mode stamps the update's own table.
    pub table_stamp: bool,
    pub updated_at_ms: Option<i64>,
}

/// The mutable expression parts of one update request.
pub(crate) struct UpdateTarget<'a> {
    pub table: &'a TableName,
    pub key: &'a KeyAttributes,
    pub expression: &'a mut String,
    pub names: &'a mut Option<VecMap<String, String>>,
    pub values: &'a mut Option<AttributeMap>,
}

pub(crate) fn current_updated_at_ms() -> i64 {
    TimestampMillis::now().timestamp_millis()
}

/// Stamps a put and returns the bytes it appended, if any. A put already
/// carrying this table's stamp keeps it; one carrying another table's
/// stamp is a caller fault and fails.
pub(crate) fn stamp_put(
    item: &mut WireItem,
    envelope: PutEnvelope<'_>,
) -> StorageResult<Option<Vec<u8>>> {
    let [
        updated_at,
        updated_at_alias,
        created_at,
        created_at_alias,
        stamp,
    ] = item
        .select_attribute_values(&[
            UPDATED_AT_ATTR,
            UPDATED_AT_ALIAS_ATTR,
            CREATED_AT_ATTR,
            CREATED_AT_ALIAS_ATTR,
            TABLE_STAMP_ATTR,
        ])?
        .try_into()
        .map_err(|_| StorageError::internal("put envelope selection is incomplete"))?;
    let mut additions = AttributeMap::new();
    if let Some(table) = envelope.table {
        match stamp {
            None => additions.insert(TABLE_STAMP_ATTR, table_stamp::stamp_value(table)),
            Some(value) if table_stamp::is_stamp_of(table, &value) => {}
            Some(_) => {
                return Err(StorageError::internal(
                    "put item carries another table's stamp",
                ));
            }
        }
    }
    if let Some(now_ms) = envelope.updated_at_ms
        && updated_at.is_none()
        && updated_at_alias.is_none()
    {
        let created_ms = created_at
            .or(created_at_alias)
            .and_then(|value| match value {
                AttributeValue::N(number) => number.parse::<i64>().ok(),
                _ => None,
            });
        additions.insert(
            UPDATED_AT_ALIAS_ATTR,
            AttributeValue::N(now_ms.max(created_ms.unwrap_or(now_ms)).to_string()),
        );
    }
    if additions.is_empty() {
        return Ok(None);
    }
    item.append_absent_attributes(&additions).map(Some)
}

/// Adds the envelope assignments to one update in a single expression rebuild.
/// An update that names `_tn` itself is a caller fault and fails.
pub(crate) fn apply_update_envelope(
    target: UpdateTarget<'_>,
    envelope: UpdateEnvelope,
) -> StorageResult<()> {
    let UpdateTarget {
        table,
        key,
        expression,
        names,
        values,
    } = target;
    let is_entity_key = key.contains_key("pk") && key.contains_key("sk");
    let has_caller_expression = !expression.trim().is_empty();
    let mut assignments = Vec::new();
    if envelope.format_version
        && is_entity_key
        && has_caller_expression
        && !sets_attribute(expression, names.as_ref(), |name| {
            name == ENTITY_FORMAT_VERSION_ATTR
        })?
    {
        assignments.push(if_not_exists_assignment(
            names,
            values,
            Placeholder {
                name_base: FORMAT_VERSION_NAME_PLACEHOLDER_BASE,
                value_base: FORMAT_VERSION_VALUE_PLACEHOLDER_BASE,
                attribute: ENTITY_FORMAT_VERSION_ATTR,
                value: AttributeValue::N(ENTITY_FORMAT_VERSION_NUMBER.to_string()),
            },
        ));
    }
    if let Some(updated_at_ms) = envelope.updated_at_ms
        && has_caller_expression
    {
        normalize_timestamp_attribute_names_in_update_expression(expression, names);
        if !sets_attribute(expression, names.as_ref(), is_updated_at_attribute_name)? {
            let (name, value) = reserve_placeholders(
                names,
                values,
                Placeholder {
                    name_base: UPDATED_AT_NAME_PLACEHOLDER_BASE,
                    value_base: UPDATED_AT_VALUE_PLACEHOLDER_BASE,
                    attribute: UPDATED_AT_ALIAS_ATTR,
                    value: AttributeValue::N(updated_at_ms.to_string()),
                },
            );
            assignments.push(format!("{name} = {value}"));
        }
    }
    if envelope.table_stamp && is_entity_key {
        if names_attribute(expression, names.as_ref(), TABLE_STAMP_ATTR) {
            return Err(StorageError::internal(
                "update expression names the storage table stamp",
            ));
        }
        assignments.push(if_not_exists_assignment(
            names,
            values,
            Placeholder {
                name_base: TABLE_STAMP_NAME_PLACEHOLDER_BASE,
                value_base: TABLE_STAMP_VALUE_PLACEHOLDER_BASE,
                attribute: TABLE_STAMP_ATTR,
                value: table_stamp::stamp_value(table),
            },
        ));
    }
    if !assignments.is_empty() {
        *expression = append_update_set_assignment(expression, &assignments.join(", "));
    }
    Ok(())
}

/// Whether any top-level path of `expression` (an update or projection
/// expression) names `attribute`, directly or through a name placeholder.
pub(crate) fn names_attribute(
    expression: &str,
    names: Option<&VecMap<String, String>>,
    attribute: &str,
) -> bool {
    expression
        .split(|ch: char| ch.is_whitespace() || matches!(ch, ',' | '(' | ')' | '=' | '+' | '-'))
        .filter_map(|path| path.split(['.', '[']).next())
        .any(|segment| {
            if segment.starts_with('#') {
                names
                    .and_then(|names| names.get(segment))
                    .is_some_and(|name| name == attribute)
            } else {
                segment == attribute
            }
        })
}

struct Placeholder {
    name_base: &'static str,
    value_base: &'static str,
    attribute: &'static str,
    value: AttributeValue,
}

fn if_not_exists_assignment(
    names: &mut Option<VecMap<String, String>>,
    values: &mut Option<AttributeMap>,
    placeholder: Placeholder,
) -> String {
    let (name, value) = reserve_placeholders(names, values, placeholder);
    format!("{name} = if_not_exists({name}, {value})")
}

fn reserve_placeholders(
    names: &mut Option<VecMap<String, String>>,
    values: &mut Option<AttributeMap>,
    placeholder: Placeholder,
) -> (String, String) {
    let names = names.get_or_insert_with(VecMap::new);
    let values = values.get_or_insert_with(AttributeMap::new);
    let name = reserve_placeholder(placeholder.name_base, |candidate| {
        names.contains_key(candidate)
    });
    let value = reserve_placeholder(placeholder.value_base, |candidate| {
        values.contains_key(candidate)
    });
    names.insert(name.clone(), placeholder.attribute.to_string());
    values.insert(value.clone(), placeholder.value);
    (name, value)
}

fn append_update_set_assignment(update_expression: &str, assignment: &str) -> String {
    if let Some((set_start, set_end)) = update_set_section_bounds(update_expression) {
        let set_keyword_start = set_start.saturating_sub(4);
        let prefix = update_expression
            .get(..set_keyword_start)
            .map(str::trim)
            .unwrap_or_default();
        let existing_set = update_expression
            .get(set_start..set_end)
            .map(str::trim)
            .unwrap_or_default();
        let merged_set = if existing_set.is_empty() {
            assignment.to_string()
        } else {
            format!("{existing_set}, {assignment}")
        };
        let tail = update_expression
            .get(set_end..)
            .map(str::trim)
            .unwrap_or_default();
        let mut rebuilt = String::new();
        if !prefix.is_empty() {
            rebuilt.push_str(prefix);
            rebuilt.push(' ');
        }
        rebuilt.push_str("SET ");
        rebuilt.push_str(&merged_set);
        if !tail.is_empty() {
            rebuilt.push(' ');
            rebuilt.push_str(tail);
        }
        return rebuilt;
    }

    let trimmed = update_expression.trim();
    if trimmed.is_empty() {
        return format!("SET {assignment}");
    }
    format!("SET {assignment} {trimmed}")
}

fn update_set_section_bounds(update_expression: &str) -> Option<(usize, usize)> {
    let upper = update_expression.to_ascii_uppercase();
    let set_pos = upper.find("SET ")?;
    let set_start = set_pos + 4;
    let upper_tail = upper.get(set_start..)?;
    let mut set_end = update_expression.len();
    for marker in [" REMOVE ", " ADD ", " DELETE "] {
        if let Some(marker_pos) = upper_tail.find(marker) {
            set_end = set_end.min(set_start + marker_pos);
        }
    }
    Some((set_start, set_end))
}

/// Whether the `SET` section assigns a top-level attribute accepted by
/// `matches`.
fn sets_attribute(
    update_expression: &str,
    expression_attribute_names: Option<&VecMap<String, String>>,
    matches: impl Fn(&str) -> bool,
) -> StorageResult<bool> {
    let Some((set_start, set_end)) = update_set_section_bounds(update_expression) else {
        return Ok(false);
    };
    let Some(set_section) = update_expression.get(set_start..set_end) else {
        return Ok(false);
    };
    for assignment in set_section
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        let Some((lhs, _)) = assignment.split_once('=') else {
            continue;
        };
        let attribute_name = resolve_update_attribute_name(lhs.trim(), expression_attribute_names)?;
        if matches(attribute_name.as_str()) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn normalize_timestamp_attribute_names_in_update_expression(
    update_expression: &mut String,
    expression_attribute_names: &mut Option<VecMap<String, String>>,
) {
    let Some((set_start, set_end)) = update_set_section_bounds(update_expression) else {
        return;
    };
    let Some(set_section) = update_expression.get(set_start..set_end) else {
        return;
    };

    if let Some(names) = expression_attribute_names.as_mut() {
        for (lhs, _) in set_section
            .split(',')
            .filter_map(|assignment| assignment.split_once('='))
        {
            if let Some(name) = names.get_mut(lhs.trim())
                && let Some(alias) = timestamp_attribute_alias(name.as_str())
            {
                *name = alias.to_string();
            }
        }
    }

    let needs_expression_rebuild = set_section
        .split(',')
        .map(str::trim)
        .filter(|assignment| !assignment.is_empty())
        .any(|assignment| {
            assignment
                .split_once('=')
                .is_some_and(|(lhs, _)| timestamp_attribute_alias(lhs.trim()).is_some())
        });
    if !needs_expression_rebuild {
        return;
    }

    let normalized_set = set_section
        .split(',')
        .map(str::trim)
        .filter(|assignment| !assignment.is_empty())
        .map(normalize_set_assignment_timestamp_aliases)
        .collect::<Vec<_>>()
        .join(", ");

    update_expression.replace_range(set_start..set_end, &normalized_set);
}

fn normalize_set_assignment_timestamp_aliases(assignment: &str) -> String {
    let Some((lhs, rhs)) = assignment.split_once('=') else {
        return assignment.to_string();
    };
    let lhs = lhs.trim();
    let rhs = rhs.trim();
    let normalized_lhs = timestamp_attribute_alias(lhs).unwrap_or(lhs);
    format!("{normalized_lhs} = {rhs}")
}

fn timestamp_attribute_alias(name: &str) -> Option<&'static str> {
    match name {
        CREATED_AT_ATTR => Some(CREATED_AT_ALIAS_ATTR),
        UPDATED_AT_ATTR => Some(UPDATED_AT_ALIAS_ATTR),
        EXPIRES_AT_ATTR => Some(EXPIRES_AT_ALIAS_ATTR),
        _ => None,
    }
}

fn is_updated_at_attribute_name(name: &str) -> bool {
    name == UPDATED_AT_ATTR || name == UPDATED_AT_ALIAS_ATTR
}

pub(crate) fn resolve_update_attribute_name(
    token: &str,
    expression_attribute_names: Option<&VecMap<String, String>>,
) -> StorageResult<String> {
    if !token.contains('#') {
        return Ok(token.to_string());
    }
    let names = expression_attribute_names.ok_or_else(|| {
        StorageError::validation(
            "update expression uses attribute name placeholders but expression_attribute_names \
             was missing",
        )
    })?;

    let mut resolved = String::with_capacity(token.len());
    let mut chars = token.char_indices().peekable();
    while let Some((start, ch)) = chars.next() {
        if ch != '#' {
            resolved.push(ch);
            continue;
        }

        let mut end = token.len();
        while let Some((index, next)) = chars.peek().copied() {
            if matches!(next, '.' | '[') {
                end = index;
                break;
            }
            chars.next();
        }
        let Some(placeholder) = token.get(start..end) else {
            return Err(StorageError::validation("Invalid update document path"));
        };
        let attribute_name = names.get(placeholder).ok_or_else(|| {
            StorageError::validation(format!(
                "update expression placeholder '{placeholder}' was not found in \
                 expression_attribute_names"
            ))
        })?;
        resolved.push_str(attribute_name);
    }
    Ok(resolved)
}

fn reserve_placeholder(base: &str, mut exists: impl FnMut(&str) -> bool) -> String {
    if !exists(base) {
        return base.to_string();
    }
    let mut suffix = 1usize;
    loop {
        let candidate = format!("{base}_{suffix}");
        if !exists(&candidate) {
            return candidate;
        }
        suffix = suffix.saturating_add(1);
    }
}
