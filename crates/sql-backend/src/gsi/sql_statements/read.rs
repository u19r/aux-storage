//! SQL GSI discovery, source, and destination-state reads.

use storage_backfill::{GsiBuildTarget, GsiPageLimit};
use storage_types::{
    AttributeName, AttributeValue, BoundTableInfo, ItemKey, KeyAttributeType, KeyAttributes,
    KeySchemaElement, StorageError, StorageResult,
};

use crate::{SqlEngine, SqlLayout, SqlStatement, SqlValue, item_read::encode_key_value};

pub(in crate::gsi) fn scan_source_statement(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    after: Option<&KeyAttributes>,
    limit: GsiPageLimit,
) -> StorageResult<SqlStatement> {
    if engine.engine() == SqlEngine::Postgres {
        let mut columns = vec!["stored.item_value".to_owned()];
        columns.extend(KeySchemaElement::ordered(&table.key_schema).map(|field| {
            let name = AttributeName::new(&field.attribute_name);
            let physical = format!("stored.\"{}\"", name.sanitized());
            if table.attribute_definitions.iter().any(|definition| {
                definition.attribute_name == field.attribute_name
                    && definition.attribute_type == KeyAttributeType::N
            }) {
                format!("CAST({physical} AS TEXT)")
            } else {
                physical
            }
        }));
        let start = after
            .map(|key| {
                crate::primary_key_layout::primary_address(table, key)
                    .map(|address| address.ordered)
            })
            .transpose()?;
        return crate::ordered_index::primary_page_statement(
            engine,
            crate::ordered_index::PrimaryPage {
                table,
                start,
                forward: true,
                items: u32::from(limit),
                bytes: storage_provider::CATALOG_READ_BYTES.get() as u64,
                columns: &columns,
                protection: storage_types::ReadProtection::Conflict,
            },
        );
    }
    let columns = KeySchemaElement::ordered(&table.info.key_schema)
        .map(|element| {
            (
                element,
                AttributeName::new(&element.attribute_name)
                    .sanitized()
                    .to_owned(),
            )
        })
        .collect::<Vec<_>>();
    let (where_clause, mut binds) = scan_cursor_clause(engine, table, &columns, after)?;
    let order = columns
        .iter()
        .map(|(_, name)| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    binds.push(SqlValue::Integer(i64::from(
        u32::from(limit).saturating_add(1),
    )));
    let physical_keys = columns
        .iter()
        .map(|(element, name)| {
            let kind = table
                .attribute_definitions
                .iter()
                .find(|definition| definition.attribute_name == element.attribute_name)
                .map_or(KeyAttributeType::S, |definition| definition.attribute_type);
            if engine.engine() == SqlEngine::Postgres && kind == KeyAttributeType::N {
                format!("CAST(\"{name}\" AS TEXT)")
            } else {
                format!("\"{name}\"")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let physical = engine.item_table_name(table.history_id);
    Ok(SqlStatement::new(
        format!(
            "SELECT item_value, {physical_keys} FROM \"{physical}\" {where_clause} ORDER BY \
             {order} LIMIT {}",
            engine.engine().placeholder(binds.len()),
        ),
        binds,
    ))
}

fn scan_cursor_clause(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    columns: &[(&KeySchemaElement, String)],
    after: Option<&KeyAttributes>,
) -> StorageResult<(String, Vec<SqlValue>)> {
    let Some(after) = after else {
        return Ok((String::new(), Vec::new()));
    };
    ItemKey::from_key_schema(table.info.table_name.clone(), &table.info.key_schema, after)?;
    let mut binds = Vec::with_capacity(columns.len());
    let mut right = Vec::with_capacity(columns.len());
    for (element, _) in columns {
        let value = after
            .get(&element.attribute_name)
            .ok_or_else(|| StorageError::internal("GSI scan cursor is missing a key"))?;
        binds.push(encode_key_value(engine, value)?);
        let mut placeholder = engine.engine().placeholder(binds.len());
        let numeric = table.info.attribute_definitions.iter().any(|definition| {
            definition.attribute_name == element.attribute_name
                && definition.attribute_type == KeyAttributeType::N
        });
        if engine.engine() == SqlEngine::Postgres
            && numeric
            && matches!(value, AttributeValue::N(_))
        {
            placeholder = format!("CAST({placeholder} AS TEXT)::NUMERIC").into();
        }
        right.push(placeholder);
    }
    let left = columns
        .iter()
        .map(|(_, name)| format!("\"{name}\""))
        .collect::<Vec<_>>()
        .join(", ");
    Ok((format!("WHERE ({left}) > ({})", right.join(", ")), binds))
}

pub(in crate::gsi) fn candidate_statement(
    engine: impl SqlLayout,
    after: Option<&GsiBuildTarget>,
) -> SqlStatement {
    let mut sql = crate::sql_template::sql_template!(
        engine,
        "SELECT table_id, table_name, index_name, incarnation, phase, state FROM "
            ["sys_gsi_builds"],
        " WHERE phase IN ('filling', 'building', 'scanning', 'catching-up')"
    )
    .into_owned();
    let mut values = Vec::new();
    if let Some(after) = after {
        sql.push_str(&format!(
            " AND (table_name, index_name) > ({}, {})",
            engine.engine().placeholder(1),
            engine.engine().placeholder(2),
        ));
        values.push(SqlValue::Text(after.table_name.to_string()));
        values.push(SqlValue::Text(after.index_name.to_string()));
    }
    sql.push_str(" ORDER BY table_name, index_name LIMIT 1");
    SqlStatement::new(sql, values)
}

pub(in crate::gsi) fn candidate_binding_statement(
    engine: impl SqlLayout,
    target: &GsiBuildTarget,
) -> SqlStatement {
    SqlStatement::new(
        crate::sql_template::sql_template!(engine,
            "SELECT table_id, table_name, index_name, incarnation, phase, state FROM " ["sys_gsi_builds"],
            " WHERE table_id = " {1}, " AND index_name = " {2},
        ),
        vec![
            SqlValue::Blob(target.history_id.as_ref().to_vec()),
            SqlValue::Text(target.index_name.to_string()),
        ],
    )
}
