//! Ordinal-tagged key rows delegate physical equality to the native engine.

use storage_provider::ItemWriteObservationRead;
use storage_types::{
    AttributeName, BoundTableInfo, KeyAttributeType, KeySchemaElement, StorageError, StorageResult,
};

use crate::{
    SqlEngine, SqlLayout, SqlStatement, SqlValue,
    item_read::encode_key_value,
    statement::{ReadKeyCast, SqlText},
};

pub(super) fn live_observation_statement(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    reads: &[ItemWriteObservationRead<'_>],
    read_indices: &[usize],
) -> StorageResult<SqlStatement> {
    let mut columns = KeySchemaElement::ordered(&table.key_schema)
        .map(|element| {
            let kind = table
                .attribute_definitions
                .iter()
                .find(|definition| definition.attribute_name == element.attribute_name)
                .map_or(KeyAttributeType::S, |definition| definition.attribute_type);
            (
                AttributeName::new(&element.attribute_name)
                    .sanitized()
                    .to_owned(),
                kind,
            )
        })
        .collect::<Vec<_>>();
    let postgres = engine.engine() == SqlEngine::Postgres;
    if postgres {
        columns.insert(
            0,
            (
                crate::primary_key_layout::PRIMARY_KEY_COLUMN.into(),
                KeyAttributeType::B,
            ),
        );
    }
    let mut sql = SqlText::default();
    sql.append(format_args!("WITH requested(__aux_ordinal"))?;
    for position in 0..columns.len() {
        sql.append(format_args!(", key{position}"))?;
    }

    // VALUES preserves ordinals without comparing key spellings or using
    // Turso's depth-limited OR expressions.
    let capacity = read_indices
        .len()
        .checked_mul(columns.len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut binds = storage_types::try_vec_with_capacity(capacity)?;
    let prepared_columns = &columns;
    let rows = read_indices.iter().map(|index| {
        let key = reads[*index].target().1;
        let identity = postgres.then(|| {
            crate::primary_key_layout::primary_address(table, key)
                .map(|address| (SqlValue::Blob(address.identity), ReadKeyCast::Blob))
        });
        identity.into_iter().chain(
            KeySchemaElement::ordered(&table.key_schema)
                .zip(prepared_columns.iter().skip(usize::from(postgres)))
                .map(move |(element, (_, kind))| {
                    let value = key
                        .get(&element.attribute_name)
                        .ok_or_else(StorageError::invalid_or_missing_key)?;
                    let cast = match kind {
                        KeyAttributeType::N => ReadKeyCast::Numeric,
                        KeyAttributeType::B => ReadKeyCast::Blob,
                        KeyAttributeType::S if postgres => ReadKeyCast::Blob,
                        KeyAttributeType::S => ReadKeyCast::Plain,
                    };
                    Ok((encode_key_value(engine, value)?, cast))
                }),
        )
    });
    sql.append_ordinal_keys(engine.engine(), &mut binds, rows)?;
    let relation = engine.item_table_name(table.history_id);
    sql.append(format_args!(
        " SELECT requested.__aux_ordinal, stored.item_value, stored.__aux_provenance, \
         stored.__aux_ttl_epoch FROM requested JOIN \"{relation}\" AS stored ON "
    ))?;
    for (position, (name, _)) in columns.iter().enumerate() {
        let and = if position == 0 { "" } else { " AND " };
        sql.append(format_args!(
            "{and}stored.\"{name}\" = requested.key{position}"
        ))?;
    }
    Ok(SqlStatement::new(sql.finish()?, binds))
}
