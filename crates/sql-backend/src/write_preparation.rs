//! SQL new-image lowering before writer admission.

use std::borrow::Cow;

use storage_provider::{BoundPutItem, LiveItemMetadata, PreparedImages, UpsertImage};
use storage_types::{
    AttributeName, AttributeValue, BoundTableInfo, KeyAttributeType, KeyAttributes,
    KeySchemaElement, PlannedKeyColumn, StorageError, StorageResult, planned_key_columns,
    try_vec_with_capacity,
};

use crate::{
    SqlEngine, SqlLayout, SqlValue,
    item_read::encode_key_value,
    write_batch::{DeleteShape, PreparedDeleteRow, PreparedUpsertRow, UpsertShape},
};

#[derive(Default)]
pub struct SqlPreparedWrites {
    pub(crate) primary: PreparedImages<PreparedPrimaryWrite>,
}

impl SqlPreparedWrites {
    pub(crate) fn try_new(engine: impl SqlLayout, items: &[&BoundPutItem]) -> StorageResult<Self> {
        let mut primary = PreparedImages::try_with_capacity(items.len())?;
        for item in items {
            primary.push(item, PreparedPrimaryWrite::try_new(engine, (*item).into())?);
        }
        Ok(Self { primary })
    }
}

pub(crate) struct PreparedPrimaryWrite {
    relation: String,
    shape: UpsertShape,
    binds: Vec<SqlValue>,
    metadata_bind: usize,
    image: Vec<u8>,
}

impl PreparedPrimaryWrite {
    pub(crate) fn try_new(engine: impl SqlLayout, item: UpsertImage<'_>) -> StorageResult<Self> {
        let image = item.encode_record()?;
        let (relation, shape, binds, metadata_bind) = encode_primary_upsert(engine, item)?;
        Ok(Self {
            relation,
            shape,
            binds,
            metadata_bind,
            image,
        })
    }

    pub(crate) fn prepare(
        self,
        effects: &LiveItemMetadata<'_>,
    ) -> StorageResult<PreparedUpsertRow> {
        let image = self.image;
        let mut binds = self.binds;
        binds[self.metadata_bind + 4] = SqlValue::Blob(image);
        binds[self.metadata_bind] = SqlValue::try_from(crate::row_view::SqlValueRef::Blob(
            effects.provenance().as_bytes(),
        ))?;
        binds[self.metadata_bind + 1] = effects
            .ttl_epoch()
            .map_or(SqlValue::Null, SqlValue::Integer);
        binds[self.metadata_bind + 2] = effects
            .ttl_key()
            .map(|key| key.encode_ordered_bytes().map(SqlValue::Blob))
            .transpose()?
            .unwrap_or(SqlValue::Null);
        Ok(PreparedUpsertRow {
            relation: self.relation,
            shape: self.shape,
            binds,
        })
    }
}

/// The upsert lists the table key, the key column of each GSI that writers
/// maintain (from the new image; NULL for a sparse item), and the payload.
/// No GSI relation, revision guard, or tombstone is written.
fn encode_primary_upsert(
    engine: impl SqlLayout,
    item: storage_provider::UpsertImage<'_>,
) -> StorageResult<(String, UpsertShape, Vec<SqlValue>, usize)> {
    let table = &item.table.info;
    let mut columns = planned_key_columns(
        &table.key_schema,
        std::iter::empty(),
        &table.attribute_definitions,
    )
    .into_iter()
    .map(|column| {
        let name = crate::statement::SqlText::render(format_args!(
            "{}",
            AttributeName::new(&column.attribute_name).sanitized()
        ))?;
        Ok((name, column))
    })
    .collect::<StorageResult<Vec<_>>>()?;
    for column in crate::item_schema::projecting_key_columns(&item.table.binding) {
        columns.push((
            crate::item_schema::key_column_identifier(column),
            PlannedKeyColumn {
                attribute_name: column.attribute.clone(),
                attribute_type: column.kind,
            },
        ));
    }
    let field_count = columns
        .len()
        .checked_add(item.declaration.names().len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut fields = storage_types::try_vec_with_capacity(field_count)?;
    fields.extend(
        columns
            .iter()
            .map(|(_, column)| column.attribute_name.as_str())
            .chain(item.declaration.names().iter().map(String::as_str)),
    );
    let count = columns
        .len()
        .checked_add(5)
        .and_then(|count| count.checked_add(table.max_indexers.as_usize()))
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut row = InsertRow::try_new(engine, count)?;
    let attributes = item.new_item.project_attributes(&fields)?;
    if engine.engine() == SqlEngine::Postgres {
        let address = crate::primary_key_layout::primary_address(item.table, item.key)?;
        row.push(
            crate::primary_key_layout::PRIMARY_KEY_COLUMN.into(),
            None,
            SqlValue::Blob(address.identity),
        );
        row.push(
            crate::primary_key_layout::PARTITION_KEY_COLUMN.into(),
            None,
            SqlValue::Blob(address.partition),
        );
    }
    row.append_item_keys(&item, columns, &attributes)?;
    let metadata_bind = row.binds.len();
    for column in [
        "__aux_provenance",
        "__aux_ttl_epoch",
        crate::item_schema::TTL_KEY_COLUMN,
    ] {
        row.push(column.into(), None, SqlValue::Null);
    }
    row.append_item_payload(&item, &attributes)?;
    let physical = engine.item_table_name(item.table.history_id);
    let (relation, shape, binds) = row.finish(physical, &table.key_schema)?;
    Ok((relation, shape, binds, metadata_bind))
}

pub(crate) fn encode_primary_delete(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<PreparedDeleteRow> {
    let key_elements = KeySchemaElement::ordered(&table.info.key_schema).collect::<Vec<_>>();
    let capacity = key_elements
        .len()
        .checked_add(usize::from(engine.engine() == SqlEngine::Postgres))
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut columns = try_vec_with_capacity(capacity)?;
    let mut numeric_columns = try_vec_with_capacity(capacity)?;
    let mut binds = try_vec_with_capacity(capacity)?;
    if engine.engine() == SqlEngine::Postgres {
        columns.push(crate::primary_key_layout::PRIMARY_KEY_COLUMN.into());
        numeric_columns.push(false);
        binds.push(SqlValue::Blob(
            crate::primary_key_layout::primary_address(table, key)?.identity,
        ));
    }
    for element in key_elements {
        let column = AttributeName::new(&element.attribute_name);
        columns.push(column.sanitized().to_owned());
        let key_type = table
            .info
            .attribute_definitions
            .iter()
            .find(|definition| definition.attribute_name == element.attribute_name)
            .map_or(KeyAttributeType::S, |definition| definition.attribute_type);
        numeric_columns
            .push(engine.engine() == SqlEngine::Postgres && key_type == KeyAttributeType::N);
        let value = key
            .get(&element.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        binds.push(encode_key_value(engine, value)?);
    }
    Ok(PreparedDeleteRow {
        relation: engine.item_table_name(table.history_id),
        shape: DeleteShape::try_new(columns, numeric_columns)?,
        binds,
    })
}

struct InsertRow<L: SqlLayout> {
    engine: L,
    columns: Vec<Cow<'static, str>>,
    numeric_columns: Vec<bool>,
    binds: Vec<SqlValue>,
}

impl<L: SqlLayout> InsertRow<L> {
    fn try_new(engine: L, count: usize) -> StorageResult<Self> {
        Ok(Self {
            engine,
            columns: try_vec_with_capacity(count)?,
            numeric_columns: try_vec_with_capacity(count)?,
            binds: try_vec_with_capacity(count)?,
        })
    }

    fn append_item_keys(
        &mut self,
        item: &storage_provider::UpsertImage<'_>,
        columns: Vec<(String, PlannedKeyColumn)>,
        attributes: &storage_types::AttributeMap,
    ) -> StorageResult<()> {
        for (name, column) in columns {
            let value = item.key_column_value(&column, attributes);
            let bind = value
                .map(|value| encode_key_value(self.engine, value))
                .transpose()?
                .unwrap_or(SqlValue::Null);
            self.push(name.into(), Some(column.attribute_type), bind);
        }
        Ok(())
    }

    fn append_item_payload(
        &mut self,
        item: &storage_provider::UpsertImage<'_>,
        attributes: &storage_types::AttributeMap,
    ) -> StorageResult<()> {
        let table = &item.table.info;
        self.push(
            "__aux_evaluated_bytes".into(),
            None,
            SqlValue::Integer(i64::from(item.item_size)),
        );
        self.push("item_value".into(), None, SqlValue::Null);
        for ordinal in 0..table.max_indexers.as_usize() {
            let value = match item
                .declaration
                .names()
                .get(ordinal)
                .and_then(|name| attributes.get(name))
            {
                Some(AttributeValue::S(value)) => {
                    SqlValue::try_from(crate::row_view::SqlValueRef::Text(value))?
                }
                None => SqlValue::Null,
                _ => {
                    return Err(StorageError::internal(
                        "accepted SQL item has invalid indexer",
                    ));
                }
            };
            self.push(
                crate::statement::SqlText::render(format_args!("__aux_indexer_{ordinal}"))?.into(),
                None,
                value,
            );
        }
        Ok(())
    }

    fn push(
        &mut self,
        name: Cow<'static, str>,
        key_type: Option<KeyAttributeType>,
        value: SqlValue,
    ) {
        self.columns.push(name);
        self.numeric_columns.push(
            self.engine.engine() == SqlEngine::Postgres && key_type == Some(KeyAttributeType::N),
        );
        self.binds.push(value);
    }

    fn finish(
        self,
        physical: String,
        key_schema: &[KeySchemaElement],
    ) -> StorageResult<(String, UpsertShape, Vec<SqlValue>)> {
        let mut conflict_columns = KeySchemaElement::ordered(key_schema)
            .map(|key| {
                AttributeName::new(&key.attribute_name)
                    .sanitized()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        if self.engine.engine() == SqlEngine::Postgres {
            conflict_columns = vec![crate::primary_key_layout::PRIMARY_KEY_COLUMN.into()];
        }
        let mut shape = UpsertShape::try_new(self.columns, self.numeric_columns, conflict_columns)?;
        if self.engine.engine() == SqlEngine::Postgres {
            shape = shape.with_identity_columns(
                KeySchemaElement::ordered(key_schema)
                    .map(|field| {
                        AttributeName::new(&field.attribute_name)
                            .sanitized()
                            .to_owned()
                    })
                    .collect(),
            );
        }
        Ok((physical, shape, self.binds))
    }
}
