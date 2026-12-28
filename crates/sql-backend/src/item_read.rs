//! Primary item point reads over the one persisted SQL row layout.

use std::fmt::Write as _;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use storage_provider::{
    BoundRangeReadPage, BoundRangeReadPlan, CATALOG_READ_BYTES, ItemReadAttempt, RangeReadItem,
    RangeReadPage,
};
use storage_types::{
    AttributeName, AttributeValue, BoundTableInfo, Exact, KeyAttributeType, KeyAttributes,
    KeySchemaElement, MaterializedItemRecord, PageByteBudget, StorageError, StorageResult,
    WireItem, try_vec_with_capacity,
};

use crate::{
    ColumnIndex, ReadProtection, SqlAttempt, SqlEngine, SqlLayout, SqlQueryPage, SqlStatement,
    SqlValue, catalog::SqlCatalogAttempt, range_read::PublicImage,
};

impl<A: SqlAttempt, L: SqlLayout> ItemReadAttempt for SqlCatalogAttempt<'_, A, L> {
    fn has_immediate_gsi_consistency(&self) -> bool {
        #[cfg(feature = "test-support")]
        {
            !self.is_index_publication_delayed && !self.has_pending_index_publication
        }
        #[cfg(not(feature = "test-support"))]
        {
            true
        }
    }

    async fn finish_primary_read(
        &mut self,
        batch: storage_provider::PrimaryReadBatch<'_>,
    ) -> StorageResult<storage_provider::ReadObservationResult<Exact<Option<WireItem>>>> {
        // Only PostgreSQL currently supports combined authority and item
        // settlement. Other SQL engines keep their existing snapshot and
        // settlement behavior.
        if self.engine.engine() != SqlEngine::Postgres {
            return storage_provider::finish_primary_read_default(self, batch).await;
        }
        batch.check_pairs()?;
        if batch.tables.len() != 1 || batch.reads.len() != 1 {
            return finish_primary_batch(self, batch).await;
        }
        let candidate = &batch.tables[0];
        let (table, key) = batch.reads[0];
        let statement = combined_point_statement(self.engine, candidate.stamp, table, key)?;
        let result = self
            .attempt
            .finish_read_batch(statement, Vec::new(), CATALOG_READ_BYTES)
            .await?;
        let mut stamps = None;
        let mut item = Ok(None);
        if let Some(page) = result.observation
            && let Some(row) = page.optional_row("terminal SQL Get returned multiple rows")?
        {
            let stamp = decode_nullable_stamp(&row)?;
            stamps = Some(Exact::try_new(1, vec![stamp])?);
            if stamp == Some(candidate.stamp) {
                item = (|| {
                    let value = row.value(ColumnIndex::new(2))?;
                    let value = (!matches!(value, SqlValue::Null)).then_some(value);
                    let item = decode_item_images(
                        self,
                        [(candidate.table, value)],
                        storage_types::MaterializedItemRecord::encoded_length_bound(),
                    )?
                    .pop()
                    .flatten()
                    .map(|stored| stored.item);
                    if let Some(item) = &item {
                        item.require_physical_keys(
                            batch.reads[0].1,
                            "SQL primary content differs from physical key",
                        )?;
                    }
                    Ok(item)
                })();
            }
        }
        let items = match result.reads {
            Ok(_) => {
                // `finish_read_batch` proved the empty statement list's
                // result count; only the observation can be absent.
                if stamps.is_none() {
                    return Err(StorageError::internal(
                        "terminal SQL Get returned no catalog observation",
                    ));
                }
                item.and_then(|item| Exact::try_new(1, vec![item]))
            }
            Err(failure) => {
                if failure.statement_index != 0 {
                    return Err(StorageError::internal(
                        "terminal SQL Get failure position differs",
                    ));
                }
                Err(failure.error)
            }
        };
        Ok(storage_provider::ReadObservationResult {
            catalog_version: None,
            stamps,
            result: items,
        })
    }

    async fn read_primary_item(
        &mut self,
        table: &BoundTableInfo,
        key: &KeyAttributes,
    ) -> StorageResult<Option<WireItem>> {
        self.read_primary_pairs(&[(table, key)])
            .await?
            .into_single()
            .ok_or_else(|| StorageError::internal("Missing primary point-read result"))
    }

    async fn read_primary_pairs(
        &mut self,
        reads: &[(&BoundTableInfo, &KeyAttributes)],
    ) -> StorageResult<Exact<Option<WireItem>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let rows = load_primary_rows(catalog, reads).await?;
            decode_primary_rows(catalog, reads, rows, Some)
        })
    }

    async fn read_range_observation(
        &mut self,
        candidate: storage_provider::TableReadCandidate<'_>,
        range: Option<(&BoundRangeReadPlan<'_>, &BoundRangeReadPage<'_>)>,
    ) -> StorageResult<storage_provider::ReadObservationResult<Option<RangeReadPage<RangeReadItem>>>>
    {
        if self.engine.engine() != crate::SqlEngine::Postgres {
            return storage_provider::read_range_observation_default(self, candidate, range).await;
        }
        infrastructure_provider::with_physical_record_attempt!(
            self,
            catalog,
            await catalog.read_combined_range(candidate, range)
        )
    }

    async fn read_statistics_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> StorageResult<storage_provider::table_statistics::StatisticsPage> {
        let mut operation =
            infrastructure_provider::physical_attempt::PhysicalRecordOperation::new(self);
        let result = operation.as_mut().statistics_page(table, bound, page).await;
        operation.complete(result)
    }

    async fn find_index_partitions(
        &mut self,
        table: &BoundTableInfo,
        index: &storage_types::GlobalSecondaryIndex,
        partitions: &[String],
        upper: Option<&str>,
    ) -> StorageResult<Option<u64>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let Some(statement) = crate::ordered_index::partition_probe_statement(
                catalog.engine,
                table,
                &index.index_name,
                partitions,
                upper,
            )?
            else {
                return Ok(None);
            };
            let row = catalog
                .attempt
                .query(statement, ReadProtection::Snapshot, CATALOG_READ_BYTES)
                .await?
                .optional_row("SQL index probe returned multiple rows")?
                .ok_or_else(|| StorageError::internal("SQL index probe returned no mask"))?;
            let SqlValue::Integer(mask) = row.value(ColumnIndex::new(0))? else {
                return Err(StorageError::internal("invalid SQL index probe mask"));
            };
            Ok(Some(mask.cast_unsigned()))
        })
    }

    async fn read_range_page(
        &mut self,
        table: &BoundTableInfo,
        bound: &BoundRangeReadPlan<'_>,
        page: &BoundRangeReadPage<'_>,
    ) -> StorageResult<RangeReadPage<RangeReadItem>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog
                .read_projected_range::<PublicImage>(table, bound, page, None)
                .await
        })
    }
}

async fn finish_primary_batch<A: SqlAttempt, L: SqlLayout>(
    catalog: &mut SqlCatalogAttempt<'_, A, L>,
    batch: storage_provider::PrimaryReadBatch<'_>,
) -> StorageResult<storage_provider::ReadObservationResult<Exact<Option<WireItem>>>> {
    let names = batch
        .tables
        .iter()
        .map(|candidate| &candidate.table.info.table_name)
        .collect::<Vec<_>>();
    let prefix = crate::catalog::terminal_catalog_statement(catalog.engine, &names);
    let statements = batch
        .reads
        .iter()
        .map(|(table, key)| {
            let candidate = batch
                .tables
                .iter()
                .find(|candidate| std::ptr::eq(candidate.table, *table))
                .ok_or_else(|| StorageError::internal("point-read table has no candidate"))?;
            guarded_point_statement(catalog.engine, candidate.stamp, table, key)
                .map(|statement| (statement, crate::ReadProtection::Snapshot))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let result = catalog
        .attempt
        .finish_read_batch(
            prefix,
            statements,
            crate::catalog::catalog_batch_bytes(names.len())?,
        )
        .await?;
    let stamps = result
        .observation
        .map(|page| crate::catalog::decode_terminal_catalog(&names, page))
        .transpose()?;
    let items = match result.reads {
        Err(failure) => {
            // The prefix contains no candidate item schema. Global item indexes
            // start at one and remain global across native windows.
            Err(
                if failure
                    .statement_index
                    .checked_sub(1)
                    .is_some_and(|index| index < batch.reads.len())
                {
                    failure.error
                } else {
                    failure.outside_candidates()
                },
            )
        }
        Ok(pages) => decode_primary_batch(catalog, batch.reads, pages),
    };
    Ok(storage_provider::ReadObservationResult {
        catalog_version: None,
        stamps,
        result: items,
    })
}

fn decode_primary_batch<A: SqlAttempt, L: SqlLayout>(
    catalog: &SqlCatalogAttempt<'_, A, L>,
    reads: &[(&BoundTableInfo, &KeyAttributes)],
    pages: storage_types::Exact<SqlQueryPage>,
) -> StorageResult<Exact<Option<WireItem>>> {
    let mut rows = try_vec_with_capacity(pages.len())?;
    for page in pages {
        rows.push(decode_point_page(page)?);
    }
    decode_primary_rows(catalog, reads, rows, |value| {
        (!matches!(value, SqlValue::Null)).then_some(value)
    })
}

fn decode_primary_rows<A: SqlAttempt, L: SqlLayout>(
    catalog: &SqlCatalogAttempt<'_, A, L>,
    reads: &[(&BoundTableInfo, &KeyAttributes)],
    rows: Vec<Option<crate::SqlRow>>,
    read_value: impl Fn(SqlValue) -> Option<SqlValue>,
) -> StorageResult<Exact<Option<WireItem>>> {
    // Check the entire result shape before interpreting any item content.
    for row in rows.iter().flatten() {
        row.value(ColumnIndex::new(0))?;
    }
    let requests = reads.iter().zip(rows).map(|((table, _), row)| {
        let value = row
            .and_then(|row| row.into_values().into_iter().next())
            .and_then(&read_value);
        (*table, value)
    });
    let bound = reads
        .len()
        .checked_mul(MaterializedItemRecord::encoded_length_bound())
        .ok_or_else(|| StorageError::internal("Primary batch bound overflow"))?;
    let probe = (!reads.is_empty())
        .then(|| catalog.attempt.fault_probe())
        .flatten();
    let results = MaterializedItemRecord::decode_batch(requests, bound, |table, value, budget| {
        let SqlValue::Blob(value) = value else {
            return Err(StorageError::internal("SQL primary value has invalid type"));
        };
        let item = MaterializedItemRecord::decode_owned_within(
            value,
            0,
            table.history_id,
            budget,
            table.max_indexers,
        )?;
        Ok(match probe {
            Some(probe) => probe.alter_item_image(catalog.protection, item),
            None => item,
        })
    })?;
    for (item, (_, key)) in results.iter().zip(reads) {
        if let Some(item) = item {
            item.require_physical_keys(key, "SQL primary content differs from physical key")?;
        }
    }
    Exact::try_new(reads.len(), results)
}

async fn load_primary_rows<A: SqlAttempt, L: SqlLayout>(
    catalog: &mut SqlCatalogAttempt<'_, A, L>,
    reads: &[(&BoundTableInfo, &KeyAttributes)],
) -> StorageResult<Vec<Option<crate::SqlRow>>> {
    let mut protected = primary_read_statements(catalog.engine, reads, catalog.protection)?;
    let mut rows = try_vec_with_capacity(reads.len())?;
    let prefix = if catalog.protection == ReadProtection::Snapshot {
        None
    } else {
        // Build all binds before changing lock state, then send any locks
        // first.
        let prefix = catalog
            .catalog_lock
            .item_lock_prefix(reads.iter().copied(), &mut protected)?;
        protected.rotate_left(reads.len());
        Some(prefix)
    };
    let pages = catalog
        .attempt
        .query_batch_protected_exact(protected, CATALOG_READ_BYTES)
        .await?;
    let mut pages = pages.into_iter();
    if let Some(prefix) = prefix {
        catalog
            .catalog_lock
            .finish_lock_prefix(prefix, &mut pages)?;
    }
    for page in pages {
        rows.push(decode_point_page(page)?);
    }
    Ok(rows)
}

pub(crate) fn primary_read_statements(
    engine: impl SqlLayout,
    reads: &[(&BoundTableInfo, &KeyAttributes)],
    protection: ReadProtection,
) -> StorageResult<Vec<(SqlStatement, ReadProtection)>> {
    let mut statements = try_vec_with_capacity(reads.len())?;
    // Only the same resolved table can share syntax. Keep request order and
    // bind each key independently, including the Postgres primary address.
    for group in reads.chunk_by(|left, right| std::ptr::eq(left.0, right.0)) {
        let table = group[0].0;
        let sql = point_read_sql(engine, table);
        let sources =
            crate::statement::StatementSource::for_reads(engine.engine(), sql, group.len());
        for ((_, key), source) in group.iter().zip(sources) {
            let binds = primary_key_binds(engine, table, key)?;
            statements.push((source.bind(binds), protection));
        }
    }
    Ok(statements)
}

fn decode_point_page(page: SqlQueryPage) -> StorageResult<Option<crate::SqlRow>> {
    page.optional_row("SQL point read returned multiple rows")
}

pub(crate) fn decode_item_images<'a, A: SqlAttempt, L: SqlLayout>(
    catalog: &SqlCatalogAttempt<'_, A, L>,
    reads: impl IntoIterator<
        Item = (&'a BoundTableInfo, Option<&'a SqlValue>),
        IntoIter: ExactSizeIterator,
    >,
    maximum: usize,
) -> StorageResult<Vec<Option<storage_types::StoredWireItem>>> {
    let reads = reads.into_iter();
    let probe = (reads.len() != 0)
        .then(|| catalog.attempt.fault_probe())
        .flatten();
    MaterializedItemRecord::decode_batch(reads, maximum, |table, value, budget| {
        let item =
            decode_item_value(table, value)?.into_stored_within(budget, table.max_indexers)?;
        let Some(probe) = probe else {
            return Ok(item);
        };
        Ok(storage_types::StoredWireItem {
            item: probe.alter_item_image(catalog.protection, item.item),
            indexers: item.indexers,
        })
    })
}

pub(crate) fn decode_item_value<'a>(
    table: &BoundTableInfo,
    value: &'a SqlValue,
) -> StorageResult<storage_types::MaterializedItemRecord<'a>> {
    let SqlValue::Blob(value) = value else {
        return Err(StorageError::internal("SQL primary value has invalid type"));
    };
    storage_types::MaterializedItemRecord::decode(
        value,
        table.history_id,
        storage_types::MaterializedItemRecord::encoded_length_bound(),
    )
}

pub(crate) fn decode_image_page(
    catalog: &SqlCatalogAttempt<'_, impl SqlAttempt, impl SqlLayout>,
    table: &BoundTableInfo,
    page: &mut SqlQueryPage,
    offset: usize,
    maximum: usize,
) -> StorageResult<Vec<Option<storage_types::StoredWireItem>>> {
    let column = ColumnIndex::new(offset);
    PageByteBudget::try_new(maximum)?.limit_records(&mut page.rows, &mut page.more, |row| {
        let record = decode_item_value(table, row.value(column)?)?;
        Ok(record.decoded_bytes())
    })?;
    let requests = page
        .rows
        .iter()
        .map(|row| Ok((table, Some(row.value(column)?))))
        .collect::<StorageResult<Vec<_>>>()?;
    decode_item_images(catalog, requests, maximum)
}

fn point_read_sql(engine: impl SqlLayout, table: &BoundTableInfo) -> String {
    let physical = engine.item_table_name(table.history_id);
    let mut sql = String::with_capacity(
        r#"SELECT item_value FROM "" WHERE  LIMIT 1"#.len()
            + physical.len()
            + predicate_capacity(engine.engine(), table),
    );
    let _ = write!(sql, r#"SELECT item_value FROM "{physical}" WHERE "#);
    append_primary_key_predicate(&mut sql, engine.engine(), table);
    sql.push_str(" LIMIT 1");
    sql
}

fn predicate_capacity(engine: SqlEngine, table: &BoundTableInfo) -> usize {
    let (address, suffix) = match engine {
        SqlEngine::Postgres => (
            crate::primary_key_layout::PRIMARY_KEY_COLUMN.len() + r#""" = $1"#.len(),
            r#" AND "" = CAST($2 AS TEXT)::NUMERIC"#,
        ),
        SqlEngine::Sqlite | SqlEngine::Turso => (0, r#" AND "" = ?2"#),
    };
    address
        + table
            .key_schema
            .iter()
            .map(|key| key.attribute_name.len() + suffix.len())
            .sum::<usize>()
}

fn append_primary_key_predicate(sql: &mut String, engine: SqlEngine, table: &BoundTableInfo) {
    let postgres = engine == SqlEngine::Postgres;
    if postgres {
        let _ = write!(
            sql,
            r#""{}" = {}"#,
            crate::primary_key_layout::PRIMARY_KEY_COLUMN,
            engine.placeholder(1)
        );
    }
    for (index, element) in KeySchemaElement::ordered(&table.key_schema).enumerate() {
        let position = index + 1 + usize::from(postgres);
        if position > 1 {
            sql.push_str(" AND ");
        }
        let column = AttributeName::sanitize(&element.attribute_name);
        let numeric = postgres
            && table
                .attribute_definitions
                .iter()
                .find(|definition| definition.attribute_name == element.attribute_name)
                .is_some_and(|definition| definition.attribute_type == KeyAttributeType::N);
        let placeholder = if numeric {
            engine.numeric_placeholder(position)
        } else {
            engine.placeholder(position)
        };
        let _ = write!(sql, r#""{column}" = {placeholder}"#);
    }
}

fn primary_key_binds(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<Vec<SqlValue>> {
    let postgres = engine.engine() == SqlEngine::Postgres;
    let mut binds = Vec::with_capacity(table.key_schema.len() + usize::from(postgres));
    if postgres {
        binds.push(SqlValue::Blob(
            crate::primary_key_layout::primary_address(table, key)?.identity,
        ));
    }
    for element in KeySchemaElement::ordered(&table.key_schema) {
        let value = key
            .get(&element.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        binds.push(encode_key_value(engine, value)?);
    }
    Ok(binds)
}

pub(crate) fn encode_key_value(
    engine: impl SqlLayout,
    value: &AttributeValue,
) -> StorageResult<SqlValue> {
    match value {
        AttributeValue::S(raw) if engine.engine() == SqlEngine::Postgres => {
            Ok(SqlValue::Blob(raw.as_bytes().to_vec()))
        }
        AttributeValue::S(raw) => Ok(SqlValue::Text(raw.clone())),
        AttributeValue::N(raw) if engine.engine() == SqlEngine::Postgres => {
            Ok(SqlValue::Text(raw.clone()))
        }
        AttributeValue::N(raw) => storage_types::encode_dynamodb_number_key(raw)
            .map(SqlValue::Text)
            .map_err(StorageError::validation),
        AttributeValue::B(raw) => storage_types::dynamodb_binary::decode_base64_string(raw)
            .map(SqlValue::Blob)
            .map_err(|error| {
                StorageError::validation(format!("binary key must be base64: {error}"))
            }),
        _ => Err(StorageError::validation(
            "key attribute must be an S, N, or B scalar",
        )),
    }
}

pub(crate) fn decode_key_value(
    engine: impl SqlLayout,
    kind: KeyAttributeType,
    value: &SqlValue,
) -> StorageResult<AttributeValue> {
    match (kind, value) {
        (KeyAttributeType::S, SqlValue::Text(value)) => Ok(AttributeValue::S(value.clone())),
        (KeyAttributeType::S, SqlValue::Blob(value)) if engine.engine() == SqlEngine::Postgres => {
            std::str::from_utf8(value)
                .map(|value| AttributeValue::S(value.to_owned()))
                .map_err(|_| StorageError::internal("SQL string key is not UTF-8"))
        }
        (KeyAttributeType::N, SqlValue::Text(value)) if engine.engine() == SqlEngine::Postgres => {
            Ok(AttributeValue::N(value.clone()))
        }
        (KeyAttributeType::N, SqlValue::Text(value)) => {
            storage_types::decode_dynamodb_number_key(value)
                .map(AttributeValue::N)
                .map_err(|_| StorageError::internal("SQL range row has an invalid numeric key"))
        }
        (KeyAttributeType::B, SqlValue::Blob(value)) => {
            Ok(AttributeValue::B(STANDARD.encode(value)))
        }
        _ => Err(StorageError::internal(
            "SQL range row has an invalid key type",
        )),
    }
}

fn decode_nullable_stamp(
    row: &crate::SqlRow,
) -> StorageResult<Option<storage_provider::CatalogStamp>> {
    match (
        row.value(ColumnIndex::new(0))?,
        row.value(ColumnIndex::new(1))?,
    ) {
        (SqlValue::Null, SqlValue::Null) => Ok(None),
        (SqlValue::Null, _) | (_, SqlValue::Null) => {
            Err(StorageError::internal("partial SQL catalog stamp"))
        }
        _ => crate::catalog::decode_stamp(row).map(Some),
    }
}

pub(crate) fn combined_point_statement(
    engine: impl SqlLayout,
    stamp: storage_provider::CatalogStamp,
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<SqlStatement> {
    render_authority_point_statement(
        engine,
        stamp,
        table,
        key,
        "SELECT authority.id, authority.catalog_revision, item.item_value FROM (VALUES (1)) AS \
         anchor(value) LEFT JOIN authority ON TRUE LEFT",
    )
}

pub(crate) fn guarded_point_statement(
    engine: impl SqlLayout,
    stamp: storage_provider::CatalogStamp,
    table: &BoundTableInfo,
    key: &KeyAttributes,
) -> StorageResult<SqlStatement> {
    // The separate prefix already carries authority. Missing items need no
    // anchor row; the existing point decoder accepts an empty result.
    render_authority_point_statement(
        engine,
        stamp,
        table,
        key,
        "SELECT item.item_value FROM authority",
    )
}

fn render_authority_point_statement(
    engine: impl SqlLayout,
    stamp: storage_provider::CatalogStamp,
    table: &BoundTableInfo,
    key: &KeyAttributes,
    select: &str,
) -> StorageResult<SqlStatement> {
    let mut binds = primary_key_binds(engine, table, key)?;
    let mut predicate = String::with_capacity(predicate_capacity(engine.engine(), table));
    append_primary_key_predicate(&mut predicate, engine.engine(), table);
    let physical = engine.item_table_name(table.history_id);
    let name = binds.len() + 1;
    let history = name + 1;
    let revision = history + 1;
    binds.push(SqlValue::Text(table.info.table_name.to_string()));
    binds.push(SqlValue::Text(
        uuid::Uuid::from_bytes(*stamp.history_id.as_ref()).to_string(),
    ));
    binds.push(SqlValue::Integer(
        i64::try_from(stamp.revision.get())
            .map_err(|_| StorageError::internal("catalog revision exceeds SQL integer"))?,
    ));
    Ok(SqlStatement::new(
        format!(
            "WITH authority AS (SELECT id, catalog_revision FROM {} WHERE table_name = ${name} \
             AND table_status <> 'DELETING') {select} JOIN LATERAL (SELECT item_value FROM \
             \"{physical}\" WHERE authority.id = ${history} AND authority.catalog_revision = \
             ${revision} AND {predicate} LIMIT 1) AS item ON TRUE",
            engine.relation_name("tables")
        ),
        binds,
    ))
}

pub(crate) fn decode_primary_key_columns(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    values: &[SqlValue],
) -> StorageResult<KeyAttributes> {
    let mut key = KeyAttributes::new();
    for (element, value) in storage_types::KeySchemaElement::ordered(&table.key_schema).zip(values)
    {
        let kind = table
            .attribute_definitions
            .iter()
            .find(|definition| definition.attribute_name == element.attribute_name)
            .map_or(storage_types::KeyAttributeType::S, |definition| {
                definition.attribute_type
            });
        key.insert(
            element.attribute_name.clone(),
            decode_key_value(engine, kind, value)?,
        );
    }
    Ok(key)
}
