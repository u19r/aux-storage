//! One physical SQL catalog layout and decoder for all three native drivers.

use std::{
    borrow::{Borrow, Cow},
    num::NonZeroU64,
    sync::Arc,
};

use serde::de::DeserializeOwned;
use storage_common::point_results::place_value;
use storage_provider::{
    CATALOG_READ_BYTES, CatalogAttempt, CatalogNamePage, CatalogStamp, CatalogStreamPage,
    CreateTableLayout, ListingAttempt,
};
use storage_types::{
    BoundTableInfo, GsiPhase, MaxIndexers, MissExpectation, StorageEnum, StorageError,
    StorageResult, StoredGsiBinding, StoredTableInfo, StreamRetentionDuration, SystemStreamShardId,
    TableBinding, TableHistoryId, TableName, TableStatus, TimestampMillis,
    context::WrappedError as _, storage_serde,
};
use stream_provider::SystemStreamHistory;

use crate::{
    ColumnIndex, ReadProtection, SqlAttempt, SqlEngine, SqlLayout, SqlQueryPage, SqlRow,
    SqlStatement, SqlValue,
    item_schema::{render_item_table, render_ttl_index},
    stream_history,
    write_batch::{WriteGroups, WriteShape},
};

/// An operation lends its native SQL attempt to this catalog lowerer. Write
/// operations use conflict protection; read operations use their snapshot.
pub struct SqlCatalogAttempt<'a, A, L: SqlLayout = SqlEngine> {
    pub(crate) attempt: &'a mut A,
    pub(crate) engine: L,
    pub(crate) protection: ReadProtection,
    /// Items carry the table stamp, which index rows must return.
    pub(crate) has_table_stamps: bool,
    pub(crate) catalog_lock: crate::catalog_lock::CatalogLockState,
    pub(crate) dynamo_writes: PendingDynamoWrites,
    primary_upserts: crate::write_batch::UpsertGroups,
    primary_deletes: crate::write_batch::DeleteGroups,
    #[cfg(feature = "test-support")]
    pub(crate) is_index_publication_delayed: bool,
    #[cfg(feature = "test-support")]
    pub(crate) has_pending_index_publication: bool,
    #[cfg(feature = "test-support")]
    pub(crate) delayed_index_writes: Vec<crate::ordered_index::OrderedWrite>,
    pub(crate) ordered_writes: Vec<crate::ordered_index::OrderedWrite>,
    pub(crate) stream_writer: Option<Box<DynamoStreamWriter>>,
    pub(crate) prepared_writes: StorageResult<crate::write_preparation::SqlPreparedWrites>,
    pub(crate) deferred_ddl: Vec<crate::ddl::SqlDdl>,
    /// `ALTER TABLE` statements of this attempt, run as its last batch.
    pub(crate) layout_ddl: Vec<SqlStatement>,
    pub(crate) queue_wakes: queue_provider::WakeSlots,
    pub(crate) queue_catalog: queue_provider::QueueCatalogCheck,
}

pub(crate) enum PendingDynamoWrites {
    KeepOpen(Vec<(SqlStatement, SqlDynamoCount, SqlDynamoWriteKind)>),
    Commit(Vec<crate::SqlCountedWrite>),
}

impl PendingDynamoWrites {
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::KeepOpen(writes) => writes.is_empty(),
            Self::Commit(writes) => writes.is_empty(),
        }
    }

    fn stage_primary_groups<S: WriteShape>(
        &mut self,
        engine: impl SqlLayout,
        groups: WriteGroups<S>,
    ) -> StorageResult<()> {
        groups.for_each_batch(|shape, relation, rows| {
            self.stage(
                rows,
                |rows| {
                    let count = S::expected_count(rows.len());
                    let statement = shape.render(engine, relation, rows)?;
                    Ok((statement, count, SqlDynamoWriteKind::Primary))
                },
                |rows| shape.render_counted(engine, relation, rows),
            )
        })
    }

    pub(crate) fn stage_statement(
        &mut self,
        sql: Cow<'static, str>,
        binds: impl FnOnce() -> StorageResult<Vec<SqlValue>>,
        count: SqlDynamoCount,
        kind: SqlDynamoWriteKind,
    ) -> StorageResult<()> {
        self.stage(
            (sql, binds),
            |(sql, binds)| Ok((SqlStatement::new(sql, binds()?), count, kind)),
            |(sql, binds)| {
                crate::statement::counted_write(&sql, binds, count, kind.error_factory())
            },
        )
    }

    pub(crate) fn stage<Inputs>(
        &mut self,
        inputs: Inputs,
        ordinary: impl FnOnce(
            Inputs,
        )
            -> StorageResult<(SqlStatement, SqlDynamoCount, SqlDynamoWriteKind)>,
        counted: impl FnOnce(Inputs) -> StorageResult<crate::SqlCountedWrite>,
    ) -> StorageResult<()> {
        match self {
            Self::KeepOpen(writes) => {
                writes
                    .try_reserve(1)
                    .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
                writes.push(ordinary(inputs)?);
            }
            Self::Commit(writes) => {
                writes
                    .try_reserve(1)
                    .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
                writes.push(counted(inputs)?);
            }
        }
        Ok(())
    }
}

/// Only a write that needs history keeps this snapshot. A single shard's
/// sequence advance shares its allocation with the snapshot.
pub(crate) struct DynamoStreamWriter {
    pub(crate) history: SystemStreamHistory,
    pub(crate) positions: DynamoStreamPositions,
}

impl DynamoStreamWriter {
    pub(crate) fn decode(page: SqlQueryPage, engine: impl SqlLayout) -> StorageResult<Box<Self>> {
        let positions = if engine.engine() == SqlEngine::Postgres {
            DynamoStreamPositions::Native(
                crate::stream_allocation::StreamEventNumbers::default(),
                stream_history::transaction_offset(&page)?,
            )
        } else {
            DynamoStreamPositions::Sequential(smallvec::SmallVec::new())
        };
        Ok(Box::new(Self {
            history: stream_history::decode_history_page(page, engine)?,
            positions,
        }))
    }
}

pub(crate) enum DynamoStreamPositions {
    Sequential(smallvec::SmallVec<[(SystemStreamShardId, NonZeroU64, NonZeroU64); 1]>),
    Native(crate::stream_allocation::StreamEventNumbers, i64),
}

#[derive(Clone, Copy)]
pub(crate) enum SqlDynamoCount {
    ExactlyOne,
    ExactlyRows(usize),
    AtMostRows(usize),
    /// Any count (a cleanup delete of every row of a scope): no assertion.
    Unbounded,
}

impl SqlDynamoCount {
    pub(crate) fn rejects(self, changed: u64) -> bool {
        match self {
            Self::ExactlyOne => changed != 1,
            Self::ExactlyRows(rows) => changed != u64::try_from(rows).unwrap_or(u64::MAX),
            Self::AtMostRows(rows) => changed > u64::try_from(rows).unwrap_or(u64::MAX),
            Self::Unbounded => false,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum SqlDynamoWriteKind {
    SystemSequence,
    Primary,
    Ordered,
    Stream,
    Receipt,
    Pubsub,
}

impl SqlDynamoWriteKind {
    pub(crate) fn error_factory(self) -> fn() -> StorageError {
        match self {
            Self::Receipt => crate::transact_write::receipt_count_error,
            Self::Pubsub => || StorageError::write_miss("pubsub_record", MissExpectation::Present),
            Self::SystemSequence => || StorageEnum::HistoryUnavailable.into(),
            Self::Ordered => {
                || StorageError::internal("SQL ordered write affected the wrong row count")
            }
            Self::Primary => {
                || StorageError::internal("SQL primary write affected the wrong row count")
            }
            Self::Stream => || {
                StorageError::internal("SQL Dynamo stream write affected an unexpected row count")
            },
        }
    }

    fn error(self) -> StorageError {
        (self.error_factory())()
    }
}

impl<'a, A: SqlAttempt, L: SqlLayout> SqlCatalogAttempt<'a, A, L> {
    pub fn new(attempt: &'a mut A, engine: L, request: storage_types::AttemptRequest) -> Self {
        Self {
            attempt,
            engine,
            protection: request.mode.read_protection(),
            has_table_stamps: false,
            catalog_lock: crate::catalog_lock::CatalogLockState::new(engine.engine(), request),
            dynamo_writes: PendingDynamoWrites::KeepOpen(Vec::new()),
            primary_upserts: crate::write_batch::UpsertGroups::default(),
            primary_deletes: crate::write_batch::DeleteGroups::default(),
            ordered_writes: Vec::new(),
            #[cfg(feature = "test-support")]
            is_index_publication_delayed: false,
            #[cfg(feature = "test-support")]
            has_pending_index_publication: false,
            #[cfg(feature = "test-support")]
            delayed_index_writes: Vec::new(),
            stream_writer: None,
            prepared_writes: Ok(Default::default()),
            deferred_ddl: Vec::new(),
            layout_ddl: Vec::new(),
            queue_wakes: Default::default(),
            queue_catalog: queue_provider::QueueCatalogCheck::default(),
        }
    }

    pub(crate) fn new_complete_write(
        attempt: &'a mut A,
        engine: L,
        request: storage_types::AttemptRequest,
    ) -> Self {
        let mut catalog = Self::new(attempt, engine, request);
        if engine.engine() == crate::SqlEngine::Postgres {
            catalog.dynamo_writes = PendingDynamoWrites::Commit(Vec::new());
        }
        catalog
    }

    pub(crate) fn stage_primary_upsert(
        &mut self,
        row: crate::write_batch::PreparedUpsertRow,
    ) -> StorageResult<()> {
        self.primary_upserts.stage(row)
    }

    pub(crate) fn stage_primary_delete(
        &mut self,
        row: crate::write_batch::PreparedDeleteRow,
    ) -> StorageResult<()> {
        self.primary_deletes.stage(row)
    }

    /// Stage one write of a pubsub attempt (W3 C8). Postgres (`Commit`
    /// mode) sends it with `COMMIT`; other engines run the staged writes as
    /// one batch just before commit. A different row count is a conflict.
    pub(crate) fn stage_pubsub_write(
        &mut self,
        statement: SqlStatement,
        count: SqlDynamoCount,
    ) -> StorageResult<()> {
        let (sql, binds) = statement.into_parts();
        self.dynamo_writes
            .stage_statement(sql, || Ok(binds), count, SqlDynamoWriteKind::Pubsub)
    }

    /// `true` in Postgres `Commit` mode: writes staged now go with `COMMIT`.
    pub(crate) fn carries_writes_to_commit(&self) -> bool {
        matches!(self.dynamo_writes, PendingDynamoWrites::Commit(_))
    }

    pub(crate) async fn flush_dynamo_statements(&mut self) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            if matches!(catalog.dynamo_writes, PendingDynamoWrites::Commit(_)) {
                return Err(StorageError::internal(
                    "complete SQL write cannot flush before finalization",
                ));
            }
            catalog.render_dynamo_writes()?;
            crate::ordered_index::write_rows(
                catalog.attempt,
                catalog.engine,
                std::mem::take(&mut catalog.ordered_writes),
            )
            .await?;
            let PendingDynamoWrites::KeepOpen(planned) = &mut catalog.dynamo_writes else {
                unreachable!()
            };
            let planned = std::mem::take(planned);
            if planned.is_empty() {
                return Ok(());
            }
            let mut expected = Vec::new();
            let mut statements = Vec::new();
            expected
                .try_reserve_exact(planned.len())
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
            statements
                .try_reserve_exact(planned.len())
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
            for (statement, count, kind) in planned {
                expected.push((count, kind));
                statements.push(statement);
            }
            let counts = catalog.attempt.execute_batch_exact(statements).await?;
            for (count, (expected, kind)) in counts.into_iter().zip(expected) {
                if expected.rejects(count) {
                    return Err(kind.error());
                }
            }
            Ok(())
        })
    }

    fn render_dynamo_writes(&mut self) -> StorageResult<()> {
        let empty = match self.dynamo_writes {
            PendingDynamoWrites::KeepOpen(_) => PendingDynamoWrites::KeepOpen(Vec::new()),
            PendingDynamoWrites::Commit(_) => PendingDynamoWrites::Commit(Vec::new()),
        };
        let tail = std::mem::replace(&mut self.dynamo_writes, empty);
        let positions = match self.stream_writer.as_deref_mut() {
            Some(DynamoStreamWriter {
                positions: DynamoStreamPositions::Sequential(positions),
                ..
            }) => Some(positions.drain(..)),
            _ => None,
        };
        for (shard, first, next) in positions.into_iter().flatten() {
            self.dynamo_writes.stage(
                (),
                |()| {
                    Ok((
                        stream_history::sequence_advance_statement(
                            self.engine,
                            shard.as_str(),
                            first,
                            next,
                        )?,
                        SqlDynamoCount::ExactlyOne,
                        SqlDynamoWriteKind::SystemSequence,
                    ))
                },
                |()| {
                    stream_history::counted_sequence_advance(
                        self.engine,
                        shard.as_str(),
                        first,
                        next,
                    )
                },
            )?;
        }
        self.dynamo_writes
            .stage_primary_groups(self.engine, std::mem::take(&mut self.primary_upserts))?;
        self.dynamo_writes
            .stage_primary_groups(self.engine, std::mem::take(&mut self.primary_deletes))?;
        if self.engine.engine() != SqlEngine::Postgres
            || matches!(self.dynamo_writes, PendingDynamoWrites::Commit(_))
        {
            for write in crate::ordered_index::write_statements(
                self.engine,
                std::mem::take(&mut self.ordered_writes),
            )? {
                match &mut self.dynamo_writes {
                    PendingDynamoWrites::KeepOpen(writes) => {
                        writes.push((write.statement, write.count, SqlDynamoWriteKind::Ordered))
                    }
                    PendingDynamoWrites::Commit(writes) => {
                        writes.push(crate::SqlCountedWrite::from_counted_query(
                            write.statement,
                            SqlDynamoWriteKind::Ordered.error_factory(),
                        ))
                    }
                }
            }
        }
        match (&mut self.dynamo_writes, tail) {
            (PendingDynamoWrites::KeepOpen(writes), PendingDynamoWrites::KeepOpen(tail)) => {
                writes
                    .try_reserve(tail.len())
                    .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
                writes.extend(tail);
            }
            (PendingDynamoWrites::Commit(writes), PendingDynamoWrites::Commit(tail)) => {
                writes
                    .try_reserve(tail.len())
                    .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
                writes.extend(tail);
            }
            _ => unreachable!(),
        }
        Ok(())
    }

    pub(crate) async fn finish_dynamo_statements(&mut self) -> StorageResult<()> {
        if matches!(self.dynamo_writes, PendingDynamoWrites::KeepOpen(_)) {
            return self.flush_dynamo_statements().await;
        }
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog.render_dynamo_writes()?;
            crate::ordered_index::write_rows(
                catalog.attempt,
                catalog.engine,
                std::mem::take(&mut catalog.ordered_writes),
            )
            .await?;
            let PendingDynamoWrites::Commit(writes) = &mut catalog.dynamo_writes else {
                unreachable!()
            };
            catalog
                .attempt
                .commit_counted_writes(std::mem::take(writes))
                .await
        })
    }

    async fn query_one(
        &mut self,
        statement: SqlStatement,
        protection: ReadProtection,
    ) -> StorageResult<Option<SqlRow>> {
        let page = self
            .attempt
            .query(statement, protection, CATALOG_READ_BYTES)
            .await?;
        single_catalog_row(page)
    }

    /// Read one catalog row of `name` in the window that takes its catalog
    /// lock. `protection` is the row protection without the lock.
    async fn query_one_after_catalog_lock(
        &mut self,
        name: &TableName,
        statement: SqlStatement,
        protection: ReadProtection,
    ) -> StorageResult<Option<SqlRow>> {
        let protection = self.catalog_lock.row_protection(protection);
        let [page] = self
            .query_with_catalog_lock([name], vec![(statement, protection)], CATALOG_READ_BYTES)
            .await?
            .into_array::<1>()?;
        single_catalog_row(page)
    }

    async fn query_catalog_batch<'name>(
        &mut self,
        names: impl IntoIterator<Item = &'name TableName> + Send,
        statement: SqlStatement,
        max_bytes: std::num::NonZeroUsize,
    ) -> StorageResult<SqlQueryPage> {
        let protection = self.catalog_lock.row_protection(self.protection.shared());
        let [page] = self
            .query_with_catalog_lock(names, vec![(statement, protection)], max_bytes)
            .await?
            .into_array::<1>()?;
        Ok(page)
    }

    /// Lower one validated table image to the catalog and physical item/GSI
    /// relations inside the caller's native write attempt. Stream retention
    /// and GSI publication are separate effects in that same attempt.
    pub async fn read_table_layout(
        &mut self,
        table: &StoredTableInfo,
    ) -> StorageResult<CreateTableLayout<()>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let statement = SqlStatement::new(
                format!(
                    "SELECT table_status FROM {relation_tables} WHERE table_name = {} AND \
                     table_status <> 'DELETING'",
                    catalog.engine.engine().placeholder(1),
                    relation_tables = catalog.engine.relation_name("tables"),
                ),
                vec![SqlValue::Text(table.table_name.to_string())],
            );
            let row = catalog
                .query_one_after_catalog_lock(
                    &table.table_name,
                    statement,
                    ReadProtection::Conflict,
                )
                .await?;
            Ok(CreateTableLayout {
                existing_status: row
                    .as_ref()
                    .map(|row| text_column(row, 0).map(decode_catalog_status))
                    .transpose()?,
                seed: (),
            })
        })
    }

    pub async fn insert_table_layout(
        &mut self,
        table: &StoredTableInfo,
        history_id: TableHistoryId,
        regional: Option<std::sync::Arc<storage_types::RegionalBinding>>,
    ) -> StorageResult<bool> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let mut binding = initial_binding(table, history_id)?;
            binding.regional = regional;
            let layout = vec![
                insert_table_statement(catalog.engine, table, history_id, &binding)?,
                SqlStatement::new(
                    render_item_table(catalog.engine, table, &binding, history_id),
                    vec![],
                ),
                SqlStatement::new(render_ttl_index(catalog.engine, history_id), vec![]),
                crate::stream_write::sql_statements::initialize_sequence(
                    catalog.engine,
                    &crate::stream_write::sql_statements::user_sequence_name(
                        &history_id.append_stream_name(),
                    ),
                ),
            ];
            let mut dependent_layout = Vec::new();
            if catalog.engine.engine() == SqlEngine::Postgres {
                dependent_layout.push(SqlStatement::new(
                    crate::item_schema::render_primary_partition_index(
                        catalog.engine,
                        table,
                        &catalog.engine.item_table_name(history_id),
                    ),
                    vec![],
                ));
            }
            let counts = catalog
                .execute_catalog_change(&table.table_name, layout)
                .await?;
            if counts.first() != Some(&1) {
                return Err(StorageError::internal(
                    "SQL table layout batch did not insert its catalog record",
                ));
            }
            if !dependent_layout.is_empty() {
                let expected = dependent_layout.len();
                let counts = catalog.attempt.execute_batch(dependent_layout).await?;
                if counts.len() != expected {
                    return Err(StorageError::internal(
                        "SQL dependent layout batch returned an incomplete result",
                    ));
                }
            }
            Ok(true)
        })
    }
}

/// CreateTable registers an active build for each GSI: an empty table needs
/// no backfill (`register_initial_gsis`; `register_gsis` checks it).
fn initial_binding(
    table: &StoredTableInfo,
    history_id: TableHistoryId,
) -> StorageResult<TableBinding> {
    let mut binding = TableBinding::for_info(table);
    for index in table
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default()
    {
        binding = binding.with_added_gsi(
            index,
            &table.attribute_definitions,
            crate::physical_name::initial_gsi_incarnation(history_id, &index.index_name),
            GsiPhase::Active,
        )?;
    }
    for index in Arc::make_mut(&mut binding.gsis) {
        if !index.name.is_ttl_index() {
            index.columns.clear();
        }
    }
    Ok(binding)
}

pub(crate) fn encode_gsi_binding(binding: &TableBinding) -> StorageResult<SqlValue> {
    Ok(SqlValue::Blob(storage_serde::to_bytes(
        &StoredGsiBinding::from(binding),
    )?))
}

fn insert_table_statement(
    engine: impl SqlLayout,
    table: &StoredTableInfo,
    history_id: TableHistoryId,
    binding: &TableBinding,
) -> StorageResult<SqlStatement> {
    let placeholders = (1..=18)
        .map(|index| engine.engine().placeholder(index))
        .collect::<Vec<_>>();
    let sql = format!(
        "INSERT INTO {relation_tables} (id, table_name, table_status, created_at, \
         attribute_definitions, key_schema, max_indexers, global_secondary_indexes, \
         table_size_bytes, item_count, stream_specification, stream_enabled, \
         deletion_protection_enabled, table_stream_duration_hours, gsi_blob, \
         regional_binding_blob, stream_enabled_at, dynamodb_identity) VALUES ({})",
        placeholders.join(", "),
        relation_tables = engine.relation_name("tables"),
    );
    let optional_json = |value: Option<String>| value.map_or(SqlValue::Null, SqlValue::Text);
    let values = vec![
        SqlValue::Text(uuid::Uuid::from_bytes(*history_id.as_ref()).to_string()),
        SqlValue::Text(table.table_name.to_string()),
        SqlValue::Text(live_catalog_status(&table.table_status)),
        SqlValue::Integer(table.created_at.timestamp_millis()),
        SqlValue::Text(serde_json::to_string(&table.attribute_definitions)?),
        SqlValue::Text(serde_json::to_string(&table.key_schema)?),
        SqlValue::Integer(i64::from(table.max_indexers.get())),
        optional_json(
            table
                .global_secondary_indexes
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
        ),
        SqlValue::Integer(
            i64::try_from(table.table_size_bytes)
                .map_err(|_| StorageError::internal("table size overflows SQL catalog"))?,
        ),
        SqlValue::Integer(
            i64::try_from(table.item_count)
                .map_err(|_| StorageError::internal("item count overflows SQL catalog"))?,
        ),
        optional_json(
            table
                .stream_specification
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
        ),
        // The ordered stream index column, not the specification.
        SqlValue::Boolean(binding.lists_stream(table)),
        SqlValue::Boolean(table.deletion_protection_enabled),
        SqlValue::Integer(table.table_stream_duration.as_hours_wire_value()),
        encode_gsi_binding(binding)?,
        binding
            .regional
            .as_deref()
            .map(storage_types::storage_serde::to_bytes)
            .transpose()?
            .map_or(SqlValue::Null, SqlValue::Blob),
        encode_stream_enabled_at(table),
        optional_json(
            table
                .dynamodb_identity
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?,
        ),
    ];
    Ok(SqlStatement::new(sql, values))
}

pub(crate) fn encode_stream_enabled_at(table: &StoredTableInfo) -> SqlValue {
    table.stream_enabled_at.map_or(SqlValue::Null, |stamp| {
        SqlValue::Integer(stamp.timestamp_millis())
    })
}

impl<A: SqlAttempt, L: SqlLayout> CatalogAttempt for SqlCatalogAttempt<'_, A, L> {
    async fn store_external_cleanup_barrier(
        &mut self,
        name: &TableName,
        expected: CatalogStamp,
    ) -> StorageResult<CatalogStamp> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let revision = expected
                .revision
                .get()
                .checked_add(1)
                .and_then(NonZeroU64::new)
                .ok_or_else(|| StorageError::internal("catalog revision exhausted"))?;
            let next = i64::try_from(revision.get())
                .map_err(|_| StorageError::internal("catalog revision overflow"))?;
            let statement = SqlStatement::new(
                format!(
                    "UPDATE {} SET catalog_revision = {}, external_cleanup_required = 1 WHERE \
                     table_name = {} AND id = {} AND catalog_revision = {} AND table_status <> \
                     'DELETING'",
                    catalog.engine.relation_name("tables"),
                    catalog.engine.engine().placeholder(1),
                    catalog.engine.engine().placeholder(2),
                    catalog.engine.engine().placeholder(3),
                    catalog.engine.engine().placeholder(4)
                ),
                vec![
                    SqlValue::Integer(next),
                    SqlValue::Text(name.to_string()),
                    SqlValue::Text(
                        uuid::Uuid::from_bytes(*expected.history_id.as_ref()).to_string(),
                    ),
                    SqlValue::Integer(next - 1),
                ],
            );
            if catalog
                .execute_catalog_change(name, vec![statement])
                .await?
                != [1]
            {
                return Err(StorageError::write_miss(
                    "catalog_barrier",
                    MissExpectation::Revision,
                ));
            }
            Ok(CatalogStamp {
                revision,
                ..expected
            })
        })
    }

    async fn lock_catalog_for_change(&mut self, name: &TableName) -> StorageResult<()> {
        if self.protection == ReadProtection::Snapshot {
            return Ok(());
        }
        self.take_exclusive_catalog_lock(name).await
    }

    async fn read_catalog_stamp(
        &mut self,
        name: &TableName,
    ) -> StorageResult<Option<CatalogStamp>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog
                .query_one_after_catalog_lock(
                    name,
                    catalog_stamp_statement(catalog.engine, name),
                    catalog.protection.shared(),
                )
                .await?
                .as_ref()
                .map(decode_stamp)
                .transpose()
        })
    }

    async fn read_catalog_stamps(
        &mut self,
        names: &[TableName],
    ) -> StorageResult<storage_types::Exact<Option<CatalogStamp>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            if names.is_empty() {
                return Ok(storage_types::Exact::empty());
            }
            let statement = terminal_catalog_statement(catalog.engine, names);
            let page = catalog
                .query_catalog_batch(names.iter(), statement, catalog_batch_bytes(names.len())?)
                .await?;
            decode_terminal_catalog(names, page)
        })
    }

    async fn read_table_at_stamp(
        &mut self,
        name: &TableName,
        stamp: CatalogStamp,
    ) -> StorageResult<Arc<BoundTableInfo>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let statement = table_at_stamp_statement(catalog.engine, name, stamp)?;
            let row = catalog
                .query_one_after_catalog_lock(name, statement, catalog.protection.shared())
                .await?
                .ok_or_else(|| {
                    let diagnostic = "catalog changed during table binding";
                    tracing::warn!(
                        backend = "sql",
                        operation = "catalog.read_table",
                        error_kind = "missing_bound_table",
                        error_code = "InternalServerError",
                        diagnostic,
                        "bound table metadata is missing"
                    );
                    StorageError::internal(diagnostic)
                })?;
            let table = decode_table(&row).inspect_err(|error| {
                let diagnostic = match error.to_enum() {
                    storage_types::StorageEnum::InternalServerError { message } => message.as_str(),
                    _ => "catalog metadata decode failed",
                };
                tracing::warn!(
                    backend = "sql",
                    operation = "catalog.read_table",
                    error_kind = "corrupt_bound_table",
                    error_code = "InternalServerError",
                    diagnostic,
                    "bound table metadata is corrupt"
                );
            })?;
            Ok(Arc::new(table))
        })
    }

    async fn read_tables_at_stamps(
        &mut self,
        requests: &[(TableName, CatalogStamp)],
    ) -> StorageResult<storage_types::Exact<Arc<BoundTableInfo>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            if requests.is_empty() {
                return Ok(storage_types::Exact::empty());
            }
            let names = || requests.iter().map(|(name, _)| name);
            let statement = catalog_batch_statement(
                catalog.engine,
                names(),
                &format!("{TABLE_COLUMNS}, catalog_revision"),
            );
            let page = catalog
                .query_catalog_batch(names(), statement, catalog_batch_bytes(requests.len())?)
                .await?;
            let tables = collect_catalog_rows(
                requests,
                |(name, _)| name,
                page,
                1,
                |row| {
                    Ok((
                        Arc::new(decode_table(row)?),
                        decode_revision(row, TABLE_COLUMN_COUNT)?,
                    ))
                },
            )?;
            tables.try_zip_map(requests, |(_, stamp), table| {
                let (table, revision) = table.ok_or_else(|| {
                    StorageError::internal("catalog changed during table binding")
                })?;
                if table.history_id != stamp.history_id || revision != stamp.revision {
                    return Err(StorageError::internal(
                        "catalog changed during table binding",
                    ));
                }
                Ok(table)
            })
        })
    }
}

pub(crate) fn terminal_catalog_statement(
    engine: impl SqlLayout,
    names: &[impl Borrow<TableName>],
) -> SqlStatement {
    catalog_batch_statement(
        engine,
        names.iter().map(Borrow::borrow),
        "id, catalog_revision, table_name",
    )
}

pub(crate) fn decode_terminal_catalog(
    names: &[impl Borrow<TableName>],
    page: SqlQueryPage,
) -> StorageResult<storage_types::Exact<Option<CatalogStamp>>> {
    collect_catalog_rows(names, Borrow::borrow, page, 2, decode_stamp)
}

fn catalog_batch_statement<'name>(
    engine: impl SqlLayout,
    names: impl ExactSizeIterator<Item = &'name TableName>,
    columns: &str,
) -> SqlStatement {
    let placeholders = engine.engine().placeholders(names.len());
    let sql = format!(
        "SELECT {columns} FROM {relation_tables} WHERE table_name IN ({placeholders}) AND \
         table_status <> 'DELETING'",
        relation_tables = engine.relation_name("tables"),
    );
    SqlStatement::new(
        sql,
        names.map(|name| SqlValue::Text(name.to_string())).collect(),
    )
}

pub(crate) fn catalog_batch_bytes(count: usize) -> StorageResult<std::num::NonZeroUsize> {
    CATALOG_READ_BYTES
        .get()
        .checked_mul(count)
        .and_then(std::num::NonZeroUsize::new)
        .ok_or_else(|| StorageError::internal("catalog metadata batch exceeds address space"))
}

fn collect_catalog_rows<Key, T: Clone>(
    names: &[Key],
    name_of: impl Fn(&Key) -> &TableName,
    page: SqlQueryPage,
    name_column: usize,
    decode: impl Fn(&SqlRow) -> StorageResult<T>,
) -> StorageResult<storage_types::Exact<Option<T>>> {
    if page.more || page.rows.len() > names.len() {
        return Err(StorageError::internal(
            "catalog batch exceeded its row or byte bound",
        ));
    }
    let mut results = (0..names.len()).map(|_| None).collect::<Vec<_>>();
    for row in page.rows {
        let name = text_column(&row, name_column)?;
        let value = decode(&row)?;
        place_value(
            names,
            &mut results,
            |candidate, _| name_of(candidate).as_ref() == name,
            value,
        )?;
    }
    storage_types::Exact::try_new(names.len(), results)
}

fn single_catalog_row(page: SqlQueryPage) -> StorageResult<Option<SqlRow>> {
    page.optional_row("catalog lookup returned multiple rows")
}

pub(crate) fn catalog_stamp_statement(engine: impl SqlLayout, name: &TableName) -> SqlStatement {
    let sql = crate::sql_template::sql_template!(engine,
        "SELECT id, catalog_revision FROM " ["tables"], " WHERE table_name = " {1},
        " AND table_status <> 'DELETING'",
    );
    SqlStatement::new(sql, vec![SqlValue::Text(name.to_string())])
}

/// The catalog columns of one bound table, in `decode_table` order.
pub(crate) const TABLE_COLUMNS: &str =
    "id, table_name, table_status, created_at, attribute_definitions, key_schema, max_indexers, \
     global_secondary_indexes, table_size_bytes, item_count, stream_specification, \
     deletion_protection_enabled, table_stream_duration_hours, gsi_blob, ttl_blob, \
     regional_binding_blob, stream_enabled_at, dynamodb_identity";
const TABLE_COLUMN_COUNT: usize = 18;

fn table_at_stamp_statement(
    engine: impl SqlLayout,
    name: &TableName,
    stamp: CatalogStamp,
) -> StorageResult<SqlStatement> {
    let revision = i64::try_from(stamp.revision.get())
        .map_err(|_| StorageError::internal("catalog revision overflow"))?;
    let id = uuid::Uuid::from_bytes(*stamp.history_id.as_ref()).to_string();
    let sql = format!(
        "SELECT {TABLE_COLUMNS} FROM {relation_tables} WHERE table_name = {} AND id = {} AND \
         catalog_revision = {} AND table_status <> 'DELETING'",
        engine.engine().placeholder(1),
        engine.engine().placeholder(2),
        engine.engine().placeholder(3),
        relation_tables = engine.relation_name("tables"),
    );
    Ok(SqlStatement::new(
        sql,
        vec![
            SqlValue::Text(name.to_string()),
            SqlValue::Text(id),
            SqlValue::Integer(revision),
        ],
    ))
}

impl<A: SqlAttempt, L: SqlLayout> ListingAttempt for SqlCatalogAttempt<'_, A, L> {
    async fn read_stream_entry(
        &mut self,
        name: &TableName,
    ) -> StorageResult<Option<storage_types::TableStreamIdentity>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let row = catalog
                .query_one(
                    SqlStatement::new(
                        format!(
                            "SELECT id, stream_enabled_at, dynamodb_identity FROM \
                             {relation_tables} WHERE table_name = {} AND stream_enabled = TRUE",
                            catalog.engine.engine().placeholder(1),
                            relation_tables = catalog.engine.relation_name("tables"),
                        ),
                        vec![SqlValue::Text(name.to_string())],
                    ),
                    catalog.catalog_lock.listing_protection(catalog.protection),
                )
                .await?;
            row.map(|row| decode_stream_identity(&row, 0)).transpose()
        })
    }

    async fn list_stream_page(
        &mut self,
        after: Option<&TableName>,
        limit: u32,
    ) -> StorageResult<CatalogStreamPage> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let mut binds = Vec::with_capacity(2);
            let after_clause = if let Some(after) = after {
                binds.push(SqlValue::Text(after.to_string()));
                format!(
                    "AND table_name > {}",
                    catalog.engine.engine().placeholder(1)
                )
            } else {
                String::new()
            };
            binds.push(SqlValue::Integer(i64::from(limit)));
            let sql = format!(
                "SELECT table_name, id, stream_enabled_at, dynamodb_identity FROM \
                 {relation_tables} WHERE stream_enabled = TRUE {after_clause} ORDER BY table_name \
                 LIMIT {}",
                catalog.engine.engine().placeholder(binds.len()),
                relation_tables = catalog.engine.relation_name("tables"),
            );
            let page = catalog
                .attempt
                .query(
                    SqlStatement::new(sql, binds),
                    catalog.catalog_lock.listing_protection(catalog.protection),
                    CATALOG_READ_BYTES,
                )
                .await?;
            let entries = page
                .rows
                .into_iter()
                .map(|row| {
                    let name = match row.value(ColumnIndex::new(0))? {
                        SqlValue::Text(name) => TableName::new(name),
                        _ => {
                            return Err(StorageError::internal(
                                "stream catalog name has invalid type",
                            ));
                        }
                    };
                    Ok((name, decode_stream_identity(&row, 1)?))
                })
                .collect::<StorageResult<Vec<_>>>()?;
            Ok(CatalogStreamPage {
                entries,
                more: page.more,
            })
        })
    }

    async fn list_name_page(
        &mut self,
        after: Option<&TableName>,
        limit: u32,
    ) -> StorageResult<CatalogNamePage> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let mut binds = Vec::with_capacity(2);
            let where_clause = if let Some(after) = after {
                binds.push(SqlValue::Text(after.to_string()));
                format!(
                    "WHERE table_name > {} AND table_status <> 'DELETING'",
                    catalog.engine.engine().placeholder(1)
                )
            } else {
                "WHERE table_status <> 'DELETING'".to_string()
            };
            binds.push(SqlValue::Integer(i64::from(limit)));
            let sql = format!(
                "SELECT table_name FROM {relation_tables} {where_clause} ORDER BY table_name \
                 LIMIT {}",
                catalog.engine.engine().placeholder(binds.len()),
                relation_tables = catalog.engine.relation_name("tables"),
            );
            let page = catalog
                .attempt
                .query(
                    SqlStatement::new(sql, binds),
                    catalog.catalog_lock.listing_protection(catalog.protection),
                    CATALOG_READ_BYTES,
                )
                .await?;
            let names = page
                .rows
                .into_iter()
                .map(|row| match row.value(ColumnIndex::new(0))? {
                    SqlValue::Text(name) => Ok(TableName::new(name)),
                    _ => Err(StorageError::internal(
                        "catalog name column has invalid type",
                    )),
                })
                .collect::<StorageResult<Vec<_>>>()?;
            Ok(CatalogNamePage {
                names,
                more: page.more,
            })
        })
    }
}

/// Install the one current catalog format before publishing a SQL store.
pub async fn initialize_catalog<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    attempt
        .execute(SqlStatement::new(render_catalog_schema(engine), vec![]))
        .await?;
    attempt
        .execute(crate::stream_label_clock_sql_statements::create_clock(
            engine,
        ))
        .await?;
    attempt
        .execute(SqlStatement::new(
            crate::sql_template::sql_template!(
                engine,
                "CREATE INDEX IF NOT EXISTS "["tables_stream_enabled_name"],
                " ON "["tables"],
                " (stream_enabled, table_name)"
            )
            .to_string(),
            vec![],
        ))
        .await?;
    attempt
        .execute(SqlStatement::new(render_table_jobs_schema(engine), vec![]))
        .await?;
    attempt
        .execute(SqlStatement::new(
            crate::sql_template::sql_template!(
                engine,
                "CREATE UNIQUE INDEX IF NOT EXISTS "["tables_active_name"],
                " ON "["tables"],
                " (table_name) WHERE table_status <> 'DELETING'"
            )
            .to_string(),
            vec![],
        ))
        .await?;
    Ok(())
}

fn render_catalog_schema(engine: impl SqlLayout) -> String {
    let text = engine.engine().text_type();
    let int = engine.engine().integer_type();
    let blob = engine.engine().blob_type();
    let boolean = engine
        .engine()
        .boolean_column("deletion_protection_enabled");
    let stream_boolean = engine.engine().boolean_column("stream_enabled");
    format!(
        "CREATE TABLE IF NOT EXISTS {relation_tables} (id {text} NOT NULL, table_name {text} NOT \
         NULL, table_status {text} NOT NULL, created_at {int} NOT NULL, attribute_definitions \
         {text} NOT NULL, key_schema {text} NOT NULL, max_indexers {int} NOT NULL, \
         global_secondary_indexes {text}, table_size_bytes {int} NOT NULL DEFAULT 0, item_count \
         {int} NOT NULL DEFAULT 0, stream_specification {text}, stream_enabled {stream_boolean}, \
         deletion_protection_enabled {boolean}, table_stream_duration_hours {int} NOT NULL \
         DEFAULT 72, gsi_blob {blob}, ttl_blob {blob}, regional_binding_blob {blob}, \
         stream_enabled_at {int}, dynamodb_identity {text}, external_cleanup_required {int} NOT \
         NULL DEFAULT 0 CHECK (external_cleanup_required IN (0, 1)), catalog_revision {int} NOT \
         NULL DEFAULT 1 CHECK (catalog_revision > 0), PRIMARY KEY (id)){}",
        engine.engine().table_suffix(),
        relation_tables = engine.relation_name("tables"),
    )
}

/// Job state that changes often stays out of the binding (W6 A15).
fn render_table_jobs_schema(engine: impl SqlLayout) -> String {
    let text = engine.engine().text_type();
    let blob = engine.engine().blob_type();
    format!(
        "CREATE TABLE IF NOT EXISTS {relation} (table_id {text} NOT NULL, job {text} NOT NULL, \
         state {blob} NOT NULL, PRIMARY KEY (table_id, job)){}",
        engine.engine().table_suffix(),
        relation = engine.relation_name("table_jobs"),
    )
}

pub(crate) fn decode_stamp(row: &SqlRow) -> StorageResult<CatalogStamp> {
    let id = uuid::Uuid::parse_str(text_column(row, 0)?)
        .map_err(|_| StorageError::internal("invalid catalog table incarnation"))?;
    Ok(CatalogStamp {
        history_id: TableHistoryId::from(id),
        revision: decode_revision(row, 1)?,
    })
}

fn decode_revision(row: &SqlRow, column: usize) -> StorageResult<NonZeroU64> {
    u64::try_from(integer_column(row, column)?)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| StorageError::internal("invalid catalog revision"))
}

// Historical DELETING rows are detached and owned by physical reclamation.
// A live, deleting table must remain in the unique name index until retirement.
const DELETE_PENDING: &str = "DELETE_PENDING";

pub(crate) fn live_catalog_status(status: &TableStatus) -> String {
    match status {
        TableStatus::Deleting => DELETE_PENDING.to_owned(),
        other => String::from(other),
    }
}

fn decode_catalog_status(status: &str) -> TableStatus {
    match status {
        DELETE_PENDING => TableStatus::Deleting,
        other => TableStatus::from(other),
    }
}

pub(crate) fn decode_table(row: &SqlRow) -> StorageResult<BoundTableInfo> {
    let id = uuid::Uuid::parse_str(text_column(row, 0)?)
        .map_err(|_| StorageError::internal("invalid catalog table incarnation"))?;
    let table_stream_duration = StreamRetentionDuration::try_from(integer_column(row, 12)?)
        .map_err(|_| StorageError::internal("invalid catalog stream duration"))?;
    let max_indexers = u8::try_from(integer_column(row, 6)?)
        .map_err(|_| StorageError::internal("invalid catalog max_indexers"))?;
    let info = StoredTableInfo {
        table_name: TableName::new(text_column(row, 1)?),
        table_status: decode_catalog_status(text_column(row, 2)?),
        created_at: TimestampMillis::from(integer_column(row, 3)?),
        attribute_definitions: required_json(row, 4)?,
        key_schema: required_json(row, 5)?,
        max_indexers: MaxIndexers::try_new(max_indexers)?,
        global_secondary_indexes: optional_json(row, 7)?,
        table_size_bytes: u64::try_from(integer_column(row, 8)?).unwrap_or_default(),
        item_count: u64::try_from(integer_column(row, 9)?).unwrap_or_default(),
        stream_specification: optional_json(row, 10)?,
        dynamodb_identity: optional_json(row, 17)?,
        stream_enabled_at: match row.value(ColumnIndex::new(16))? {
            SqlValue::Null => None,
            SqlValue::Integer(stamp) => Some(TimestampMillis::from_timestamp(*stamp)),
            _ => {
                return Err(StorageError::internal(
                    "catalog stream enable stamp has invalid type",
                ));
            }
        },
        deletion_protection_enabled: integer_column(row, 11)? != 0,
        table_stream_duration,
    };
    let gsis: StoredGsiBinding = optional_blob(row, 13)?.unwrap_or_default();
    let ttl =
        optional_blob::<storage_provider::TtlConfigRecord>(row, 14)?.map(|config| config.binding());
    let regional = optional_blob(row, 15)?.map(Arc::new);
    let binding = TableBinding {
        gsis: gsis.gsis.into(),
        gsi_high_water: gsis.high_water,
        ttl,
        regional,
        ..TableBinding::for_info(&info)
    };
    Ok(BoundTableInfo {
        history_id: TableHistoryId::from(id),
        info: Arc::new(info),
        binding,
    })
}

fn optional_blob<T: DeserializeOwned>(row: &SqlRow, index: usize) -> StorageResult<Option<T>> {
    match row.value(ColumnIndex::new(index))? {
        SqlValue::Null => Ok(None),
        SqlValue::Blob(bytes) => storage_serde::from_bytes(bytes).map(Some),
        _ => Err(StorageError::internal(
            "catalog binding column has invalid type",
        )),
    }
}

fn text_column(row: &SqlRow, index: usize) -> StorageResult<&str> {
    match row.value(ColumnIndex::new(index))? {
        SqlValue::Text(value) => Ok(value),
        _ => Err(StorageError::internal(
            "catalog text column has invalid type",
        )),
    }
}

fn integer_column(row: &SqlRow, index: usize) -> StorageResult<i64> {
    match row.value(ColumnIndex::new(index))? {
        SqlValue::Integer(value) => Ok(*value),
        _ => Err(StorageError::internal(
            "catalog integer column has invalid type",
        )),
    }
}

fn required_json<T: DeserializeOwned>(row: &SqlRow, index: usize) -> StorageResult<T> {
    serde_json::from_str(text_column(row, index)?)
        .map_err(|_| StorageError::internal("invalid required catalog JSON"))
}

fn optional_json<T: DeserializeOwned>(row: &SqlRow, index: usize) -> StorageResult<Option<T>> {
    match row.value(ColumnIndex::new(index))? {
        SqlValue::Null => Ok(None),
        SqlValue::Text(value)
            if value.trim().is_empty() || value.trim() == "null" || value.trim() == "\"null\"" =>
        {
            Ok(None)
        }
        SqlValue::Text(value) => serde_json::from_str(value)
            .map_err(|_| StorageError::internal("invalid optional catalog JSON")),
        _ => Err(StorageError::internal(
            "catalog JSON column has invalid type",
        )),
    }
}

fn decode_stream_identity(
    row: &crate::SqlRow,
    first: usize,
) -> StorageResult<storage_types::TableStreamIdentity> {
    let history_id = uuid::Uuid::parse_str(text_column(row, first)?)
        .map_err(|_| StorageError::internal("stream catalog identity is invalid"))?
        .into();
    let enabled_at = TimestampMillis::from_timestamp(integer_column(row, first + 1)?);
    Ok(storage_types::TableStreamIdentity {
        dynamodb_identity: optional_json(row, first + 2)?,
        history_id,
        enabled_at,
    })
}
