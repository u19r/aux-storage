//! One initialized SQL family store for all three native drivers.

use std::{future::Future, sync::Arc};

use futures::future::BoxFuture;
use storage_common::retry::retry_native_conflicts;
use storage_provider::{
    DYNAMO_WRITE_RETRY, DynamoPort, TableMetadataCache, TableUpdateTransaction,
};
use storage_types::{
    AttemptMode, AttemptPlan, AttemptRequest, Clock, DeadlineClass, StorageResult, SystemClock,
    TimestampMillis, UpdateTableRequest, UpdateTableResponse,
};

use super::{SqlAttempt as _, SqlBackend, catalog::SqlCatalogAttempt};

/// Transaction advisory lock key of schema setup ("auxschm").
pub(crate) const SCHEMA_SETUP_LOCK: i64 = 0x0061_7578_7363_686d;

#[derive(Clone)]
enum SchemaStep {
    CheckColumns,
    Ddl(String),
    Seed,
    Layout,
    StreamPositions,
}

struct CommittedAttempt<R> {
    result: R,
    ddl: Vec<crate::ddl::SqlDdl>,
    #[cfg(feature = "test-support")]
    projections: Vec<crate::ordered_index::OrderedWrite>,
}

pub struct SqlStore<B> {
    pub(crate) backend: Arc<B>,
    #[cfg(feature = "test-support")]
    pub(crate) delayed_indexes:
        Option<Arc<futures::lock::Mutex<crate::delayed_indexes_test_support::DelayedIndexWrites>>>,
    pub(crate) metadata_cache: Arc<TableMetadataCache>,
    pub(crate) clock: Arc<dyn Clock>,
    dynamodb_identity: Option<Arc<storage_types::MessagingIdentity>>,
    /// Set once by a single-table manager; shared by admitted copies.
    table_stamps: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) execution_wake: Option<Arc<storage_common::wake::WakeBoard>>,
    pub(crate) queue_wake: Option<Arc<queue_provider::WakeBoard>>,
    pub(crate) queue_catalog_hints: Arc<queue_provider::QueueCatalogHints>,
    pub(crate) admission: storage_common::native_admission::AttemptAdmission,
}

impl<B> Clone for SqlStore<B> {
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            #[cfg(feature = "test-support")]
            delayed_indexes: self.delayed_indexes.clone(),
            metadata_cache: Arc::clone(&self.metadata_cache),
            clock: Arc::clone(&self.clock),
            dynamodb_identity: self.dynamodb_identity.clone(),
            table_stamps: Arc::clone(&self.table_stamps),
            queue_wake: self.queue_wake.clone(),
            execution_wake: self.execution_wake.clone(),
            queue_catalog_hints: Arc::clone(&self.queue_catalog_hints),
            admission: self.admission.clone(),
        }
    }
}

impl<B> storage_common::native_admission::AdmittedStore for SqlStore<B> {
    fn admitted(&self, admission: storage_common::native_admission::AttemptAdmission) -> Self {
        Self {
            admission,
            ..self.clone()
        }
    }
}

impl<B: SqlBackend> SqlStore<B> {
    /// Publish a store only after every current SQL family format is ready.
    /// Each DDL statement, the seed rows, and the record layout are separate
    /// short transactions; a long one would stop the Postgres stream frontier
    /// of the whole database. Postgres serializes concurrent setups of one
    /// database statement by statement with a transaction advisory lock.
    pub async fn initialize_schema(
        backend: B,
        initial_stream_lineages: storage_types::InitialStreamLineages,
        regional: bool,
    ) -> StorageResult<Self> {
        let engine = backend.engine();
        let mut steps = crate::data_schema::schema_statements(engine, regional)
            .await?
            .into_iter()
            .map(SchemaStep::Ddl)
            .collect::<Vec<_>>();
        steps.extend([
            SchemaStep::CheckColumns,
            SchemaStep::Seed,
            SchemaStep::Layout,
        ]);
        if engine == crate::SqlEngine::Postgres {
            steps.push(SchemaStep::StreamPositions);
        }
        for step in steps {
            // Numbering reads in READ COMMITTED: when it must raise the offset,
            // it locks out writers and its next statement sees the writers
            // that finished while it waited.
            let mode = if matches!(step, SchemaStep::StreamPositions) {
                AttemptMode::ReadWriteItems
            } else {
                AttemptMode::ReadWrite
            };
            retry_native_conflicts(
                &SystemClock,
                DYNAMO_WRITE_RETRY,
                backend.attempt_deadlines(),
                AttemptPlan::new(mode, DeadlineClass::SchemaChange),
                |attempt_request| {
                    let step = step.clone();
                    backend.with_attempt(attempt_request, move |attempt| {
                        Box::pin(async move {
                            if engine == crate::SqlEngine::Postgres {
                                attempt
                                    .query(
                                        crate::SqlStatement::new(
                                            format!(
                                                "SELECT count(*) FROM (SELECT \
                                                 pg_advisory_xact_lock({SCHEMA_SETUP_LOCK})) AS \
                                                 locked"
                                            ),
                                            vec![],
                                        ),
                                        crate::ReadProtection::Snapshot,
                                        storage_provider::CATALOG_READ_BYTES,
                                    )
                                    .await?;
                            }
                            match step {
                                SchemaStep::CheckColumns => {
                                    let intents = crate::schema_columns::load_column_names(
                                        attempt,
                                        engine,
                                        "sys_pubsub_publish_intents",
                                    )
                                    .await?;
                                    if !intents.iter().any(|name| name == "after_position") {
                                        return Err(storage_types::StorageError::internal(
                                            "incompatible messaging schema, recreate the database",
                                        ));
                                    }
                                    let messages = crate::schema_columns::load_column_names(
                                        attempt,
                                        engine,
                                        "sys_queue_messages",
                                    )
                                    .await?;
                                    if !messages.iter().any(|name| name == "lease_id") {
                                        return Err(storage_types::StorageError::internal(
                                            "incompatible queue schema, recreate the database",
                                        ));
                                    }
                                    let columns = crate::schema_columns::load_column_names(
                                        attempt, engine, "tables",
                                    )
                                    .await?;
                                    if !columns.iter().any(|name| name == "dynamodb_identity") {
                                        attempt
                                            .execute(crate::SqlStatement::new(
                                                "ALTER TABLE tables ADD COLUMN dynamodb_identity \
                                                 TEXT",
                                                vec![],
                                            ))
                                            .await?;
                                    }
                                }
                                SchemaStep::Ddl(sql) => {
                                    attempt
                                        .execute(crate::SqlStatement::new(sql, vec![]))
                                        .await?;
                                }
                                SchemaStep::Seed => {
                                    crate::data_schema::seed_data_schema(
                                        attempt,
                                        engine,
                                        initial_stream_lineages,
                                    )
                                    .await?;
                                }
                                SchemaStep::StreamPositions => {
                                    crate::stream_allocation::initialize_postgres_positions(
                                        attempt,
                                    )
                                    .await?;
                                }
                                SchemaStep::Layout => {
                                    crate::infrastructure::layout::initialize_layout(
                                        attempt, engine,
                                    )
                                    .await?;
                                }
                            }
                            Ok(())
                        })
                    })
                },
            )
            .await?;
        }
        let queue_wake = match backend.engine() {
            crate::SqlEngine::Postgres => backend.queue_wake_board(),
            _ => Some(queue_provider::WakeBoard::local(
                storage_types::WakeFamily::Queue,
            )),
        };
        let execution_wake = (backend.engine() != crate::SqlEngine::Postgres)
            .then(|| storage_common::wake::WakeBoard::local(storage_types::WakeFamily::Execution));
        Ok(Self {
            backend: Arc::new(backend),
            #[cfg(feature = "test-support")]
            delayed_indexes: None,
            metadata_cache: Arc::new(TableMetadataCache::new()),
            dynamodb_identity: None,
            table_stamps: Arc::default(),
            clock: Arc::new(SystemClock),
            execution_wake,
            queue_wake,
            queue_catalog_hints: Arc::default(),
            admission: storage_common::native_admission::AttemptAdmission::Caller,
        })
    }

    /// Give native fault tests a second store with an independent metadata
    /// cache.
    #[cfg(feature = "fault-injection")]
    pub fn with_metadata_cache_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.metadata_cache = Arc::new(TableMetadataCache::with_ttl(ttl));
        self
    }

    /// Override time for this store; normal construction uses the system clock.
    #[must_use]
    pub fn with_dynamodb_identity(
        mut self,
        identity: Option<Arc<storage_types::MessagingIdentity>>,
    ) -> Self {
        self.dynamodb_identity = identity;
        self
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }
}

impl<B: SqlBackend> Clock for SqlStore<B> {
    fn now(&self) -> TimestampMillis {
        self.clock.now()
    }

    fn sleep(
        &self,
        duration: std::time::Duration,
    ) -> std::pin::Pin<Box<dyn Future<Output = StorageResult<()>> + Send + '_>> {
        self.clock.sleep(duration)
    }
}

impl<B: SqlBackend + 'static> storage_types::AttemptDeadlineSource for SqlStore<B> {
    fn attempt_deadlines(&self) -> storage_types::AttemptDeadlines {
        self.backend.attempt_deadlines()
    }
}

impl<B: SqlBackend + 'static> DynamoPort for SqlStore<B> {
    fn dynamodb_identity(&self) -> Option<Arc<storage_types::MessagingIdentity>> {
        self.dynamodb_identity.clone()
    }

    type PreparedWrites = crate::write_preparation::SqlPreparedWrites;
    fn prepare_put_items(
        &self,
        items: &[&storage_provider::BoundPutItem],
    ) -> StorageResult<Self::PreparedWrites> {
        Self::PreparedWrites::try_new(self.backend.engine(), items)
    }

    type Attempt<'native>
        = SqlCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn clock(&self) -> Arc<dyn Clock> {
        Arc::clone(&self.clock)
    }

    fn native_transaction_byte_limit(
        &self,
    ) -> infrastructure_provider::physical_store::NativeTransactionByteLimit {
        infrastructure_provider::physical_store::NativeTransactionByteLimit::Unknown
    }

    fn metadata_cache(&self) -> Arc<TableMetadataCache> {
        Arc::clone(&self.metadata_cache)
    }

    fn with_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<R>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let request = request.with_default_scope(storage_types::AttemptScope::Data);
        let backend = Arc::clone(&self.backend);
        let engine = backend.engine();
        let has_table_stamps = self.table_stamps.load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "test-support")]
        let delayed_indexes = self.delayed_indexes.clone();
        let attempt = async move {
            #[cfg(feature = "test-support")]
            let mut delayed = match &delayed_indexes {
                Some(state) => Some(state.lock().await),
                None => None,
            };
            #[cfg(feature = "test-support")]
            let is_delayed = delayed.as_ref().is_some_and(|state| state.is_paused);
            #[cfg(feature = "test-support")]
            let has_pending_indexes = delayed
                .as_ref()
                .is_some_and(|state| !state.batches.is_empty());
            let complete_write = request.scope == storage_types::AttemptScope::ItemWrite;
            if complete_write {
                request.mode.require_write()?;
            }
            let committed = backend
                .with_attempt(request, move |native| {
                    Box::pin(async move {
                        let mut attempt = if complete_write {
                            SqlCatalogAttempt::new_complete_write(native, engine, request)
                        } else {
                            SqlCatalogAttempt::new(native, engine, request)
                        };
                        attempt.has_table_stamps = has_table_stamps;
                        #[cfg(feature = "test-support")]
                        {
                            attempt.is_index_publication_delayed = is_delayed;
                            attempt.has_pending_index_publication = has_pending_indexes;
                        }
                        let result = step(&mut attempt).await?;
                        // Keep the schema futures out of ordinary reads and
                        // writes. Only a staged schema change needs a separate
                        // allocation.
                        if !attempt.layout_ddl.is_empty() {
                            Box::pin(attempt.flush_layout_ddl()).await?;
                        }
                        Ok(CommittedAttempt {
                            result,
                            ddl: attempt.deferred_ddl,
                            #[cfg(feature = "test-support")]
                            projections: attempt.delayed_index_writes,
                        })
                    })
                })
                .await?;
            #[cfg(feature = "test-support")]
            if let Some(state) = delayed.as_mut()
                && !committed.projections.is_empty()
            {
                state.batches.push(committed.projections);
            }
            if !committed.ddl.is_empty() {
                Box::pin(Self::execute_deferred_ddl(&backend, committed.ddl)).await?;
            }
            Ok(committed.result)
        };
        self.admission.settle(request, attempt)
    }

    async fn update_table_once(
        &self,
        attempt_request: AttemptRequest,
        request: UpdateTableRequest,
        captured_at: TimestampMillis,
        bindings: storage_provider::RequestTableBindings,
    ) -> StorageResult<UpdateTableResponse> {
        let backend = Arc::clone(&self.backend);
        let engine = backend.engine();
        let attempt = async move {
            backend
                .with_attempt(attempt_request, move |native| {
                    Box::pin(async move {
                        let mut attempt = SqlCatalogAttempt::new(native, engine, attempt_request);
                        if attempt_request.mode == AttemptMode::ReadWriteItems {
                            attempt
                                .take_exclusive_catalog_lock(&request.table_name.catalog_name())
                                .await?;
                        }
                        let (_, response) = attempt
                            .execute_table_update(&request, captured_at, &bindings)
                            .await?
                            .into_result()?;
                        attempt.flush_layout_ddl().await?;
                        Ok(response)
                    })
                })
                .await
        };
        self.admission.settle(attempt_request, attempt).await
    }
}

impl<B: SqlBackend> storage_common::native_admission::NativeAttemptSource for SqlStore<B> {
    fn bind_work_limits(&self, limits: storage_types::NativeWorkLimits) -> StorageResult<()> {
        self.backend.bind_work_limits(limits)
    }

    fn bind_table_stamps(&self) {
        self.table_stamps
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn attempt_capacity(&self) -> StorageResult<storage_types::NativeAttemptCapacity> {
        self.backend.attempt_capacity()
    }

    fn durability_health(&self) -> Option<storage_common::durability::DurabilityHealth> {
        self.backend.durability_health()
    }
}
