//! One SQL queue attempt shared by catalog and message operations.

use std::{future::Future, num::NonZeroU32, sync::Arc};

use futures::future::BoxFuture;
use queue_provider::{
    MessageId, QueueAttempt, QueueCatalogCheck, QueueCatalogRecord, QueueDueBatch, QueueDueMark,
    QueueDueRequest, QueueIncarnation, QueueMessageRecord, QueueMessageState, QueuePort,
    StagedWakes, WakeBoard, WakeSlot, finish_queue_catalog_check, stale_queue_catalog,
};
use storage_types::{AttemptRequest, ReadProtection, StorageError, StorageResult, TimestampMillis};

use crate::{
    SqlAttempt, SqlBackend, SqlLayout, SqlStore,
    catalog::{SqlCatalogAttempt, SqlDynamoCount},
    queue_catalog,
    queue_catalog_check::{CatalogCheck, CheckedSqlAttempt},
    queue_message,
};

impl<A: SqlAttempt, L: SqlLayout> SqlCatalogAttempt<'_, A, L> {
    fn finish_checked_read<T>(
        &mut self,
        check: CatalogCheck,
        read: StorageResult<T>,
    ) -> StorageResult<T> {
        match check {
            CatalogCheck::None => read,
            CatalogCheck::Pending(expected) => {
                self.queue_catalog.keep_pending(expected);
                read
            }
            CatalogCheck::Read { expected, matches } => {
                if matches {
                    read
                } else {
                    self.queue_catalog.forget(&expected.queue.queue_name);
                    Err(stale_queue_catalog())
                }
            }
        }
    }

    /// Reads a pending row that no message read verified. `Ok(false)`: the
    /// row differs and the hint is dropped.
    async fn verify_pending_queue_catalog(&mut self) -> StorageResult<bool> {
        let Some(expected) = self.queue_catalog.take_unread() else {
            return Ok(true);
        };
        let current = queue_catalog::read_queue_by_name(
            self.attempt,
            self.engine,
            ReadProtection::Snapshot,
            &expected.queue.queue_name,
        )
        .await?;
        if current.as_ref() == Some(expected.as_ref()) {
            return Ok(true);
        }
        self.queue_catalog.forget(&expected.queue.queue_name);
        Ok(false)
    }
}

impl<A: SqlAttempt, L: SqlLayout> QueueAttempt for SqlCatalogAttempt<'_, A, L> {
    queue_provider::queue_catalog_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate, engine]
    );

    async fn read_queue_name_cooldown(
        &mut self,
        name: &str,
    ) -> StorageResult<Option<queue_provider::QueueNameCooldown>> {
        queue_catalog::read_queue_name_cooldown(self.attempt, self.engine, name).await
    }
    async fn read_queue_name_cooldown_page(
        &mut self,
        limit: NonZeroU32,
    ) -> StorageResult<Vec<queue_provider::QueueNameCooldown>> {
        queue_catalog::read_queue_name_cooldown_page(self.attempt, self.engine, limit).await
    }
    async fn write_queue_name_cooldown(
        &mut self,
        cooldown: queue_provider::QueueNameCooldown,
    ) -> StorageResult<()> {
        queue_catalog::write_queue_name_cooldown(self.attempt, self.engine, cooldown).await
    }
    async fn delete_queue_name_cooldowns(
        &mut self,
        cooldowns: Vec<queue_provider::QueueNameCooldown>,
    ) -> StorageResult<()> {
        queue_catalog::delete_queue_name_cooldowns(self.attempt, self.engine, cooldowns).await
    }

    async fn read_queue_retention_changes(
        &mut self,
        incarnation: QueueIncarnation,
        versions: Vec<u64>,
    ) -> StorageResult<storage_types::Exact<Option<queue_provider::QueueRetentionChange>>> {
        crate::queue_retention::read_changes(self.attempt, self.engine, incarnation, versions).await
    }
    async fn store_queue_retention_change(
        &mut self,
        change: queue_provider::QueueRetentionChange,
    ) -> StorageResult<()> {
        crate::queue_retention::store_change(self.attempt, self.engine, change).await
    }
    async fn read_expired_queue_retention_changes(
        &mut self,
        before: TimestampMillis,
        limit: NonZeroU32,
    ) -> StorageResult<Vec<queue_provider::QueueRetentionChange>> {
        crate::queue_retention::read_expired(self.attempt, self.engine, before, limit).await
    }
    async fn delete_queue_retention_changes(
        &mut self,
        changes: Vec<queue_provider::QueueRetentionChange>,
    ) -> StorageResult<()> {
        crate::queue_retention::delete_changes(self.attempt, self.engine, changes).await
    }

    async fn read_queue_by_name(
        &mut self,
        name: &str,
        protection: ReadProtection,
    ) -> StorageResult<Option<QueueCatalogRecord>> {
        let current =
            queue_catalog::read_queue_by_name(self.attempt, self.engine, protection, name).await?;
        self.queue_catalog
            .check_explicit_read(name, current.as_ref())?;
        Ok(current)
    }

    async fn read_queue_for_messages(
        &mut self,
        name: &str,
    ) -> StorageResult<Option<QueueCatalogRecord>> {
        // Each Postgres statement has its own snapshot, so a purge can commit
        // between this read and the message read: check a cold row there too.
        let recheck = matches!(self.engine.engine(), crate::SqlEngine::Postgres);
        self.queue_catalog
            .read_for_messages(name, recheck, || {
                queue_catalog::read_queue_by_name(
                    self.attempt,
                    self.engine,
                    ReadProtection::Snapshot,
                    name,
                )
            })
            .await
    }

    fn write_queue_record(
        &mut self,
        record: QueueCatalogRecord,
        expected: Option<QueueIncarnation>,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        self.queue_catalog.forget(&record.queue.queue_name);
        queue_catalog::write_queue_record(self.attempt, self.engine, record, expected)
    }

    fn delete_queue_record(
        &mut self,
        record: QueueCatalogRecord,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        self.queue_catalog.forget(&record.queue.queue_name);
        queue_catalog::delete_queue_record(self.attempt, self.engine, record)
    }

    async fn read_due_messages(
        &mut self,
        request: &QueueDueRequest<'_>,
    ) -> StorageResult<QueueDueBatch> {
        let mut native = CheckedSqlAttempt::new(
            &mut *self.attempt,
            self.engine,
            self.queue_catalog.take_pending(),
        );
        let read = queue_message::read_due_messages(&mut native, self.engine, request).await;
        let check = native.finish();
        self.finish_checked_read(check, read)
    }

    async fn read_due_head(
        &mut self,
        incarnation: QueueIncarnation,
        _has_message_groups: bool,
    ) -> StorageResult<Vec<QueueDueMark>> {
        let mut native = CheckedSqlAttempt::new(
            &mut *self.attempt,
            self.engine,
            self.queue_catalog.take_pending(),
        );
        let read = queue_message::read_due_head(&mut native, self.engine, incarnation).await;
        let check = native.finish();
        self.finish_checked_read(check, read)
    }

    async fn read_messages_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> StorageResult<storage_types::Exact<Option<QueueMessageRecord>>> {
        let mut native = CheckedSqlAttempt::new(
            &mut *self.attempt,
            self.engine,
            self.queue_catalog.take_pending(),
        );
        let read =
            queue_message::read_messages_by_id(&mut native, self.engine, incarnation, ids).await;
        let check = native.finish();
        self.finish_checked_read(check, read)
    }

    async fn read_message_states_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> StorageResult<storage_types::Exact<Option<QueueMessageState>>> {
        let mut native = CheckedSqlAttempt::new(
            &mut *self.attempt,
            self.engine,
            self.queue_catalog.take_pending(),
        );
        let read =
            queue_message::read_message_states_by_id(&mut native, self.engine, incarnation, ids)
                .await;
        let check = native.finish();
        self.finish_checked_read(check, read)
    }

    async fn insert_messages(&mut self, records: Vec<QueueMessageRecord>) -> StorageResult<()> {
        // A pubsub attempt on Postgres carries the message writes with
        // its COMMIT (W3 C8); every other attempt writes them now.
        if self.carries_writes_to_commit() {
            for statement in queue_message::insert_statements(self.engine, records)? {
                self.stage_pubsub_write(statement, SqlDynamoCount::ExactlyOne)?;
            }
            return Ok(());
        }
        queue_message::insert_messages(self.attempt, self.engine, records).await
    }

    async fn write_message_states(
        &mut self,
        changes: Vec<(QueueMessageState, QueueMessageState)>,
    ) -> StorageResult<()> {
        queue_message::write_message_states(self.attempt, self.engine, changes).await
    }

    async fn delete_messages(&mut self, states: Vec<QueueMessageState>) -> StorageResult<()> {
        queue_message::delete_messages(self.attempt, self.engine, states).await
    }

    async fn read_queue_count_records(
        &mut self,
        incarnation: QueueIncarnation,
        _has_message_groups: bool,
        captured_at: TimestampMillis,
        scan_limit: queue_provider::QueueCountLimits,
    ) -> StorageResult<Vec<queue_provider::QueueMessageCountRecord>> {
        let mut native = CheckedSqlAttempt::new(
            &mut *self.attempt,
            self.engine,
            self.queue_catalog.take_pending(),
        );
        let read = queue_message::read_queue_count_records(
            &mut native,
            self.engine,
            incarnation,
            captured_at,
            scan_limit,
        )
        .await;
        let check = native.finish();
        self.finish_checked_read(check, read)
    }

    fn read_cleanup_states(
        &mut self,
        addresses: Vec<queue_provider::QueueCleanupCursor>,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<QueueMessageState>>>> + Send
    {
        queue_message::read_cleanup_states(self.attempt, self.engine, addresses, protection)
    }

    fn stage_queue_wake(&mut self, slot: WakeSlot) -> StorageResult<()> {
        self.queue_wakes.insert(slot);
        Ok(())
    }
}

impl<B: SqlBackend + 'static> SqlStore<B> {
    pub(crate) fn with_queue_wake_attempt<R>(
        &self,
        request: AttemptRequest,
        step: impl for<'native> FnOnce(
            &'native mut B::Attempt,
            crate::SqlEngine,
            StagedWakes,
        ) -> BoxFuture<'native, StorageResult<R>>
        + Send
        + 'static,
    ) -> impl Future<Output = StorageResult<R>> + Send
    where
        R: Send + 'static,
    {
        let board = self.queue_wake.clone();
        let backend = Arc::clone(&self.backend);
        let engine = backend.engine();
        let staged = StagedWakes::default();
        let body_staged = staged.clone();
        let attempt = async move {
            backend
                .with_attempt(request, move |native| step(native, engine, body_staged))
                .await
        };
        self.admission.settle(
            request,
            staged.publish_after(
                board,
                cfg!(any(
                    feature = "sqlite",
                    feature = "turso",
                    feature = "postgres"
                )),
                |_| StorageError::internal("queue attempt task was cancelled"),
                attempt,
            ),
        )
    }
}

impl<B: SqlBackend + 'static> QueuePort for SqlStore<B> {
    type Attempt<'native>
        = SqlCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn shared_clock(&self) -> Arc<dyn storage_types::Clock> {
        Arc::clone(&self.clock)
    }

    fn queue_wake_board(&self) -> Option<Arc<WakeBoard>> {
        self.queue_wake.clone()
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
        let hints = Arc::clone(&self.queue_catalog_hints);
        let clock = Arc::clone(&self.clock);
        self.with_queue_wake_attempt(request, move |native, engine, staged| {
            Box::pin(async move {
                let mut attempt = SqlCatalogAttempt::new(native, engine, request);
                attempt.queue_catalog = QueueCatalogCheck::new(hints, clock.now());
                let result = step(&mut attempt).await;
                let result = finish_queue_catalog_check(
                    result,
                    attempt.verify_pending_queue_catalog().await,
                )?;
                staged.store(attempt.queue_wakes.take());
                Ok(result)
            })
        })
    }
}
