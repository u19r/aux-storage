//! One KV queue attempt shared by catalog and message operations.

use std::{future::Future, num::NonZeroU32, sync::Arc};

use futures::future::BoxFuture;
use queue_provider::{
    MessageId, QueueAttempt, QueueCatalogCheck, QueueCatalogRecord, QueueDueBatch, QueueDueMark,
    QueueDueRequest, QueueIncarnation, QueueMessageRecord, QueueMessageState, QueuePort, WakeBoard,
    WakeSlot, finish_queue_catalog_check, stale_queue_catalog,
};
use storage_types::{AttemptRequest, ReadProtection, StorageError, StorageResult, TimestampMillis};

use crate::{
    KvAttempt, KvBackend, KvStore,
    catalog::KvCatalogAttempt,
    queue_catalog,
    queue_message::{self, Checked},
};

/// See `KvCatalogAttempt::queue_absence`.
pub(crate) struct CheckedAbsence {
    pub(crate) incarnation: QueueIncarnation,
    pub(crate) present: Vec<(MessageId, bool)>,
}

/// The hinted row, read with no lock in the same wave as a message read;
/// nothing is read without a pending row.
async fn read_checked_row<A: KvAttempt>(
    native: &A,
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Option<QueueCatalogRecord>> {
    match check {
        Some(expected) => {
            queue_catalog::read_queue_by_name(
                native,
                ReadProtection::Snapshot,
                &expected.queue.queue_name,
            )
            .await
        }
        None => Ok(None),
    }
}

impl<A: KvAttempt> KvCatalogAttempt<'_, A> {
    /// The result of a first message read that carried the pending row's
    /// check (W7-H). A moved row refreshes the hint and fails the attempt
    /// with a transaction conflict; `QueuePort::run` retries it, and the
    /// refreshed hint serves the retry.
    fn finish_merged_read<T>(
        &self,
        check: Option<&QueueCatalogRecord>,
        read: StorageResult<Checked<T>>,
    ) -> StorageResult<T> {
        match read? {
            Checked::Read(value) => Ok(value),
            Checked::Moved(current) => {
                let expected = check
                    .ok_or_else(|| StorageError::internal("KV queue read moved without a check"))?;
                self.queue_catalog
                    .observe(&expected.queue.queue_name, current.as_deref());
                Err(stale_queue_catalog())
            }
        }
    }

    /// The result of a read that ran with the pending row's read.
    fn finish_checked_read<T>(
        &self,
        check: Option<Arc<QueueCatalogRecord>>,
        current: StorageResult<Option<QueueCatalogRecord>>,
        read: StorageResult<T>,
    ) -> StorageResult<T> {
        let Some(expected) = check else {
            return read;
        };
        let current = current?;
        if current.as_ref() != Some(expected.as_ref()) {
            self.queue_catalog
                .observe(&expected.queue.queue_name, current.as_ref());
            return Err(stale_queue_catalog());
        }
        read
    }

    /// Reads a pending row that no message read verified. `Ok(false)`: the
    /// row differs and the hint is dropped.
    pub(crate) async fn verify_pending_queue_catalog(&mut self) -> StorageResult<bool> {
        let Some(expected) = self.queue_catalog.take_pending() else {
            return Ok(true);
        };
        let current = read_checked_row(&*self.attempt, Some(&expected)).await?;
        if current.as_ref() == Some(expected.as_ref()) {
            return Ok(true);
        }
        self.queue_catalog
            .observe(&expected.queue.queue_name, current.as_ref());
        Ok(false)
    }
}

impl<A: KvAttempt> QueueAttempt for KvCatalogAttempt<'_, A> {
    queue_provider::queue_catalog_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate]
    );

    async fn read_queue_name_cooldown(
        &mut self,
        name: &str,
    ) -> StorageResult<Option<queue_provider::QueueNameCooldown>> {
        queue_catalog::read_queue_name_cooldown(self.attempt, name).await
    }
    async fn read_queue_name_cooldown_page(
        &mut self,
        limit: NonZeroU32,
    ) -> StorageResult<Vec<queue_provider::QueueNameCooldown>> {
        queue_catalog::read_queue_name_cooldown_page(self.attempt, limit).await
    }
    async fn write_queue_name_cooldown(
        &mut self,
        cooldown: queue_provider::QueueNameCooldown,
    ) -> StorageResult<()> {
        queue_catalog::write_queue_name_cooldown(self.attempt, cooldown).await
    }
    async fn delete_queue_name_cooldowns(
        &mut self,
        cooldowns: Vec<queue_provider::QueueNameCooldown>,
    ) -> StorageResult<()> {
        queue_catalog::delete_queue_name_cooldowns(self.attempt, cooldowns).await
    }

    async fn read_queue_retention_changes(
        &mut self,
        incarnation: QueueIncarnation,
        versions: Vec<u64>,
    ) -> StorageResult<storage_types::Exact<Option<queue_provider::QueueRetentionChange>>> {
        crate::queue_retention::read_changes(self.attempt, incarnation, versions).await
    }
    async fn store_queue_retention_change(
        &mut self,
        change: queue_provider::QueueRetentionChange,
    ) -> StorageResult<()> {
        crate::queue_retention::store_change(self.attempt, change).await
    }
    async fn read_expired_queue_retention_changes(
        &mut self,
        before: TimestampMillis,
        limit: NonZeroU32,
    ) -> StorageResult<Vec<queue_provider::QueueRetentionChange>> {
        crate::queue_retention::read_expired(self.attempt, before, limit).await
    }
    async fn delete_queue_retention_changes(
        &mut self,
        changes: Vec<queue_provider::QueueRetentionChange>,
    ) -> StorageResult<()> {
        crate::queue_retention::delete_changes(self.attempt, changes).await
    }

    async fn read_queue_by_name(
        &mut self,
        name: &str,
        protection: ReadProtection,
    ) -> StorageResult<Option<QueueCatalogRecord>> {
        let current = queue_catalog::read_queue_by_name(self.attempt, protection, name).await?;
        self.queue_catalog
            .check_explicit_read(name, current.as_ref())?;
        Ok(current)
    }

    async fn read_queue_for_messages(
        &mut self,
        name: &str,
    ) -> StorageResult<Option<QueueCatalogRecord>> {
        // One read version covers this read and the message reads.
        self.queue_catalog
            .read_for_messages(name, false, || {
                queue_catalog::read_queue_by_name(&*self.attempt, ReadProtection::Snapshot, name)
            })
            .await
    }

    fn write_queue_record(
        &mut self,
        record: QueueCatalogRecord,
        expected: Option<QueueIncarnation>,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        self.queue_catalog.forget(&record.queue.queue_name);
        queue_catalog::write_queue_record(self.attempt, record, expected)
    }

    fn delete_queue_record(
        &mut self,
        record: QueueCatalogRecord,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        self.queue_catalog.forget(&record.queue.queue_name);
        queue_catalog::delete_queue_record(self.attempt, record)
    }

    async fn read_due_messages(
        &mut self,
        request: &QueueDueRequest<'_>,
    ) -> StorageResult<QueueDueBatch> {
        let check = self.queue_catalog.take_pending();
        let read =
            queue_message::read_due_messages(&mut *self.attempt, request, check.as_deref()).await;
        self.finish_merged_read(check.as_deref(), read)
    }

    async fn read_due_head(
        &mut self,
        incarnation: QueueIncarnation,
        has_message_groups: bool,
    ) -> StorageResult<Vec<QueueDueMark>> {
        let check = self.queue_catalog.take_pending();
        let read = queue_message::read_due_head(
            &*self.attempt,
            incarnation,
            has_message_groups,
            check.as_deref(),
        )
        .await;
        self.finish_merged_read(check.as_deref(), read)
    }

    async fn read_messages_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> StorageResult<storage_types::Exact<Option<QueueMessageRecord>>> {
        let check = self.queue_catalog.take_pending();
        let read =
            queue_message::read_messages_by_id(&*self.attempt, incarnation, &ids, check.as_deref())
                .await;
        self.finish_merged_read(check.as_deref(), read)
    }

    async fn read_message_states_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> StorageResult<storage_types::Exact<Option<QueueMessageState>>> {
        let check = self.queue_catalog.take_pending();
        let read = queue_message::read_message_states_by_id(
            &*self.attempt,
            incarnation,
            &ids,
            check.as_deref(),
        )
        .await;
        self.finish_merged_read(check.as_deref(), read)
    }

    async fn insert_messages(&mut self, records: Vec<QueueMessageRecord>) -> StorageResult<()> {
        let absence = self.queue_absence.take();
        if records.is_empty() {
            // A pending check stays for the next read or the end of the
            // attempt.
            return Ok(());
        }
        let check = self.queue_catalog.take_pending();
        if check.is_none()
            && let Some(absence) = absence
            && let Some(answer) =
                queue_message::checked_absence(&records, absence.incarnation, &absence.present)
        {
            answer?;
            return queue_message::stage_inserts(
                self.attempt,
                records,
                crate::KvWriteConflicts::All,
            );
        }
        let absent = queue_message::require_absent(self.attempt, &records, check.as_deref()).await;
        let conflicts = self.finish_merged_read(check.as_deref(), absent)?;
        queue_message::stage_inserts(self.attempt, records, conflicts)
    }

    fn write_message_states(
        &mut self,
        changes: Vec<(QueueMessageState, QueueMessageState)>,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        std::future::ready(queue_message::write_message_states(self.attempt, changes))
    }

    fn delete_messages(
        &mut self,
        states: Vec<QueueMessageState>,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        std::future::ready(queue_message::delete_messages(self.attempt, states))
    }

    async fn read_queue_count_records(
        &mut self,
        incarnation: QueueIncarnation,
        has_message_groups: bool,
        captured_at: TimestampMillis,
        scan_limit: queue_provider::QueueCountLimits,
    ) -> StorageResult<Vec<queue_provider::QueueMessageCountRecord>> {
        let check = self.queue_catalog.take_pending();
        let native = &*self.attempt;
        let (current, read) = futures::join!(
            read_checked_row(native, check.as_deref()),
            queue_message::read_queue_count_records(
                native,
                incarnation,
                has_message_groups,
                captured_at,
                scan_limit
            ),
        );
        self.finish_checked_read(check, current, read)
    }

    fn read_cleanup_states(
        &mut self,
        addresses: Vec<queue_provider::QueueCleanupCursor>,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<QueueMessageState>>>> + Send
    {
        queue_message::read_cleanup_states(self.attempt, addresses, protection)
    }

    fn stage_queue_wake(&mut self, slot: WakeSlot) -> StorageResult<()> {
        if !self.queue_wakes.insert(slot) {
            return Ok(());
        }
        if !matches!(
            self.attempt.backend_engine(),
            storage_common::diagnostics::NativeEngine::FoundationDb
        ) {
            return Ok(());
        }
        // Blind atomic write: no read, no read conflict; the stamp makes every
        // commit a new value, so a watch can never miss an A-B-A change.
        self.attempt.native_stage_versionstamped_value(
            super::key_layout::wake_key(slot.index()),
            vec![0; 10],
            0,
        )
    }
}

impl<B: KvBackend + 'static> QueuePort for KvStore<B> {
    type Attempt<'native>
        = KvCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn shared_clock(&self) -> Arc<dyn storage_types::Clock> {
        Arc::clone(&self.clock)
    }

    fn queue_wake_board(&self) -> Option<Arc<WakeBoard>> {
        self.queue_wake.clone()
    }

    async fn with_attempt<R, F>(&self, request: AttemptRequest, step: F) -> StorageResult<R>
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        self.run_queue_attempt(request, step, false)
            .await
            .map(|(value, _)| value)
    }

    fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        self.run_queue_attempt(request, step, true)
    }
}

impl<B: KvBackend + 'static> KvStore<B> {
    fn run_queue_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
        receipt: bool,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut KvCatalogAttempt<'native, B::Attempt>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let board = self.queue_wake.clone();
        let hints = Arc::clone(&self.queue_catalog_hints);
        let clock = Arc::clone(&self.clock);
        // The board is told after commit and before the permit is released.
        let backend = Arc::clone(&self.backend);
        let attempt = async move {
            let staged = queue_provider::StagedWakes::default();
            let body_staged = staged.clone();
            let detach = board.as_ref().is_some_and(|board| board.records_commits());
            let native_attempt = async move {
                run_native_queue_attempt(&*backend, request, receipt, move |native| {
                    Box::pin(async move {
                        let mut attempt =
                            KvCatalogAttempt::new(native, request.mode.read_protection());
                        attempt.queue_catalog = QueueCatalogCheck::new(hints, clock.now());
                        let result = step(&mut attempt).await;
                        // A row that no read verified is read before the
                        // attempt returns; a stale row overrides the
                        // operation's outcome.
                        let result = finish_queue_catalog_check(
                            result,
                            attempt.verify_pending_queue_catalog().await,
                        )?;
                        body_staged.store(attempt.queue_wakes.take());
                        Ok(result)
                    })
                })
                .await
            };
            staged
                .publish_after(
                    board,
                    detach,
                    |error| StorageError::internal(&error),
                    native_attempt,
                )
                .await
        };
        self.admission.settle(request, attempt)
    }
}

async fn run_native_queue_attempt<B, R, F>(
    backend: &B,
    request: AttemptRequest,
    receipt: bool,
    step: F,
) -> StorageResult<(R, storage_types::NativeCommit)>
where
    B: KvBackend,
    R: Send + 'static,
    F: for<'a> FnOnce(&'a mut B::Attempt) -> BoxFuture<'a, StorageResult<R>> + Send + 'static,
{
    if receipt {
        backend.with_committed_attempt(request, step).await
    } else {
        backend
            .with_attempt(request, step)
            .await
            .map(|value| (value, Default::default()))
    }
}
