//! One shared expiration executor over physical catalog, index, and progress
//! ports.

use std::{future::Future, sync::Arc};

use storage_common::TtlIndexWrite;
use storage_types::{
    BoundTableInfo, StorageError, StorageResult, TimestampMillis,
    maintenance::{MaintenanceKind, StepResult, TargetIncarnation, TaskProgress},
};

use super::{
    ExpirationAttemptState, ExpirationCurrentObservation, ExpirationCurrentRead,
    ExpirationDeletionBatch, ExpirationEffectPolicy, ExpirationIndexLocator, ExpirationPageWrite,
    ExpirationProgress, ExpirationProgressWrite, ExpirationScanPage, ExpirationScanRead,
    ExpirationTarget, ExpirationTargetRead, ExpirationTransaction, OrdinaryExpiration,
    read_expiration_candidates_in_attempt, read_expiration_target_in_attempt,
};
use crate::{
    CatalogAttempt, ItemReadAttempt, ItemWriteAttempt, ListingAttempt, TtlPolicyAttempt,
    maintenance::MaintenancePort,
};

#[doc(hidden)]
#[macro_export]
macro_rules! receipt_cleanup_attempt_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            /// Read up to `limit` receipts strictly after `after`, in token order.
            fn scan_transact_receipts(
                &mut self, after: Option<&str>, limit: ::std::num::NonZeroU32,
            ) -> Vec<$crate::maintenance::TransactReceiptRow>
                => guarded_await transact_write::scan_receipts(native, after, limit);

            /// Delete each receipt whose stored bytes still equal the scanned bytes.
            fn delete_transact_receipts(&mut self, receipts: &[$crate::maintenance::TransactReceiptRow])
                -> () => guarded_await transact_write::delete_receipts(native, receipts);
        }
    };
}

pub trait ExpirationPort:
    CatalogAttempt
    + TtlPolicyAttempt
    + ListingAttempt
    + ItemReadAttempt
    + ItemWriteAttempt
    + MaintenancePort
{
    fn scan_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        read: &ExpirationScanRead,
    ) -> impl Future<Output = StorageResult<(Vec<ExpirationIndexLocator>, bool)>> + Send;

    fn delete_expiration_index(
        &mut self,
        table: &BoundTableInfo,
        writes: impl Iterator<Item = TtlIndexWrite> + Send,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    receipt_cleanup_attempt_methods!([infrastructure_provider::declare_native_attempt_methods]());
}

pub struct ExpirationAttempt<'a, P: ExpirationPort, S = OrdinaryExpiration> {
    pub(super) bindings: crate::RequestTableBindings,
    pub(super) admission: S,
    pub(super) port: &'a mut P,
    pub(super) state: ExpirationAttemptState,
    progress_fence: Option<crate::maintenance::ProgressFence>,
}

impl<'a, P: ExpirationPort> ExpirationAttempt<'a, P> {
    pub fn new(port: &'a mut P, bindings: crate::RequestTableBindings) -> Self {
        Self {
            bindings,
            port,
            admission: OrdinaryExpiration,
            state: ExpirationAttemptState::default(),
            progress_fence: None,
        }
    }
}

impl<'a, P: ExpirationPort, S: ExpirationEffectPolicy<P>> ExpirationAttempt<'a, P, S> {
    pub fn with_admission(
        port: &'a mut P,
        admission: S,
        bindings: crate::RequestTableBindings,
    ) -> Self {
        Self {
            bindings,
            port,
            admission,
            state: ExpirationAttemptState::default(),
            progress_fence: None,
        }
    }
}

impl<P: ExpirationPort, S: ExpirationEffectPolicy<P>> ExpirationTransaction
    for ExpirationAttempt<'_, P, S>
{
    async fn read_expiration_admission(
        &mut self,
    ) -> StorageResult<(TargetIncarnation, Option<TaskProgress<ExpirationProgress>>)> {
        let (identity, progress, fence) = self
            .port
            .load_task_admission(MaintenanceKind::TtlSweep)
            .await?;
        self.progress_fence = Some(fence);
        Ok((identity, progress))
    }

    async fn read_maintenance_identity(&mut self) -> StorageResult<TargetIncarnation> {
        self.read_expiration_admission()
            .await
            .map(|(identity, _)| identity)
    }

    async fn read_expiration_progress(
        &mut self,
    ) -> StorageResult<Option<TaskProgress<ExpirationProgress>>> {
        self.read_expiration_admission()
            .await
            .map(|(_, progress)| progress)
    }

    async fn read_expiration_target(
        &mut self,
        read: &ExpirationTargetRead,
    ) -> StorageResult<Option<ExpirationTarget>> {
        let bound =
            read_expiration_target_in_attempt(self.port, read, &self.admission, &self.bindings)
                .await?;
        Ok(self.state.bind(bound))
    }

    async fn read_expiration_scan(
        &mut self,
        read: &ExpirationScanRead,
    ) -> StorageResult<ExpirationScanPage> {
        self.state.validate_scan(read)?;
        let table = self.state.table()?;
        let (rows, more) = self.port.scan_expiration_index(&table, read).await?;
        Ok(ExpirationScanPage {
            table_name: read.table_name.clone(),
            table_incarnation: read.table_incarnation.clone(),
            policy_generation: read.policy_generation,
            table_info: (*table).clone(),
            rows,
            more,
        })
    }

    async fn read_expiration_candidates(
        &mut self,
        read: &ExpirationCurrentRead,
    ) -> StorageResult<ExpirationCurrentObservation> {
        self.state.validate_policy(read.policy_generation)?;
        let table = self.state.table()?;
        read_expiration_candidates_in_attempt(self.port, &table, read).await
    }

    async fn write_expiration_progress(
        &mut self,
        write: ExpirationProgressWrite,
    ) -> StorageResult<StepResult<()>> {
        store_expiration_progress(self.port, self.progress_fence.as_ref(), write).await
    }

    async fn write_expiration_page(
        &mut self,
        write: ExpirationPageWrite,
    ) -> StorageResult<StepResult<()>> {
        let state = &self.state;
        let fence = self.progress_fence.as_ref();
        commit_expiration_page(self.port, &self.admission, move || {
            state.validate_page(&write)?;
            Ok(ExpirationPageCommit {
                table: state.table()?,
                deletions: write.deletions,
                captured_at: write.captured_at,
                checkpoint: ExpirationCheckpoint::Scheduled(fence, write.progress),
            })
        })
        .await
    }
}

pub(super) struct ExpirationPageCommit<'a> {
    pub(super) table: Arc<BoundTableInfo>,
    pub(super) deletions: ExpirationDeletionBatch,
    pub(super) captured_at: TimestampMillis,
    pub(super) checkpoint: ExpirationCheckpoint<'a>,
}

pub(super) enum ExpirationCheckpoint<'a> {
    Direct(Arc<BoundTableInfo>, crate::TtlCheckpointChange),
    Scheduled(
        Option<&'a crate::maintenance::ProgressFence>,
        ExpirationProgressWrite,
    ),
}

/// The record effects and their checkpoint settle in the same native attempt.
pub(super) async fn commit_expiration_page<'a, P: ExpirationPort, S: ExpirationEffectPolicy<P>>(
    port: &mut P,
    admission: &S,
    page: impl FnOnce() -> StorageResult<ExpirationPageCommit<'a>>,
) -> StorageResult<StepResult<()>> {
    infrastructure_provider::with_physical_record_attempt!(port, attempt, {
        let page = page()?;
        page.deletions
            .prepare_deletions(attempt, admission, page.table, page.captured_at)
            .await?;
        match page.checkpoint {
            ExpirationCheckpoint::Direct(table, checkpoint) => {
                attempt.write_ttl_checkpoint(&table, checkpoint).await?;
                Ok(StepResult::Advanced(()))
            }
            ExpirationCheckpoint::Scheduled(fence, progress) => {
                store_expiration_progress(attempt, fence, progress).await
            }
        }
    })
}

async fn store_expiration_progress<P: ExpirationPort>(
    port: &mut P,
    fence: Option<&crate::maintenance::ProgressFence>,
    write: ExpirationProgressWrite,
) -> StorageResult<StepResult<()>> {
    ExpirationAttemptState::validate_progress(&write)?;
    let fence = fence.ok_or_else(|| {
        StorageError::internal("expiration progress was not admitted in this attempt")
    })?;
    port.store_task_progress(
        MaintenanceKind::TtlSweep,
        fence,
        write.expected_revision,
        write.next_progress,
    )
    .await?;
    Ok(write.result)
}
