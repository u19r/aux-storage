use std::{future::Future, num::NonZeroUsize};

use storage_common::MAX_TTL_SWEEP_PAGE_LIMIT;
use storage_types::{
    StorageError, StorageResult,
    maintenance::{StepResult, TargetIncarnation, TaskProgress},
};

use super::{
    ExpirationCandidateBatch, ExpirationCurrentObservation, ExpirationCurrentRead,
    ExpirationDecision, ExpirationEvaluation, ExpirationPagePlan, ExpirationPageWrite,
    ExpirationPosition, ExpirationProgress, ExpirationProgressWrite, ExpirationRequest,
    ExpirationScanPage, ExpirationScanRead, ExpirationStart, ExpirationTarget,
    ExpirationTargetRead,
};

pub trait ExpirationTransaction {
    fn advance_expiration(
        &mut self,
        request: &ExpirationRequest,
    ) -> impl Future<Output = StorageResult<StepResult<()>>>
    where
        Self: Sized,
    {
        async move {
            let (current_target, durable) = self.read_expiration_admission().await?;
            let evaluation = match ExpirationStart::try_new(&current_target, durable, request)? {
                ExpirationStart::Evaluate(evaluation) => evaluation,
                ExpirationStart::Superseded => return Ok(StepResult::Superseded),
                ExpirationStart::BindingMismatch => {
                    return Err(StorageError::validation(
                        "expiration task is bound to another catalog job",
                    ));
                }
            };
            evaluation
                .execute(self, &current_target, request.candidate_limit)
                .await
        }
    }

    fn read_maintenance_identity(
        &mut self,
    ) -> impl Future<Output = StorageResult<TargetIncarnation>>;

    fn read_expiration_progress(
        &mut self,
    ) -> impl Future<Output = StorageResult<Option<TaskProgress<ExpirationProgress>>>>;

    /// Observe independent authority and progress in one native read wave.
    /// The default keeps existing in-memory transaction fixtures usable.
    fn read_expiration_admission(
        &mut self,
    ) -> impl Future<Output = StorageResult<(TargetIncarnation, Option<TaskProgress<ExpirationProgress>>)>>
    {
        async move {
            let identity = self.read_maintenance_identity().await?;
            let progress = self.read_expiration_progress().await?;
            Ok((identity, progress))
        }
    }

    fn read_expiration_target(
        &mut self,
        read: &ExpirationTargetRead,
    ) -> impl Future<Output = StorageResult<Option<ExpirationTarget>>>;

    fn read_expiration_scan(
        &mut self,
        read: &ExpirationScanRead,
    ) -> impl Future<Output = StorageResult<ExpirationScanPage>>;

    fn read_expiration_candidates(
        &mut self,
        read: &ExpirationCurrentRead,
    ) -> impl Future<Output = StorageResult<ExpirationCurrentObservation>>;

    fn write_expiration_progress(
        &mut self,
        write: ExpirationProgressWrite,
    ) -> impl Future<Output = StorageResult<StepResult<()>>>;

    fn write_expiration_page(
        &mut self,
        write: ExpirationPageWrite,
    ) -> impl Future<Output = StorageResult<StepResult<()>>>;
}

impl ExpirationEvaluation {
    async fn execute(
        self,
        transaction: &mut impl ExpirationTransaction,
        current_target: &TargetIncarnation,
        candidate_limit: NonZeroUsize,
    ) -> StorageResult<StepResult<()>> {
        let target_read = self.expiration_target_read();
        let target = transaction.read_expiration_target(&target_read).await?;
        let read = match self.decide_expiration_target(&target_read, target, candidate_limit)? {
            ExpirationDecision::Persist(progress, result) => {
                let write = self.progress_write(current_target, progress, result)?;
                return transaction.write_expiration_progress(write).await;
            }
            ExpirationDecision::Read(read) => read,
        };
        let page = transaction.read_expiration_scan(&read).await?;
        match self.decide_expiration_scan(read, page)? {
            ExpirationDecision::Persist(progress, result) => {
                let write = self.progress_write(current_target, progress, result)?;
                transaction.write_expiration_progress(write).await
            }
            ExpirationDecision::Read(read) => {
                let observation = transaction.read_expiration_candidates(&read).await?;
                let write = self.prepare_page_write(current_target, read, observation)?;
                transaction.write_expiration_page(write).await
            }
        }
    }

    fn expiration_target_read(&self) -> ExpirationTargetRead {
        match &self.progress.position {
            ExpirationPosition::Start => ExpirationTargetRead::First,
            ExpirationPosition::Active {
                table_name,
                table_incarnation,
                ..
            } => ExpirationTargetRead::Exact {
                table_name: table_name.clone(),
                table_incarnation: table_incarnation.clone(),
            },
            ExpirationPosition::After { table_name } => ExpirationTargetRead::After {
                table_name: table_name.clone(),
            },
        }
    }

    fn decide_expiration_target(
        &self,
        read: &ExpirationTargetRead,
        target: Option<ExpirationTarget>,
        limit: NonZeroUsize,
    ) -> StorageResult<ExpirationDecision<ExpirationScanRead>> {
        if limit.get() > MAX_TTL_SWEEP_PAGE_LIMIT {
            return Err(StorageError::validation(
                "expiration candidate limit exceeds the supported page bound",
            ));
        }
        match target {
            Some(target) => self.decide_present_target(target, limit),
            None => Ok(self.decide_missing_target(read)),
        }
    }

    fn decide_missing_target(
        &self,
        read: &ExpirationTargetRead,
    ) -> ExpirationDecision<ExpirationScanRead> {
        if let ExpirationTargetRead::Exact { table_name, .. } = read {
            return self.persist_after_target(table_name.clone());
        }
        let progress = ExpirationProgress {
            cutoff: self.progress.cutoff,
            position: ExpirationPosition::Start,
        };
        ExpirationDecision::Persist(progress, StepResult::Complete)
    }

    fn decide_present_target(
        &self,
        target: ExpirationTarget,
        limit: NonZeroUsize,
    ) -> StorageResult<ExpirationDecision<ExpirationScanRead>> {
        if self.target_changed(&target) || !target.is_enabled() {
            return Ok(self.persist_after_target(target.table_name));
        }
        if target.ttl_attribute.trim().is_empty() {
            return Err(StorageError::internal(
                "persisted expiration policy has an empty attribute",
            ));
        }
        let cutoff_seconds = self.progress.cutoff.timestamp().max(0);
        let cursor = match &self.progress.position {
            ExpirationPosition::Active { cursor, .. } => Some(cursor.clone()),
            ExpirationPosition::Start | ExpirationPosition::After { .. } => None,
        };
        Ok(ExpirationDecision::Read(ExpirationScanRead {
            table_name: target.table_name,
            table_incarnation: target.table_incarnation,
            ttl_attribute: target.ttl_attribute,
            policy_generation: target.policy_generation,
            cutoff_seconds,
            cursor,
            limit,
        }))
    }

    fn target_changed(&self, target: &ExpirationTarget) -> bool {
        matches!(
            &self.progress.position,
            ExpirationPosition::Active { table_name, table_incarnation, policy_generation, .. }
                if table_name != &target.table_name
                    || table_incarnation != &target.table_incarnation
                    || policy_generation != &target.policy_generation
        )
    }

    fn persist_after_target(
        &self,
        table_name: storage_types::TableName,
    ) -> ExpirationDecision<ExpirationScanRead> {
        ExpirationDecision::Persist(
            self.progress_after_target(table_name),
            StepResult::Advanced(()),
        )
    }

    fn decide_expiration_scan(
        &self,
        read: ExpirationScanRead,
        page: ExpirationScanPage,
    ) -> StorageResult<ExpirationDecision<ExpirationCurrentRead>> {
        page.validate_for(&read)?;
        let scanned = ExpirationPagePlan::try_new(
            page.rows,
            page.more,
            read.limit,
            read.cutoff_seconds,
            &page.table_info,
        )?;
        if scanned.candidates.is_empty() {
            let progress = self.progress_after_page(
                &read.table_name,
                &read.table_incarnation,
                read.policy_generation,
                scanned.next_cursor,
            );
            return Ok(ExpirationDecision::Persist(
                progress,
                StepResult::Advanced(()),
            ));
        }
        Ok(ExpirationDecision::Read(ExpirationCurrentRead {
            table_name: read.table_name,
            table_incarnation: read.table_incarnation,
            table_info: page.table_info,
            policy_generation: read.policy_generation,
            batch: ExpirationCandidateBatch {
                ttl_attribute: read.ttl_attribute,
                cutoff_seconds: read.cutoff_seconds,
                candidates: scanned.candidates,
            },
            next_cursor: scanned.next_cursor,
        }))
    }

    fn prepare_page_write(
        self,
        current_target: &TargetIncarnation,
        read: ExpirationCurrentRead,
        observation: ExpirationCurrentObservation,
    ) -> StorageResult<ExpirationPageWrite> {
        observation.validate_for(&read)?;
        let deletions = read
            .batch
            .plan_deletions(observation.batch, &read.table_info.info)?;
        let progress = self.progress_after_page(
            &read.table_name,
            &read.table_incarnation,
            read.policy_generation,
            read.next_cursor,
        );
        let captured_at = self.progress.cutoff;
        Ok(ExpirationPageWrite {
            progress: self.progress_write(current_target, progress, StepResult::Advanced(()))?,
            table_name: read.table_name,
            table_incarnation: read.table_incarnation,
            deletions,
            captured_at,
        })
    }

    fn progress_after_page(
        &self,
        table_name: &storage_types::TableName,
        table_incarnation: &TargetIncarnation,
        policy_generation: storage_common::TtlPolicyGeneration,
        next_cursor: Option<storage_common::TtlMaintenanceCursor>,
    ) -> ExpirationProgress {
        match next_cursor {
            Some(cursor) => ExpirationProgress {
                cutoff: self.progress.cutoff,
                position: ExpirationPosition::Active {
                    table_name: table_name.clone(),
                    table_incarnation: table_incarnation.clone(),
                    policy_generation,
                    cursor,
                },
            },
            None => self.progress_after_target(table_name.clone()),
        }
    }

    fn progress_after_target(&self, table_name: storage_types::TableName) -> ExpirationProgress {
        ExpirationProgress {
            cutoff: self.progress.cutoff,
            position: ExpirationPosition::After { table_name },
        }
    }

    fn progress_write(
        self,
        current_target: &TargetIncarnation,
        progress: ExpirationProgress,
        result: StepResult<()>,
    ) -> StorageResult<ExpirationProgressWrite> {
        let expected_revision = self.task.expected_revision;
        let next_progress = self
            .task
            .into_progress(progress, "expiration task revision overflow")?;
        if next_progress.authority.scope.target != *current_target {
            return Err(StorageError::internal(
                "expiration change targets another storage incarnation",
            ));
        }
        Ok(ExpirationProgressWrite {
            current_target: current_target.clone(),
            expected_revision,
            next_progress,
            result,
        })
    }
}

impl ExpirationTarget {
    fn is_enabled(&self) -> bool {
        matches!(
            self.status,
            storage_types::TimeToLiveStatus::Enabled | storage_types::TimeToLiveStatus::Enabling
        )
    }
}

impl ExpirationScanPage {
    fn validate_for(&self, read: &ExpirationScanRead) -> StorageResult<()> {
        if self.table_name != read.table_name
            || self.table_info.info.table_name != read.table_name
            || read.table_incarnation.as_ref() != self.table_info.history_id.as_ref()
            || self.table_incarnation != read.table_incarnation
            || self.policy_generation != read.policy_generation
        {
            return Err(StorageError::internal(
                "expiration scan does not match its requested target",
            ));
        }
        Ok(())
    }
}

impl ExpirationCurrentObservation {
    fn validate_for(&self, read: &ExpirationCurrentRead) -> StorageResult<()> {
        if self.table_name != read.table_name
            || self.table_incarnation != read.table_incarnation
            || self.policy_generation != read.policy_generation
        {
            return Err(StorageError::internal(
                "expiration observation does not match its requested target",
            ));
        }
        Ok(())
    }
}
