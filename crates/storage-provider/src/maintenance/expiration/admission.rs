use storage_types::{
    StorageError, StorageResult, TimestampMillis,
    maintenance::{MaintenanceKind, TargetIncarnation, TaskAuthority, TaskProgress, TaskScope},
};

use super::{
    ExpirationEvaluation, ExpirationPosition, ExpirationProgress, ExpirationRequest,
    ExpirationStart,
};
use crate::maintenance::progress::TaskTurn;

impl ExpirationStart {
    pub(super) fn try_new(
        current_target: &TargetIncarnation,
        durable: Option<TaskProgress<ExpirationProgress>>,
        request: &ExpirationRequest,
    ) -> StorageResult<Self> {
        let authority = TaskAuthority {
            scope: TaskScope {
                destination: request.destination.clone(),
                target: current_target.clone(),
                work: MaintenanceKind::TtlSweep,
            },
            job: request.job,
            fence: request.fence,
        };
        Self::admit(
            current_target,
            durable,
            &authority,
            request.requested_cutoff,
        )
    }

    fn admit(
        current_target: &TargetIncarnation,
        durable: Option<TaskProgress<ExpirationProgress>>,
        authority: &TaskAuthority,
        cutoff: TimestampMillis,
    ) -> StorageResult<Self> {
        let task = match TaskTurn::from(authority.admit(Some(current_target), durable.as_ref())) {
            TaskTurn::Admitted(task) => task,
            TaskTurn::Superseded => return Ok(Self::Superseded),
            TaskTurn::BindingMismatch => return Ok(Self::BindingMismatch),
        };
        let mut progress = if task.expected_revision.is_none() {
            ExpirationProgress {
                cutoff,
                position: ExpirationPosition::Start,
            }
        } else {
            durable
                .ok_or_else(|| StorageError::internal("expiration task progress disappeared"))?
                .state
        };
        if progress.position == ExpirationPosition::Start {
            progress.cutoff = cutoff;
        }
        Ok(Self::Evaluate(ExpirationEvaluation { task, progress }))
    }
}
