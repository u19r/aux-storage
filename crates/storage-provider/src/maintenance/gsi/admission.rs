use storage_types::{
    StorageError, StorageResult,
    maintenance::{
        MaintenanceKind, StepResult, TargetIncarnation, TaskAuthority, TaskProgress, TaskScope,
    },
};

use super::{GsiBuildAdvance, GsiBuildRequest, GsiBuildTransaction};
use crate::maintenance::progress::TaskTurn;

// TODO: add FoundationDB simulation coverage for GSI admission state
// transitions.
pub(super) async fn advance_gsi_build(
    transaction: &mut impl GsiBuildTransaction,
    current_target: TargetIncarnation,
    durable: Option<TaskProgress<Option<storage_backfill::GsiBuildTarget>>>,
    request: &GsiBuildRequest,
) -> StorageResult<GsiBuildAdvance> {
    let requested = TaskAuthority {
        scope: TaskScope {
            destination: request.destination.clone(),
            target: current_target,
            work: MaintenanceKind::GsiBackfill,
        },
        job: request.job,
        fence: request.fence,
    };
    let task =
        match TaskTurn::from(requested.admit(Some(&requested.scope.target), durable.as_ref())) {
            TaskTurn::Admitted(task) => task,
            TaskTurn::Superseded => {
                return Ok(GsiBuildAdvance {
                    result: StepResult::Superseded,
                    ttl_activation: None,
                });
            }
            TaskTurn::BindingMismatch => {
                return Err(StorageError::validation(
                    "GSI build task is bound to another catalog job",
                ));
            }
        };
    super::execution::advance(
        transaction,
        task,
        durable.and_then(|progress| progress.state),
        request,
    )
    .await
}
