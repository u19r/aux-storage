use storage_backfill::{GsiBuild, GsiBuildTarget, GsiChange, GsiState};
use storage_common::TtlConfigActivation;
use storage_types::{StorageError, StorageResult, TimestampMillis, maintenance::StepResult};

use super::{
    GsiBuildAdvance, GsiBuildProgress, GsiBuildRequest, GsiBuildTransaction, GsiTransition,
};
use crate::maintenance::progress::AdmittedTask;

pub(super) async fn advance(
    transaction: &mut impl GsiBuildTransaction,
    task: AdmittedTask,
    after: Option<GsiBuildTarget>,
    request: &GsiBuildRequest,
) -> StorageResult<GsiBuildAdvance> {
    let mut candidates = transaction
        .read_gsi_build_candidates(after.as_ref())
        .await?;
    let progress = GsiBuildProgress {
        expected_revision: task.expected_revision,
        next_progress: task.into_progress(
            candidates.scanned_through.take(),
            "GSI build task revision overflow",
        )?,
    };
    let Some(build) = candidates.schedule() else {
        transaction
            .write_gsi_progress(progress.expected_revision, progress.next_progress)
            .await?;
        return Ok(GsiBuildAdvance {
            // A skipped target advances the cursor at the normal cadence.
            result: StepResult::Complete,
            ttl_activation: None,
        });
    };
    if let Some(advance) = transaction
        .start_gsi_build(
            &build,
            GsiBuildProgress {
                expected_revision: progress.expected_revision,
                next_progress: progress.next_progress.clone(),
            },
        )
        .await?
    {
        return Ok(advance);
    }
    let change = Box::pin(transaction.evaluate_gsi_build(&build, request.page_limit)).await?;
    // Turso's concrete transaction future otherwise exceeds the test-thread
    // stack.
    Box::pin(persist(
        transaction,
        progress,
        build,
        change,
        request.captured_at,
    ))
    .await
}

async fn persist<Transaction: GsiBuildTransaction>(
    transaction: &mut Transaction,
    progress: GsiBuildProgress,
    expected: GsiBuild<Transaction::Cursor>,
    change: GsiChange<Transaction::Cursor>,
    captured_at: TimestampMillis,
) -> StorageResult<GsiBuildAdvance> {
    let result = match change {
        GsiChange::Persist {
            projections,
            next_state,
        } => {
            let ttl_activation =
                ttl_activation(transaction, &expected, &next_state, captured_at).await?;
            Box::pin(transaction.write_gsi_transition(GsiTransition {
                expected_revision: progress.expected_revision,
                next_progress: progress.next_progress,
                expected,
                projections,
                primary_ttl_metadata: Vec::new(),
                next_state,
                ttl_activation: ttl_activation.as_ref(),
            }))
            .await?;
            return Ok(GsiBuildAdvance {
                result: StepResult::Advanced(()),
                ttl_activation,
            });
        }
        GsiChange::Superseded => StepResult::Superseded,
        GsiChange::Idle => StepResult::Complete,
    };
    transaction
        .write_gsi_progress(progress.expected_revision, progress.next_progress)
        .await?;
    Ok(GsiBuildAdvance {
        result,
        ttl_activation: None,
    })
}

async fn ttl_activation<Transaction: GsiBuildTransaction>(
    transaction: &mut Transaction,
    expected: &GsiBuild<Transaction::Cursor>,
    next_state: &GsiState<Transaction::Cursor>,
    captured_at: TimestampMillis,
) -> StorageResult<Option<TtlConfigActivation>> {
    if !expected.target.index_name.is_ttl_index()
        || !matches!(expected.state, GsiState::Building(_))
        || !matches!(next_state, GsiState::Active(_))
    {
        return Ok(None);
    }
    let config = transaction
        .read_gsi_ttl_config(&expected.target.table_name)
        .await?
        .ok_or_else(|| {
            StorageError::internal("TTL index activation is missing its policy record")
        })?;
    config
        .activate_for_index(
            expected.target.table_name.clone(),
            &expected.target.index_name,
            captured_at,
        )
        .map(Some)
}
