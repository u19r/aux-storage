//! One create-table decision across SQL and KV native attempts.

use std::future::Future;

use storage_backfill::{GsiBuild, GsiBuildTarget};
use storage_types::{
    BoundTableInfo, CreateTableResponse, IndexName, StorageError, StorageResult, StoredTableInfo,
    SystemStreamCheckpoint, TableDescription, TableHistoryId, TableStatus,
    maintenance::TargetIncarnation,
};

use crate::{SemanticDecision, StreamTrimStateWrite, plan_table_stream_duration};

/// One physical read result. `seed` carries any backend state read alongside
/// the name binding, such as the KV table-ID allocator, into the insert step.
pub struct CreateTableLayout<Seed> {
    pub existing_status: Option<TableStatus>,
    pub seed: Seed,
}

/// Family lowerers read and persist physical effects on the native attempt
/// already lent by their backend. The shared executor owns name availability.
pub trait CreateTableAttempt: crate::StreamLabelClockAttempt {
    type Identity: Send;
    type LayoutSeed: Send;

    fn read_layout(
        &mut self,
        table: &StoredTableInfo,
    ) -> impl Future<Output = StorageResult<CreateTableLayout<Self::LayoutSeed>>> + Send;

    /// Return `None` when a conditional physical insert lost the name race.
    fn insert_layout(
        &mut self,
        table: &StoredTableInfo,
        seed: Self::LayoutSeed,
        regional: Option<std::sync::Arc<storage_types::RegionalBinding>>,
    ) -> impl Future<Output = StorageResult<Option<Self::Identity>>> + Send;

    fn table_history_id(&self, identity: &Self::Identity) -> TableHistoryId;

    fn write_retention(
        &mut self,
        identity: &Self::Identity,
        write: StreamTrimStateWrite,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn capture_high(
        &mut self,
    ) -> impl Future<Output = StorageResult<SystemStreamCheckpoint>> + Send;

    fn index_incarnation(
        &self,
        identity: &Self::Identity,
        index: &IndexName,
    ) -> StorageResult<TargetIncarnation>;

    fn register_gsis(
        &mut self,
        identity: &Self::Identity,
        builds: Vec<GsiBuild<()>>,
    ) -> impl Future<Output = StorageResult<()>> + Send;
}

/// Execute all create-table effects before the outer driver settles the
/// attempt. The caller samples `created_at` once before retries and
/// invalidates its metadata cache after acknowledged commit. Each attempt
/// generates its own physical identity; an unknown commit outcome is never
/// retried. Request validation has produced this table.
pub async fn create_table_in_attempt<A: CreateTableAttempt>(
    attempt: &mut A,
    table: StoredTableInfo,
) -> StorageResult<SemanticDecision<CreateTableResponse>> {
    let mut settlement =
        infrastructure_provider::physical_attempt::PhysicalRecordOperation::new(attempt);
    let attempt = settlement.as_mut();
    let result = async {
        match create_bound_table_in_attempt(attempt, table, None).await? {
            SemanticDecision::Accepted(bound) => {
                if bound.table_status == TableStatus::Creating {
                    crate::table_lifecycle::enqueue(attempt, &bound, bound.created_at).await?;
                }
                Ok(SemanticDecision::Accepted(CreateTableResponse {
                    table_description: TableDescription::from_bound_table_info(
                        BoundTableInfo {
                            binding: Default::default(),
                            ..bound
                        },
                        TableStatus::Creating,
                    ),
                }))
            }
            SemanticDecision::Rejected(error) => Ok(SemanticDecision::Rejected(error)),
        }
    }
    .await;
    settlement.complete(result)
}

/// The created incarnation (its binding carries `regional`); the caller stages
/// more effects. The `TableBinding` is used only for history id, info and pair:
/// callers must not read GSI phases from it.
pub(crate) async fn create_bound_table_in_attempt<A: CreateTableAttempt>(
    attempt: &mut A,
    mut table: StoredTableInfo,
    regional: Option<std::sync::Arc<storage_types::RegionalBinding>>,
) -> StorageResult<SemanticDecision<BoundTableInfo>> {
    let mut settlement =
        infrastructure_provider::physical_attempt::PhysicalRecordOperation::new(attempt);
    let attempt = settlement.as_mut();
    let result = async {
        let layout = attempt.read_layout(&table).await?;
        if let Some(status) = layout.existing_status {
            let error = match status {
                TableStatus::Creating => StorageError::table_being_created(&table.table_name),
                TableStatus::Deleting => StorageError::table_being_deleted(&table.table_name),
                _ => StorageError::table_already_exists(&table.table_name),
            };
            return Ok(SemanticDecision::Rejected(error));
        }
        if table.has_public_stream_request() {
            table.stream_enabled_at =
                Some(crate::issue_stream_enable_stamp(attempt, table.created_at, None).await?);
        }
        let identity = attempt
            .insert_layout(&table, layout.seed, regional.clone())
            .await?
            .ok_or_else(|| StorageError::table_already_exists(&table.table_name))?;
        let history_id = attempt.table_history_id(&identity);
        let scope = crate::table_retention_scope_id(history_id);
        let source_high = attempt.capture_high().await?;
        let frontier = crate::maintenance::TableHistoryTrimFrontier::initial(
            history_id,
            std::num::NonZeroU64::MIN,
            &source_high,
        )?;
        let retention = plan_table_stream_duration(
            crate::StreamTrimScope::table(scope, table.table_name.clone()),
            frontier,
            table.table_stream_duration,
            table.created_at,
        )?;
        // These effects share a mutable native attempt. KV staging is local;
        // SQL uses one connection, so concurrent calls cannot reduce latency.
        attempt.write_retention(&identity, retention).await?;
        let starts = source_high.frontier().to_vec();
        register_initial_gsis(attempt, &table, identity, source_high).await?;
        crate::public_stream_history::enable(
            attempt,
            &BoundTableInfo {
                history_id,
                info: std::sync::Arc::new(table.clone()),
                binding: Default::default(),
            },
            starts,
        )
        .await?;
        Ok(SemanticDecision::Accepted(BoundTableInfo {
            history_id,
            info: std::sync::Arc::new(table),
            binding: storage_types::TableBinding {
                regional,
                ..Default::default()
            },
        }))
    }
    .await;
    settlement.complete(result)
}

async fn register_initial_gsis<A: CreateTableAttempt>(
    attempt: &mut A,
    table: &StoredTableInfo,
    identity: A::Identity,
    frontier: SystemStreamCheckpoint,
) -> StorageResult<()> {
    let Some(indexes) = table
        .global_secondary_indexes
        .as_ref()
        .filter(|indexes| !indexes.is_empty())
    else {
        return Ok(());
    };
    let builds = indexes
        .iter()
        .map(|index| {
            Ok(GsiBuild::new_active(
                GsiBuildTarget {
                    history_id: attempt.table_history_id(&identity),
                    table_name: table.table_name.clone(),
                    index_name: index.index_name.clone(),
                    incarnation: attempt.index_incarnation(&identity, &index.index_name)?,
                },
                frontier.clone(),
            ))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    attempt.register_gsis(&identity, builds).await
}
