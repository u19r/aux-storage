//! One catalog-to-Dynamo table description decision.

use storage_types::{
    BoundTableInfo, DescribeTableRequest, DescribeTableResponse, StorageResult, TableDescription,
};

use crate::{CachePublication, ItemReadAttempt, TableMetadataCache};

/// The native attempt supplies a coherent catalog snapshot. Publication is
/// returned separately so the caller can wait for native settlement first.
pub async fn describe_table_in_attempt<
    A: ItemReadAttempt + infrastructure_provider::physical_attempt::PhysicalRecordAttempt,
>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    request: &DescribeTableRequest,
    identity: Option<&storage_types::MessagingIdentity>,
) -> StorageResult<(DescribeTableResponse, Option<CachePublication>)> {
    let (bound, publication) = bindings
        .resolve_table(attempt, cache, &request.table_name)
        .await
        .map_err(|error| {
            // A stored ARN survives endpoint reconfiguration. Only classify a
            // foreign region after the catalog fails to resolve the requested
            // identity.
            if matches!(
                error.as_ref(),
                storage_types::StorageEnum::TableNotFound { .. }
            ) && let Some(owner) = storage_types::MessagingIdentity::from_dynamodb_table_arn(
                request.table_name.as_ref(),
            ) && owner.region
                != identity
                    .unwrap_or_else(|| storage_types::MessagingIdentity::dynamodb_default())
                    .region
            {
                return storage_types::StorageError::raw_validation(format!(
                    "1 validation error detected: Invalid AWS region in '{}'",
                    request.table_name
                ));
            }
            error
        })?;
    let response = describe_table_from_table(attempt, &bound).await?;
    Ok((response, publication))
}

/// Catalog description shares the caller's already bound native snapshot.
pub async fn describe_table_from_table<
    A: ItemReadAttempt + infrastructure_provider::physical_attempt::PhysicalRecordAttempt,
>(
    attempt: &mut A,
    bound: &BoundTableInfo,
) -> StorageResult<DescribeTableResponse> {
    let status = bound.info.table_status.clone();
    let mut description = TableDescription::from_bound_table_info(bound.clone(), status);
    // DescribeTable still identifies the most recent enable after the stream is
    // closed.
    if description
        .stream_specification
        .as_ref()
        .is_some_and(|specification| !specification.stream_enabled)
    {
        description.stream_specification = None;
        if let Some(identity) = bound.stream_identity() {
            let (arn, label) = storage_types::stream_identity(&bound.table_name, identity);
            description.latest_stream_arn = Some(arn);
            description.latest_stream_label = Some(label);
        }
    }
    if description.table_status != storage_types::TableStatus::Creating
        && description
            .global_secondary_indexes
            .as_ref()
            .is_some_and(|indexes| !indexes.is_empty())
    {
        attempt
            .read_gsi_readiness(bound, None)
            .await?
            .apply_to_description(&mut description)?;
    }
    crate::table_statistics::describe(attempt, bound, &mut description).await?;
    Ok(DescribeTableResponse { table: description })
}
