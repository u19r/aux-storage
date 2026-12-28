use storage_types::{
    ReadSequenceInvocationPayload, ReadSequenceNodeOperation, ReadSequenceRequest,
    ReadSequenceResponse, StorageResult, TableName,
};

use super::{
    DatabaseManager, ROUTED_DEFAULT_CONNECTION_ID, record_storage_operation,
    table_stamp_check::{project_table_stamp, verify_read_items},
};
use crate::admission::AdmissionClass;

impl DatabaseManager {
    /// Execute a bounded read graph in one provider-owned read attempt.
    /// Admission and native settlement cover the complete graph, including
    /// retries. In single-table mode each node's items are checked against
    /// that node's table.
    pub async fn read_sequence(
        &self,
        mut request: ReadSequenceRequest,
    ) -> StorageResult<ReadSequenceResponse> {
        let node_tables = if self.single_table_mode_enabled() {
            stamp_node_projections(&mut request)
        } else {
            Vec::new()
        };
        let mut response = self
            .run_dynamo_admitted(
                ROUTED_DEFAULT_CONNECTION_ID,
                AdmissionClass::RangeRead,
                |dynamo| {
                    record_storage_operation("read_sequence", async move {
                        let response = dynamo.read_sequence(request).await?;
                        super::item_cost::sequence(&response);
                        Ok(response)
                    })
                },
            )
            .await?;
        if !node_tables.is_empty() {
            verify_node_items(&node_tables, &mut response)?;
        }
        Ok(response)
    }
}

/// Adds the stamp to every node projection and returns each node's single
/// table; batch-get nodes name their tables in their results.
fn stamp_node_projections(request: &mut ReadSequenceRequest) -> Vec<(String, Option<TableName>)> {
    request
        .nodes
        .iter_mut()
        .map(|node| {
            let table = match &mut node.operation {
                ReadSequenceNodeOperation::Get(get) => {
                    project_table_stamp(
                        &mut get.projection_expression,
                        get.attributes_to_get.as_mut(),
                        get.expression_attribute_names.as_ref(),
                    );
                    Some(get.table_name.clone())
                }
                ReadSequenceNodeOperation::BatchGet(batch) => {
                    for (_, keys) in batch.request_items.iter_mut() {
                        project_table_stamp(
                            &mut keys.projection_expression,
                            keys.attributes_to_get.as_mut(),
                            keys.expression_attribute_names.as_ref(),
                        );
                    }
                    None
                }
                ReadSequenceNodeOperation::Query(query) => {
                    project_table_stamp(
                        &mut query.projection_expression,
                        query.attributes_to_get.as_mut(),
                        query.expression_attribute_names.as_ref(),
                    );
                    Some(query.table_name.clone())
                }
            };
            (node.name.clone(), table)
        })
        .collect()
}

fn verify_node_items(
    node_tables: &[(String, Option<TableName>)],
    response: &mut ReadSequenceResponse,
) -> StorageResult<()> {
    for node in &mut response.nodes {
        let table = node_tables
            .iter()
            .find(|(name, _)| *name == node.name)
            .and_then(|(_, table)| table.as_ref());
        for invocation in &mut node.invocations {
            match (&mut invocation.result, table) {
                (ReadSequenceInvocationPayload::Get(get), Some(table)) => {
                    verify_read_items(table, get.item.iter_mut())?;
                }
                (ReadSequenceInvocationPayload::Query(query), Some(table)) => {
                    verify_read_items(table, query.items.iter_mut().flatten())?;
                }
                (ReadSequenceInvocationPayload::BatchGet(batch), _) => {
                    for (table, items) in batch
                        .responses
                        .iter_mut()
                        .flat_map(|tables| tables.iter_mut())
                    {
                        verify_read_items(table, items)?;
                    }
                }
                (_, None) => {
                    return Err(storage_types::StorageError::internal(
                        "read sequence result names an unknown node",
                    ));
                }
            }
        }
    }
    Ok(())
}
