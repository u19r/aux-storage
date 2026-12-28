//! Metadata-bound TransactGet preflight and ordered reads (phase 5, §3.2).
//!
//! `PreparedTransactGet` borrows the validated plan and owns one metadata
//! observation per distinct table. `reads` yields the request-ordered
//! observation keys for the I/O wave; `finish` builds the ordered response
//! with the moved projection and the zero capacity shape.

use std::sync::Arc;

use smallvec::SmallVec;
use storage_types::{
    AttributeProjection, BoundTableInfo, CapacityUnitField, ConsumedCapacity, ItemResponse,
    KeyAttributes, StorageError, StorageResult, TransactGetItemsResponse, WireItem,
};

use super::plan::TransactGetPlan;

/// TransactGet plan bound to one metadata observation per distinct table.
pub struct PreparedTransactGet<'plan> {
    plan: &'plan TransactGetPlan,
    tables: SmallVec<[Arc<BoundTableInfo>; 1]>,
}

impl<'plan> PreparedTransactGet<'plan> {
    pub(super) fn bound(
        plan: &'plan TransactGetPlan,
        tables: SmallVec<[Arc<BoundTableInfo>; 1]>,
    ) -> Self {
        Self { plan, tables }
    }

    /// Request-order item reads, including keys expected to be absent. No
    /// I/O and no provider access.
    pub fn reads(&self) -> Vec<(&BoundTableInfo, &KeyAttributes)> {
        (0..self.plan.len())
            .map(|ordinal| {
                (
                    self.tables[self.plan.member_table(ordinal)].as_ref(),
                    &self.plan.member(ordinal).get.key,
                )
            })
            .collect()
    }

    /// Build the ordered response from one observation per requested member,
    /// preserving empty slots and empty-projection behavior. Consumed
    /// capacity is the zero shape per distinct table, only when requested.
    pub fn finish(
        self,
        items: storage_types::Exact<Option<WireItem>>,
    ) -> StorageResult<TransactGetItemsResponse> {
        // Wrapping equal-size slots in place lets the response reuse the
        // ordered read buffer, including slots for missing items.
        let mut responses = items.map(|item| ItemResponse { item }).into_vec();
        let mut json_bytes = 0_u64;
        for (ordinal, response) in responses.iter_mut().enumerate() {
            let member = &self.plan.member(ordinal).get;
            if let (Some(item), Some(expression)) =
                (&response.item, member.projection_expression.as_deref())
            {
                response.item = AttributeProjection::from_expression(
                    expression,
                    member.expression_attribute_names.as_ref(),
                )
                .project_wire_nonempty(item)?;
            }
            if let Some(item) = &response.item {
                json_bytes += item.payload_len() as u64;
            }
        }
        // The JSON text is never shorter than the logical item. Only large
        // projected responses need a second pass to enforce the 4 MB limit.
        if json_bytes > storage_types::MAX_TRANSACTION_ITEM_BYTES {
            require_response_within_limit(&responses)?;
        }
        Ok(TransactGetItemsResponse {
            responses,
            consumed_capacity: ConsumedCapacity::zero_for_tables(
                self.plan.return_consumed_capacity(),
                CapacityUnitField::Read,
                self.plan.response_table_names(),
            ),
        })
    }
}

fn require_response_within_limit(responses: &[ItemResponse]) -> StorageResult<()> {
    let mut remaining = storage_types::MAX_TRANSACTION_ITEM_BYTES;
    for item in responses
        .iter()
        .filter_map(|response| response.item.as_ref())
    {
        remaining = remaining
            .checked_sub(u64::from(item.logical_size()?))
            .ok_or_else(|| StorageError::raw_validation("Payload in response is too large."))?;
    }
    Ok(())
}
