//! Wire response assembly shared by SQL and KV ReadSequence attempts.

use serde::{Serialize, Serializer, ser::SerializeSeq};
use storage_types::{
    ConsumedCapacity, READ_SEQUENCE_DEFAULT_MAX_RESPONSE_BYTES, ReadSequenceNodeResultView,
    ReadSequencePlan, ReadSequenceRequest, ReadSequenceResponse, ReadSequenceResponseView,
    ReturnConsumedCapacity, StorageError, StorageResult, TableName,
};

use super::node::NodeOutcome;

pub(super) fn response(
    request: &ReadSequenceRequest,
    plan: &ReadSequencePlan,
    outcomes: &mut [Option<NodeOutcome>],
    prior_completed: &[usize],
    next_sequence_token: Option<String>,
) -> ReadSequenceResponse {
    let nodes = output_indices(plan, prior_completed)
        .filter_map(|index| outcomes[index].take().map(|outcome| outcome.result))
        .collect();
    ReadSequenceResponse {
        nodes,
        partial: next_sequence_token.is_some(),
        next_sequence_token,
        consumed_capacity: consumed_capacity(request.return_consumed_capacity),
        read_consistency: request.read_consistency,
    }
}

fn output_indices<'a>(
    plan: &'a ReadSequencePlan,
    prior_completed: &'a [usize],
) -> impl Iterator<Item = usize> + 'a {
    plan.graph.outputs.iter().filter_map(|node_id| {
        let index = node_id.index();
        (!prior_completed.contains(&index)).then_some(index)
    })
}

pub(super) struct ResponseNodes<'a> {
    pub plan: &'a ReadSequencePlan,
    pub outcomes: &'a [Option<NodeOutcome>],
    pub prior_completed: &'a [usize],
    /// A candidate for a detached outcome, without materializing a second
    /// response.
    pub candidate: Option<(usize, ReadSequenceNodeResultView<'a>)>,
}

impl Serialize for ResponseNodes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut nodes = serializer.serialize_seq(None)?;
        for index in output_indices(self.plan, self.prior_completed) {
            if let Some((candidate_index, candidate)) = &self.candidate
                && *candidate_index == index
            {
                nodes.serialize_element(candidate)?;
            } else if let Some(outcome) = &self.outcomes[index] {
                nodes.serialize_element(&outcome.result)?;
            }
        }
        nodes.end()
    }
}

pub(super) fn enforce_response_limit(
    request: &ReadSequenceRequest,
    nodes: ResponseNodes<'_>,
    token: Option<&str>,
) -> StorageResult<()> {
    let capacity = consumed_capacity(request.return_consumed_capacity);
    let response = ReadSequenceResponseView {
        nodes,
        next_sequence_token: token,
        consumed_capacity: capacity.as_ref(),
        read_consistency: request.read_consistency,
        partial: token.is_some(),
    };
    let limit = request
        .max_response_bytes
        .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_RESPONSE_BYTES);
    let bytes = storage_types::storage_serde::json_encoded_len(&response).map_err(|error| {
        StorageError::internal(&format!("serialize ReadSequence response: {error}"))
    })?;
    if bytes > u64::from(limit) {
        return Err(StorageError::validation(
            "ReadSequence response exceeds MaxResponseBytes",
        ));
    }
    Ok(())
}

fn consumed_capacity(capacity: Option<ReturnConsumedCapacity>) -> Option<ConsumedCapacity> {
    ConsumedCapacity::zero(capacity, &TableName::new("ReadSequence"), None).map(|mut zero| {
        zero.read_capacity_units = Some(0.0);
        zero.table = None;
        zero
    })
}
