use super::graph::ReadSequenceGraphPlan;
use crate::{ReadSequenceRequest, ReadSequenceValidationCapabilities, ReadSequenceValidationError};

/// The single validated representation shared by ordinary scheduling and
/// provider-specific whole-plan lowerings. The graph metadata alone is not
/// sufficient to execute a read: retaining the validated operations here
/// prevents a provider from reparsing the raw request or inventing a second
/// interpretation of the graph.
#[derive(Clone)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct ReadSequencePlan {
    pub request: ReadSequenceRequest,
    pub graph: ReadSequenceGraphPlan,
}

pub fn plan_read_sequence(
    request: ReadSequenceRequest,
) -> Result<ReadSequencePlan, ReadSequenceValidationError> {
    plan_read_sequence_with_capabilities(request, ReadSequenceValidationCapabilities::default())
}

pub fn plan_read_sequence_with_capabilities(
    request: ReadSequenceRequest,
    capabilities: ReadSequenceValidationCapabilities,
) -> Result<ReadSequencePlan, ReadSequenceValidationError> {
    let graph = request.validated_graph(capabilities)?;
    Ok(ReadSequencePlan { request, graph })
}
