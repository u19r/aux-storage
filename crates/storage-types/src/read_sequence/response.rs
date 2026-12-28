use serde::{Deserialize, Serialize};

use crate::{BatchGetItemResponse, GetItemResponse, QueryResponse, ReadSequenceConsistency};

#[derive(Clone, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(rename_all = "PascalCase")]
pub struct ReadSequenceResponse {
    pub nodes: Vec<ReadSequenceNodeResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_sequence_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<crate::ConsumedCapacity>,
    pub read_consistency: ReadSequenceConsistency,
    pub partial: bool,
}

/// Borrows response contents while using the public response's wire
/// representation.
#[derive(Serialize)]
#[serde(rename = "ReadSequenceResponse", rename_all = "PascalCase")]
pub struct ReadSequenceResponseView<'a, N> {
    pub nodes: N,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_sequence_token: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<&'a crate::ConsumedCapacity>,
    pub read_consistency: ReadSequenceConsistency,
    pub partial: bool,
}

impl Serialize for ReadSequenceResponse {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ReadSequenceResponseView {
            nodes: &self.nodes,
            next_sequence_token: self.next_sequence_token.as_deref(),
            consumed_capacity: self.consumed_capacity.as_ref(),
            read_consistency: self.read_consistency,
            partial: self.partial,
        }
        .serialize(serializer)
    }
}

#[derive(Clone, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(rename_all = "PascalCase")]
pub struct ReadSequenceNodeResult {
    pub name: String,
    pub invocations: Vec<ReadSequenceInvocationResult>,
}

#[derive(Serialize)]
#[serde(rename = "ReadSequenceNodeResult", rename_all = "PascalCase")]
pub struct ReadSequenceNodeResultView<'a> {
    name: &'a str,
    invocations: &'a [ReadSequenceInvocationResult],
}

impl ReadSequenceNodeResult {
    /// View a retained prefix whose length is at most the invocation count.
    #[must_use]
    pub fn prefix(&self, retained: usize) -> ReadSequenceNodeResultView<'_> {
        ReadSequenceNodeResultView {
            name: &self.name,
            invocations: &self.invocations[..retained],
        }
    }
}

impl Serialize for ReadSequenceNodeResult {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.prefix(self.invocations.len()).serialize(serializer)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(rename_all = "PascalCase")]
pub struct ReadSequenceInvocationResult {
    pub ordinal: u32,
    pub input_refs: std::collections::BTreeMap<String, ReadSequenceInputReference>,
    pub result: ReadSequenceInvocationPayload,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(rename_all = "PascalCase")]
pub enum ReadSequenceInvocationPayload {
    Get(GetItemResponse),
    BatchGet(BatchGetItemResponse),
    Query(Box<QueryResponse>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "PascalCase")]
pub struct ReadSequenceInputReference {
    pub node: String,
    pub invocation_ordinal: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_ordinal: Option<u32>,
}

impl ReadSequenceInvocationPayload {
    #[must_use]
    pub fn item_count(&self) -> u32 {
        match self {
            Self::Get(response) => u32::from(response.item.is_some()),
            Self::BatchGet(response) => response
                .responses
                .as_ref()
                .map(|tables| tables.values().map(Vec::len).sum::<usize>() as u32)
                .unwrap_or(0),
            Self::Query(response) => response.count,
        }
    }
}
