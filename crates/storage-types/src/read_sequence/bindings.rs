//! Invocation expansion and Get key deduplication for ReadSequence nodes.

use std::collections::BTreeMap;

use super::inputs::bind_get_request;
use crate::{
    AttributeValue, GetItemRequest, KeyAttributes, ReadSequenceInputReference, ReadSequenceNode,
    ReadSequenceNodeOperation, ReadSequenceValidationError, ResolvedInput, ResolvedInputs,
    canonical_dynamodb_number, dynamodb_binary::canonical_binary_text,
};

/// Every bound value carries the source reference used in the wire response.
/// Root invocations have an empty map, so no optional-reference state is
/// needed.
pub struct InvocationBindings {
    values: BTreeMap<String, ResolvedInput>,
    get_request: Option<Box<GetItemRequest>>,
}

impl InvocationBindings {
    /// Reuse the Get request already bound for deduplication. Other invocations
    /// bind when they execute, preserving their validation order.
    pub fn bind_operation(
        &mut self,
        operation: &ReadSequenceNodeOperation,
    ) -> Result<ReadSequenceNodeOperation, ReadSequenceValidationError> {
        match self.get_request.take() {
            Some(request) => Ok(ReadSequenceNodeOperation::Get(request)),
            None => super::inputs::bind_operation(operation, &self.values),
        }
    }

    pub fn resolved_inputs(&self) -> &BTreeMap<String, ResolvedInput> {
        &self.values
    }

    pub fn input_refs(&self) -> BTreeMap<String, ReadSequenceInputReference> {
        self.values
            .iter()
            .map(|(name, input)| (name.clone(), input.reference.clone()))
            .collect()
    }

    pub fn into_input_refs(self) -> BTreeMap<String, ReadSequenceInputReference> {
        self.values
            .into_iter()
            .map(|(name, input)| (name, input.reference))
            .collect()
    }
}

pub fn invocation_bindings(
    node: &ReadSequenceNode,
    resolved: &ResolvedInputs,
) -> Result<Vec<InvocationBindings>, ReadSequenceValidationError> {
    let bindings = if let Some(iterate) = node.iterate.as_deref() {
        iterated_bindings(resolved, iterate)?
    } else if resolved.values().any(Vec::is_empty) {
        Vec::new()
    } else {
        let values = resolved
            .iter()
            .filter_map(|(name, values)| values.first().map(|value| (name.clone(), value.clone())))
            .collect();
        vec![InvocationBindings {
            values,
            get_request: None,
        }]
    };
    deduplicate_get_bindings(node, bindings)
}

fn iterated_bindings(
    resolved: &ResolvedInputs,
    iterate: &str,
) -> Result<Vec<InvocationBindings>, ReadSequenceValidationError> {
    let iterations = resolved.get(iterate).map_or(&[][..], Vec::as_slice);
    if resolved
        .iter()
        .any(|(name, values)| name != iterate && values.is_empty())
    {
        return Ok(Vec::new());
    }
    let mut invocations = Vec::with_capacity(iterations.len());
    for iteration in iterations {
        let mut values = BTreeMap::new();
        for (name, inputs) in resolved {
            let input = if name == iterate {
                iteration
            } else {
                inputs
                    .first()
                    .ok_or(ReadSequenceValidationError::GraphResolutionInvariant { remaining: 1 })?
            };
            values.insert(name.clone(), input.clone());
        }
        invocations.push(InvocationBindings {
            values,
            get_request: None,
        });
    }
    Ok(invocations)
}

fn deduplicate_get_bindings(
    node: &ReadSequenceNode,
    bindings: Vec<InvocationBindings>,
) -> Result<Vec<InvocationBindings>, ReadSequenceValidationError> {
    let ReadSequenceNodeOperation::Get(request) = &node.operation else {
        return Ok(bindings);
    };
    if bindings.len() < 2 {
        return Ok(bindings);
    }
    let mut unique = Vec::with_capacity(bindings.len());
    for mut binding in bindings {
        let request = bind_get_request(request, binding.resolved_inputs())?;
        if unique.iter().all(|binding: &InvocationBindings| {
            binding
                .get_request
                .as_ref()
                .is_none_or(|previous| !same_key(&previous.key, &request.key))
        }) {
            binding.get_request = Some(Box::new(request));
            unique.push(binding);
        }
    }
    Ok(unique)
}

fn same_key(left: &KeyAttributes, right: &KeyAttributes) -> bool {
    left.len() == right.len()
        && left.iter().all(|(name, value)| {
            right
                .get(name)
                .is_some_and(|other| same_value(value, other))
        })
}

fn same_value(left: &AttributeValue, right: &AttributeValue) -> bool {
    match (left, right) {
        (AttributeValue::N(left), AttributeValue::N(right)) => match (
            canonical_dynamodb_number(left),
            canonical_dynamodb_number(right),
        ) {
            (Ok(left), Ok(right)) => left == right,
            _ => left == right,
        },
        (AttributeValue::B(left), AttributeValue::B(right)) => {
            canonical_binary_text(left) == canonical_binary_text(right)
        }
        _ => left == right,
    }
}
