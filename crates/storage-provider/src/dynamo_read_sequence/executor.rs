//! One validated ReadSequence graph over a caller-owned read context.

use std::{cmp::Reverse, collections::BTreeSet, sync::OnceLock};

use async_trait::async_trait;
use storage_types::{
    BatchGetItemRequest, BatchGetItemResponse, ExclusiveStartKey, GetItemRequest, GetItemResponse,
    KeyAttributes, PreparedReadSequenceInputs, QueryRequest, QueryResponse,
    READ_SEQUENCE_DEFAULT_MAX_FANOUT_PER_STEP, READ_SEQUENCE_DEFAULT_MAX_INTERMEDIATE_ITEMS,
    READ_SEQUENCE_DEFAULT_MAX_ROOT_ITEMS, READ_SEQUENCE_DEFAULT_MAX_TOTAL_READ_ITEMS,
    ReadSequenceInvocationPayload, ReadSequenceInvocationResult, ReadSequenceNodeId,
    ReadSequenceNodeResultView, ReadSequencePlan, ReadSequenceQueryContinuation,
    ReadSequenceReplayPage, ReadSequenceRequest, ReadSequenceResponse, ReadSequenceToken,
    ReadSequenceValidationCapabilities, ReadSequenceValidationError, StorageError, StorageResult,
    encode_read_sequence_token, invocation_bindings, plan_read_sequence_with_capabilities,
    prepare_resume_token, validate_resume_token_shape,
};

use super::{
    node::{NodeExecution, NodeOutcome},
    response::{ResponseNodes, enforce_response_limit, response},
};
use crate::{
    CachePublication, ItemReadAttempt, ReadSequenceStepReader, TableMetadataCache,
    batch_get_item_in_attempt, dynamo_range_read::query_for_read_sequence_in_attempt,
    get_item_in_attempt,
};

struct Execution<'a> {
    request: &'a ReadSequenceRequest,
    plan: &'a ReadSequencePlan,
    prepared: &'a PreparedReadSequence,
    resume: Option<&'a ReadSequenceToken>,
    active: BTreeSet<ReadSequenceNodeId>,
    outcomes: Vec<Option<NodeOutcome>>,
    completed: BTreeSet<usize>,
    replay_pages: Vec<ReadSequenceReplayPage>,
    query_continuations: Vec<ReadSequenceQueryContinuation>,
    total_read_items: u32,
    publications: Vec<CachePublication>,
}

/// Where a node's page began, as a replay must read it again.
struct PageStart {
    invocation_ordinal: u32,
    cursor: Option<ExclusiveStartKey>,
    item_limit: u32,
}

/// Executes every selected graph node within the same native read attempt.
/// The caller commits the attempt before publishing returned cache entries.
pub async fn read_sequence_in_attempt<A>(
    attempt: &mut A,
    cache: &TableMetadataCache,
    bindings: &crate::RequestTableBindings,
    prepared: &PreparedReadSequence,
) -> StorageResult<(ReadSequenceResponse, Vec<CachePublication>)>
where
    A: ItemReadAttempt,
{
    let request = &prepared.plan.request;
    if request.read_consistency == storage_types::ReadSequenceConsistency::Transactional
        && !attempt.has_immediate_gsi_consistency()
        && request.nodes.iter().any(|node| match &node.operation {
            storage_types::ReadSequenceNodeOperation::Query(query) => query.index_name.is_some(),
            _ => false,
        })
    {
        return Err(storage_types::ReadSequenceValidationError::TransactionalGsiRejected.into());
    }
    attempt.map_query_get(prepared.mapping(cache))?;
    let mut reader = NativeReadSequenceReader {
        attempt,
        cache,
        bindings,
    };
    execute_read_sequence(&mut reader, prepared).await
}

struct NativeReadSequenceReader<'a, A> {
    attempt: &'a mut A,
    cache: &'a TableMetadataCache,
    bindings: &'a crate::RequestTableBindings,
}

#[async_trait]
impl<A> ReadSequenceStepReader for NativeReadSequenceReader<'_, A>
where A: ItemReadAttempt + Send
{
    async fn get(
        &mut self,
        request: GetItemRequest,
    ) -> StorageResult<(GetItemResponse, Option<CachePublication>)> {
        get_item_in_attempt(self.attempt, self.cache, self.bindings, &request).await
    }

    async fn batch_get_once(
        &mut self,
        request: BatchGetItemRequest,
    ) -> StorageResult<(BatchGetItemResponse, Vec<CachePublication>)> {
        batch_get_item_in_attempt(
            self.attempt,
            self.cache,
            &crate::BatchGetPlan::from(request),
            self.bindings,
        )
        .await
    }

    async fn query(
        &mut self,
        request: QueryRequest,
    ) -> StorageResult<(
        QueryResponse,
        Option<Vec<KeyAttributes>>,
        Option<CachePublication>,
    )> {
        let (page, publication) =
            query_for_read_sequence_in_attempt(self.attempt, self.cache, self.bindings, request)
                .await?;
        Ok((page.response, page.item_cursors, publication))
    }
}

/// Shared ReadSequence graph, limits, and continuation semantics for native
/// attempts and remote Dynamo operation calls.
pub async fn read_sequence_with_reader<R: ReadSequenceStepReader>(
    reader: &mut R,
    request: ReadSequenceRequest,
    capabilities: ReadSequenceValidationCapabilities,
) -> StorageResult<(ReadSequenceResponse, Vec<CachePublication>)> {
    let prepared = PreparedReadSequence::try_new(request, capabilities)?;
    execute_read_sequence(reader, &prepared).await
}

pub(crate) struct PreparedReadSequence {
    pub(super) plan: ReadSequencePlan,
    execution_order: Vec<ReadSequenceNodeId>,
    inputs: Vec<PreparedReadSequenceInputs>,
    resume: Option<ReadSequenceToken>,
    continuation_digests: OnceLock<StorageResult<(String, String)>>,
}

impl PreparedReadSequence {
    pub(crate) fn try_new(
        request: ReadSequenceRequest,
        capabilities: ReadSequenceValidationCapabilities,
    ) -> StorageResult<Self> {
        let mut plan = plan_read_sequence_with_capabilities(request, capabilities)?;
        let resume = prepare_resume_token(&mut plan.request)?;
        if let Some(token) = &resume {
            validate_resume_token_shape(token, &plan)?;
        }
        let execution_order = dependent_first_order(&plan)?;
        let inputs = plan
            .request
            .nodes
            .iter()
            .map(|node| PreparedReadSequenceInputs::new(node, &plan.graph.node_names))
            .collect();
        Ok(Self {
            plan,
            execution_order,
            inputs,
            resume,
            continuation_digests: OnceLock::new(),
        })
    }

    fn continuation_token(&self) -> StorageResult<ReadSequenceToken> {
        let request = &self.plan.request;
        let (request_digest, metadata_digest) = if let Some(resume) = &self.resume {
            (&resume.request_digest, &resume.metadata_digest)
        } else {
            // Fitting a response can try many shorter prefixes. Serialize the
            // original request once, and only if a continuation is needed.
            let (request_digest, metadata_digest) = self
                .continuation_digests
                .get_or_init(|| request.continuation_digests())
                .as_ref()
                .map_err(Clone::clone)?;
            (request_digest, metadata_digest)
        };
        Ok(ReadSequenceToken::new(
            request_digest,
            metadata_digest,
            request.read_consistency,
        ))
    }
}

async fn execute_read_sequence<R: ReadSequenceStepReader>(
    reader: &mut R,
    prepared: &PreparedReadSequence,
) -> StorageResult<(ReadSequenceResponse, Vec<CachePublication>)> {
    let mut execution = Execution::new(prepared);
    let next = execution.run(reader).await?;
    let result = execution.response_for(next)?;
    Ok((result, execution.publications))
}

impl<'a> Execution<'a> {
    fn new(prepared: &'a PreparedReadSequence) -> Self {
        let plan = &prepared.plan;
        let resume = prepared.resume.as_ref();
        let active = resume.map_or_else(
            || {
                (0..plan.request.nodes.len())
                    .map(ReadSequenceNodeId::from_index)
                    .collect()
            },
            |token| active_nodes(plan, token),
        );
        let completed = resume.map_or_else(BTreeSet::new, |token| {
            token.completed_nodes.iter().copied().collect()
        });
        let replay_pages = resume
            .and_then(|token| token.replay_pages.clone())
            .unwrap_or_default();
        let outcomes = (0..plan.request.nodes.len()).map(|_| None).collect();
        Self {
            request: &plan.request,
            plan,
            prepared,
            resume,
            active,
            outcomes,
            completed,
            replay_pages,
            query_continuations: Vec::new(),
            total_read_items: 0,
            publications: Vec::new(),
        }
    }

    async fn run<R: ReadSequenceStepReader>(
        &mut self,
        reader: &mut R,
    ) -> StorageResult<Option<String>> {
        for &node_id in &self.prepared.execution_order {
            if !self.active.contains(&node_id) {
                continue;
            }
            if let Some(parent) = self.replay_pages.last()
                && node_id.index() != parent.node_ordinal
                && !self
                    .plan
                    .graph
                    .depends_on(node_id.index(), parent.node_ordinal)
                && !self
                    .plan
                    .graph
                    .depends_on(parent.node_ordinal, node_id.index())
            {
                continue;
            }
            let Some((execution, replay)) = self.reserve_node(node_id)? else {
                if !self.replay_pages.is_empty() {
                    return Err(ReadSequenceValidationError::TotalReadLimitExceeded {
                        actual: self.total_read_items.saturating_add(1),
                        limit: self
                            .request
                            .max_total_read_items
                            .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_TOTAL_READ_ITEMS),
                    }
                    .into());
                }
                return self.frontier(node_id.index(), None);
            };
            let page_start = PageStart {
                invocation_ordinal: execution.resume_ordinal.unwrap_or(0),
                cursor: execution.cursor.clone(),
                item_limit: execution.item_limit,
            };
            let mut outcome = execution.execute(reader).await?;
            self.record_item_count(
                outcome.item_count,
                replay,
                outcome.continuation.is_some(),
                node_id,
            )?;
            let continuation = outcome.continuation.take();
            self.publications.append(&mut outcome.publications);
            self.outcomes[node_id.index()] = Some(outcome);
            if let Some(cursor) = continuation {
                if !self.plan.graph.consumers[node_id.index()].is_empty() {
                    self.completed.insert(node_id.index());
                    self.remember_page(node_id, page_start, Some(cursor));
                    continue;
                }
                if self.independent_root_queries()
                    && let Some(query_cursor) = cursor.1.clone()
                {
                    self.query_continuations
                        .push(ReadSequenceQueryContinuation {
                            node_ordinal: node_id.index(),
                            invocation_ordinal: cursor.0,
                            query_cursor,
                        });
                    if self.check_response_for(None).is_ok() {
                        continue;
                    }
                    self.query_continuations.pop();
                    if !self.query_continuations.is_empty() {
                        let count = self.outcomes[node_id.index()]
                            .as_ref()
                            .map_or(0, |outcome| outcome.item_count);
                        self.outcomes[node_id.index()] = None;
                        self.total_read_items -= count;
                        return self.frontier(node_id.index(), None);
                    }
                }
                let token = self.frontier(node_id.index(), Some(cursor))?;
                return match self.check_response_for(token.as_deref()) {
                    Ok(()) => Ok(token),
                    Err(error) => self.fit_response(node_id, error),
                };
            }
            self.completed.insert(node_id.index());
            self.remember_page(node_id, page_start, None);
            if let Err(error) = self.check_response_for(None) {
                if !self.replay_pages.is_empty() {
                    return Err(error);
                }
                return self.fit_response(node_id, error);
            }
        }
        self.finish_pending_pages()
    }

    fn remember_page(
        &mut self,
        node_id: ReadSequenceNodeId,
        start: PageStart,
        next: Option<(u32, Option<ExclusiveStartKey>)>,
    ) {
        let index = node_id.index();
        if !matches!(
            self.request.nodes[index].operation,
            storage_types::ReadSequenceNodeOperation::Query(_)
        ) || self.plan.graph.consumers[index].is_empty()
            || next.is_none() && start.invocation_ordinal == 0 && start.cursor.is_none()
            || self
                .replay_pages
                .iter()
                .any(|page| page.node_ordinal == index)
        {
            return;
        }
        self.replay_pages.push(ReadSequenceReplayPage {
            node_ordinal: index,
            start_invocation_ordinal: start.invocation_ordinal,
            start_cursor: start.cursor,
            item_limit: start.item_limit,
            next_invocation_ordinal: next.as_ref().map(|cursor| cursor.0),
            next_cursor: next.and_then(|cursor| cursor.1),
        });
    }

    fn finish_pending_pages(&mut self) -> StorageResult<Option<String>> {
        if let Some(first) = self.query_continuations.first() {
            let token = self.frontier(first.node_ordinal, None)?;
            self.check_response_for(token.as_deref())?;
            return Ok(token);
        }
        while let Some(page) = self.replay_pages.pop() {
            if let Some(ordinal) = page.next_invocation_ordinal {
                let token = self.frontier(page.node_ordinal, Some((ordinal, page.next_cursor)))?;
                self.check_response_for(token.as_deref())?;
                return Ok(token);
            }
        }
        if let Some(node) = self
            .prepared
            .execution_order
            .iter()
            .copied()
            .find(|node| self.active.contains(node) && !self.completed.contains(&node.index()))
        {
            let token = self.frontier(node.index(), None)?;
            self.check_response_for(token.as_deref())?;
            return Ok(token);
        }
        Ok(None)
    }

    fn reserve_node(
        &self,
        node_id: ReadSequenceNodeId,
    ) -> StorageResult<Option<(NodeExecution<'_>, bool)>> {
        // Replayed ancestors bind pending children. Charging them a second
        // time can leave the child with no budget on every continuation page.
        let replay = self
            .resume
            .is_some_and(|token| token.completed_nodes.contains(&node_id.index()));
        let total_limit = self
            .request
            .max_total_read_items
            .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_TOTAL_READ_ITEMS);
        let remaining = if replay {
            total_limit
        } else {
            total_limit.saturating_sub(self.total_read_items)
        };
        if !replay && remaining == 0 && self.total_read_items > 0 {
            return Ok(None);
        }
        let execution = self.node_execution(node_id, remaining)?;
        let reservation = execution.reservation()?;
        if !replay && reservation > remaining {
            if self.total_read_items == 0 {
                return Err(ReadSequenceValidationError::TotalReadLimitExceeded {
                    actual: reservation,
                    limit: total_limit,
                }
                .into());
            }
            return Ok(None);
        }
        Ok(Some((execution, replay)))
    }

    fn record_item_count(
        &mut self,
        count: u32,
        replay: bool,
        continued: bool,
        node_id: ReadSequenceNodeId,
    ) -> StorageResult<()> {
        if replay {
            let expected_continuation = self
                .replay_pages
                .iter()
                .find(|page| page.node_ordinal == node_id.index())
                .is_some_and(|page| page.next_invocation_ordinal.is_some());
            if continued != expected_continuation {
                return Err(ReadSequenceValidationError::StaleToken.into());
            }
            return Ok(());
        }
        let limit = self
            .request
            .max_total_read_items
            .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_TOTAL_READ_ITEMS);
        self.total_read_items = self.total_read_items.checked_add(count).ok_or(
            ReadSequenceValidationError::TotalReadLimitExceeded {
                actual: u32::MAX,
                limit,
            },
        )?;
        if self.total_read_items > limit {
            return Err(ReadSequenceValidationError::TotalReadLimitExceeded {
                actual: self.total_read_items,
                limit,
            }
            .into());
        }
        Ok(())
    }

    fn response_for(&mut self, token: Option<String>) -> StorageResult<ReadSequenceResponse> {
        self.check_response_for(token.as_deref())?;
        Ok(response(
            self.request,
            self.plan,
            &mut self.outcomes,
            prior_completed(self.resume),
            token,
        ))
    }

    fn check_response_for(&self, token: Option<&str>) -> StorageResult<()> {
        self.check_response(token, None)
    }

    fn check_response(
        &self,
        token: Option<&str>,
        candidate: Option<(usize, ReadSequenceNodeResultView<'_>)>,
    ) -> StorageResult<()> {
        enforce_response_limit(
            self.request,
            ResponseNodes {
                plan: self.plan,
                outcomes: &self.outcomes,
                prior_completed: prior_completed(self.resume),
                candidate,
            },
            token,
        )
    }

    fn fit_response(
        &mut self,
        node_id: ReadSequenceNodeId,
        size_error: StorageError,
    ) -> StorageResult<Option<String>> {
        let index = node_id.index();
        let returned = prior_completed(self.resume);
        // A replayed ancestor supplies inputs but was charged on an earlier
        // page.
        if returned.contains(&index) {
            return Err(size_error);
        }
        let original_count = self.outcomes[index]
            .as_ref()
            .map_or(0, |outcome| outcome.item_count);
        if self.query_continuations.is_empty()
            && self.plan.graph.outputs.contains(&node_id)
            && matches!(
                self.request.nodes[index].operation,
                storage_types::ReadSequenceNodeOperation::Query(_)
            )
            && let Some(mut candidate) = self.outcomes[index].take()
            && let Some(token) = self.fit_query_prefix(index, &mut candidate)?
        {
            candidate.item_count = candidate
                .result
                .invocations
                .iter()
                .map(|invocation| invocation.result.item_count())
                .sum();
            self.total_read_items = self.total_read_items - original_count + candidate.item_count;
            self.outcomes[index] = Some(candidate);
            self.completed.remove(&index);
            return Ok(Some(token));
        }
        if self.plan.graph.outputs.iter().any(|output| {
            output.index() != index
                && self.outcomes[output.index()].is_some()
                && !returned.contains(&output.index())
        }) {
            self.outcomes[index] = None;
            self.completed.remove(&index);
            self.total_read_items -= original_count;
            let token = self.frontier(index, None)?;
            self.check_response_for(token.as_deref())?;
            return Ok(token);
        }
        Err(size_error)
    }

    fn fit_query_prefix(
        &self,
        index: usize,
        candidate: &mut NodeOutcome,
    ) -> StorageResult<Option<String>> {
        let result = &mut candidate.result;
        for retained in (1..result.invocations.len()).rev() {
            let token = self.frontier(index, Some((result.invocations[retained].ordinal, None)))?;
            if self
                .check_response(token.as_deref(), Some((index, result.prefix(retained))))
                .is_ok()
            {
                result.invocations.truncate(retained);
                return Ok(token);
            }
        }
        // No whole-invocation prefix fit. Each later trial is a strict prefix
        // of the detached outcome, so discarded suffixes never need restoring.
        let with_cursors = result.invocations.len().min(candidate.item_cursors.len());
        for tail in (0..with_cursors).rev() {
            result.invocations.truncate(tail + 1);
            let Some(cursors) = &mut candidate.item_cursors[tail] else {
                continue;
            };
            while let Some(cursor) = shorten_query(&mut result.invocations[tail], cursors) {
                let token = self.frontier(index, Some(cursor))?;
                if self
                    .check_response(token.as_deref(), Some((index, result.prefix(tail + 1))))
                    .is_ok()
                {
                    return Ok(token);
                }
            }
        }
        Ok(None)
    }

    fn node_execution(
        &self,
        node_id: ReadSequenceNodeId,
        remaining_total: u32,
    ) -> StorageResult<NodeExecution<'_>> {
        let index = node_id.index();
        let node = &self.request.nodes[index];
        let resolved = self.prepared.inputs[index].resolve(node, |source_index| {
            self.outcomes[source_index]
                .as_ref()
                .map(|outcome| &outcome.result)
        })?;
        let bindings = invocation_bindings(node, &resolved)?;
        let root = self.plan.graph.dependencies[index].is_empty();
        let item_limit = if root {
            self.request
                .max_root_items
                .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_ROOT_ITEMS)
        } else {
            self.request
                .max_intermediate_items
                .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_INTERMEDIATE_ITEMS)
        };
        let item_limit = if matches!(
            node.operation,
            storage_types::ReadSequenceNodeOperation::Query(_)
        ) {
            item_limit.min(remaining_total)
        } else {
            item_limit
        };
        let item_limit = self
            .replay_pages
            .iter()
            .find(|page| page.node_ordinal == index)
            .map_or(item_limit, |page| page.item_limit);
        let (resume_ordinal, cursor) = self.resume_position(index);
        Ok(NodeExecution {
            node,
            bindings,
            consistency: self.request.read_consistency,
            resume_ordinal,
            cursor,
            item_limit,
            fanout_limit: self
                .request
                .max_fanout_per_step
                .unwrap_or(READ_SEQUENCE_DEFAULT_MAX_FANOUT_PER_STEP),
        })
    }

    fn resume_position(&self, index: usize) -> (Option<u32>, Option<ExclusiveStartKey>) {
        if let Some(page) = self
            .replay_pages
            .iter()
            .find(|page| page.node_ordinal == index)
        {
            return (
                Some(page.start_invocation_ordinal),
                page.start_cursor.clone(),
            );
        }
        let Some(token) = self.resume else {
            return (None, None);
        };
        if let Some(continuation) = token
            .query_continuations
            .as_ref()
            .and_then(|continuations| {
                continuations
                    .iter()
                    .find(|continuation| continuation.node_ordinal == index)
            })
        {
            return (
                Some(continuation.invocation_ordinal),
                Some(continuation.query_cursor.clone()),
            );
        }
        if token.next_node_ordinal == index {
            (token.invocation_ordinal, token.query_cursor.clone())
        } else {
            (None, None)
        }
    }

    fn frontier(
        &self,
        next: usize,
        cursor: Option<(u32, Option<storage_types::ExclusiveStartKey>)>,
    ) -> StorageResult<Option<String>> {
        let mut token = self.prepared.continuation_token()?;
        token.next_node_ordinal = self
            .query_continuations
            .first()
            .map_or(next, |continuation| continuation.node_ordinal);
        token.query_continuations =
            (!self.query_continuations.is_empty()).then(|| self.query_continuations.clone());
        token.replay_pages = (!self.replay_pages.is_empty()).then(|| self.replay_pages.clone());
        token.completed_nodes = self.completed.iter().copied().collect();
        if let Some((ordinal, query_cursor)) = cursor {
            token.invocation_ordinal = Some(ordinal);
            token.query_cursor = query_cursor;
            token
                .completed_nodes
                .retain(|index| *index != next && !self.plan.graph.depends_on(*index, next));
        }
        Ok(Some(encode_read_sequence_token(&token)?))
    }

    fn independent_root_queries(&self) -> bool {
        self.request.nodes.iter().enumerate().all(|(index, node)| {
            self.plan.graph.dependencies[index].is_empty()
                && matches!(
                    node.operation,
                    storage_types::ReadSequenceNodeOperation::Query(_)
                )
        })
    }
}

fn prior_completed(resume: Option<&ReadSequenceToken>) -> &[usize] {
    resume.map_or(&[], |resume| resume.completed_nodes.as_slice())
}

fn shorten_query(
    invocation: &mut ReadSequenceInvocationResult,
    cursors: &mut Vec<KeyAttributes>,
) -> Option<(u32, Option<ExclusiveStartKey>)> {
    let ReadSequenceInvocationPayload::Query(query) = &mut invocation.result else {
        return None;
    };
    let items = query.items.as_mut()?;
    if items.len() < 2 || items.len() != cursors.len() || query.count as usize != items.len() {
        return None;
    }
    items.pop();
    cursors.pop();
    query.count -= 1;
    let key = cursors.last()?.clone();
    query.last_evaluated_key = Some(key.clone());
    Some((invocation.ordinal, Some(ExclusiveStartKey::Key(key))))
}

fn dependent_first_order(plan: &ReadSequencePlan) -> StorageResult<Vec<ReadSequenceNodeId>> {
    let mut depths = vec![0; plan.request.nodes.len()];
    for node in &plan.graph.topological_order {
        depths[node.index()] = plan.graph.dependencies[node.index()]
            .iter()
            .map(|dependency| depths[dependency.index()] + 1)
            .max()
            .unwrap_or(0);
    }
    let mut remaining = plan.graph.topological_order.clone();
    let mut ordered = Vec::with_capacity(remaining.len());
    let mut scheduled = BTreeSet::new();
    while !remaining.is_empty() {
        let next = remaining
            .iter()
            .enumerate()
            .filter(|(_, node)| {
                plan.graph.dependencies[node.index()]
                    .iter()
                    .all(|dependency| scheduled.contains(dependency))
            })
            .max_by_key(|(_, node)| (depths[node.index()], Reverse(node.index())))
            .map(|(index, _)| index)
            .ok_or_else(|| StorageError::internal("read sequence graph has no ready node"))?;
        let node = remaining.remove(next);
        scheduled.insert(node);
        ordered.push(node);
    }
    Ok(ordered)
}

fn active_nodes(
    plan: &ReadSequencePlan,
    token: &ReadSequenceToken,
) -> BTreeSet<ReadSequenceNodeId> {
    let mut active = (0..plan.request.nodes.len())
        .filter(|index| !token.completed_nodes.contains(index))
        .map(ReadSequenceNodeId::from_index)
        .collect::<BTreeSet<_>>();
    let mut pending = active.iter().copied().collect::<Vec<_>>();
    while let Some(node) = pending.pop() {
        for dependency in &plan.graph.dependencies[node.index()] {
            if active.insert(*dependency) {
                pending.push(*dependency);
            }
        }
    }
    active
}
