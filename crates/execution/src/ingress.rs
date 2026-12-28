use std::time::Duration;

use bytes::Bytes;
use execution_provider::{
    constants::MIN_INGRESS_RESULT_RETENTION_MS,
    endpoint::EndpointRecord,
    errors::ExecutionError,
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, IdOrigin, NodeIncarnation, RoutingKey, Scope},
    execution_record::{EndpointPin, ExecutionTarget},
    execution_store::{CompletedResult, OutputState, StartCommitted, StartPlan},
    limiter::StateAccess,
    namespace::{NamespaceAccess, NamespaceId, NamespaceName},
    notification_effects::Caller,
    service_definition::{
        HandlerAccess, HandlerDefinition, HandlerName, ServiceKind, ServiceName, ServiceRecord,
    },
    wire::Frame,
};
use execution_sdk::{StartRequest, Started};
use storage_types::TimestampMillis;
use uuid::Uuid;

use crate::{
    ExecutionService,
    endpoint_pool::Permit,
    errors::AttemptError,
    invoker::{Invoker, Timeouts},
    wake_dispatch::OwnerWake,
};

fn milliseconds(duration: Duration) -> Result<i64, ExecutionError> {
    duration
        .as_millis()
        .try_into()
        .map_err(|_| ExecutionError::EntryTooLarge)
}

impl ExecutionService {
    pub async fn namespace_id(&self, name: NamespaceName) -> Result<NamespaceId, ExecutionError> {
        self.catalog.get_namespace(&name).await
    }

    pub async fn start(&self, request: StartRequest) -> Result<Started, ExecutionError> {
        Ok(self.start_with_reply(request, None).await?.1)
    }

    async fn start_with_reply(
        &self,
        request: StartRequest,
        reply: Option<tokio::sync::oneshot::Sender<CompletedResult>>,
    ) -> Result<(NamespaceId, Started), ExecutionError> {
        let access = self
            .catalog
            .get_namespace_access(&request.namespace)
            .await?;
        let namespace = access.id();
        let route = self
            .catalog
            .get_service(namespace, &request.service)
            .await?;
        let service = &route.0.definition;
        let endpoint = &route.1;
        if service.ingress_private {
            return Err(ExecutionError::HandlerNotFound);
        }
        let handler = service
            .find_handler(&request.handler)
            .ok_or(ExecutionError::HandlerNotFound)?;
        let timeouts = self
            .invoker
            .timeouts(&service.options, Some(&handler.options));
        let now = TimestampMillis::now();
        let scheduled_at = request
            .delay
            .filter(|delay| !delay.is_zero())
            .map(|delay| {
                now.timestamp_millis()
                    .checked_add(milliseconds(delay)?)
                    .map(TimestampMillis::from_timestamp)
                    .ok_or(ExecutionError::EntryTooLarge)
            })
            .transpose()?;
        let rules = self
            .resolve_limits(
                namespace,
                request.scope.as_deref(),
                request.limit_key.as_deref(),
            )
            .await?;
        let permit = if scheduled_at.is_none() {
            self.invoker.reserve(endpoint)?
        } else {
            None
        };
        let plan = build_start_plan(
            StartInput::from(request),
            StartSource::Ingress(access),
            &route,
            StartContext {
                handler,
                now,
                scheduled_at,
                node: permit.as_ref().map(|_| self.invoker.node),
                rules,
            },
        )?;
        let interest = self.invoker.start_interest(&plan);
        let (address, existing, scheduled_at) = match self.store.commit_start(plan).await? {
            StartCommitted::Existing(address, original) => (address, true, original),
            StartCommitted::Accepted(address) => {
                self.start_workers();
                self.invoker.signal(address);
                (address, false, scheduled_at)
            }
            StartCommitted::RunHere(owned) => {
                let address = owned.fence.address();
                // A generated id becomes visible to its caller only after this
                // registration.
                let wake = interest.unwrap_or_else(|| self.invoker.owner_wake(address));
                self.invoker.spawn_with_wake(
                    *owned,
                    permit.ok_or(ExecutionError::Capacity)?,
                    timeouts,
                    wake,
                    reply,
                );
                (address, false, scheduled_at)
            }
        };
        let started = Started {
            id: address.id,
            existing,
            scheduled_at,
        };
        Ok((namespace, started))
    }

    pub async fn call(
        &self,
        request: StartRequest,
    ) -> Result<(ExecutionId, CompletedResult), ExecutionError> {
        let (reply, local) = tokio::sync::oneshot::channel();
        let (namespace, started) = self.start_with_reply(request, Some(reply)).await?;
        // The first local owner can answer directly. Reattach on handoff or
        // failure. Bound the wait so remote kill and purge remain observable.
        if let Ok(Ok(result)) = tokio::time::timeout(Duration::from_secs(1), local).await {
            return Ok((started.id, result));
        }
        Ok((started.id, self.await_result(namespace, started.id).await?))
    }

    pub async fn find_output(
        &self,
        namespace: NamespaceId,
        id: ExecutionId,
    ) -> Result<Option<CompletedResult>, ExecutionError> {
        Ok(
            match self
                .store
                .find_output(ExecutionAddress { namespace, id })
                .await?
            {
                OutputState::Pending => None,
                OutputState::Completed(result) => Some(result),
            },
        )
    }

    pub async fn await_result(
        &self,
        namespace: NamespaceId,
        id: ExecutionId,
    ) -> Result<CompletedResult, ExecutionError> {
        let address = ExecutionAddress { namespace, id };
        let mut stopping = self.invoker.stopping.subscribe();
        let slot = address.output_slot();
        let mut local = self.invoker.completion(slot).subscribe();
        let board = self.store.wake_board();
        let _interest = board.as_ref().map(|board| board.register(slot));
        let mut remote = board.as_ref().map(|board| board.subscribe(slot));
        let mut failed_reads = 0;
        loop {
            let covered = remote
                .as_mut()
                .is_some_and(|rx| rx.borrow_and_update().covered());
            match self.find_output(namespace, id).await {
                Ok(Some(result)) => return Ok(result),
                Ok(None) => failed_reads = 0,
                // A saturated read lane does not invalidate an accepted call.
                // The completion wake may already be consumed, so poll again.
                Err(ExecutionError::Storage(error))
                    if error.class().is_retryable() && failed_reads < 2 =>
                {
                    failed_reads += 1;
                }
                Err(error) => return Err(error),
            }
            // A yielded owner now runs elsewhere. The caller can attach again
            // through any live listener without keeping shutdown open.
            if *stopping.borrow() {
                return Err(ExecutionError::Capacity);
            }
            tokio::select! {
                _ = stopping.changed() => return Err(ExecutionError::Capacity),
                changed = local.changed() => changed.map_err(|_| ExecutionError::Capacity)?,
                changed = async { match remote.as_mut() { Some(rx) => rx.changed().await, None => std::future::pending().await } } => changed.map_err(|_| ExecutionError::Capacity)?,
                _ = tokio::time::sleep(Duration::from_secs(1)), if !covered || failed_reads > 0 => {}
            }
        }
    }
}

enum StartSource {
    Ingress(NamespaceAccess),
    Child {
        parent: ExecutionAddress,
        generation: u64,
        index: u32,
        result_completion: Option<u32>,
    },
}

struct StartContext<'a> {
    handler: &'a HandlerDefinition,
    now: TimestampMillis,
    scheduled_at: Option<TimestampMillis>,
    node: Option<NodeIncarnation>,
    rules: Vec<execution_provider::rules::RuleLimit>,
}

fn build_start_plan(
    request: StartInput,
    source: StartSource,
    route: &(ServiceRecord, EndpointRecord),
    context: StartContext<'_>,
) -> Result<StartPlan, ExecutionError> {
    let StartContext {
        handler,
        now,
        scheduled_at,
        node,
        rules,
    } = context;
    let (namespace, namespace_access, command, caller) = match source {
        StartSource::Ingress(access) => (access.id(), Some(access), None, None),
        StartSource::Child {
            parent,
            generation,
            index,
            result_completion,
        } => {
            let caller = result_completion.map(|completion_id| Caller {
                id: parent.id,
                generation,
                completion_id,
            });
            (
                parent.namespace,
                None,
                Some((parent.id, generation, index)),
                caller,
            )
        }
    };
    let random = Uuid::new_v4().as_u128();
    let service = &route.0.definition;
    let endpoint = &route.1;
    if (service.kind != ServiceKind::Stateless) != request.key.is_some() {
        return Err(ExecutionError::HandlerNotFound);
    }
    let lazy = handler
        .options
        .lazy_state
        .or(service.options.lazy_state)
        .unwrap_or(false);
    let access = match service.kind {
        ServiceKind::Stateless => StateAccess::Stateless,
        ServiceKind::Keyed => match handler.access {
            Some(HandlerAccess::Shared) => StateAccess::Shared { lazy },
            Some(HandlerAccess::WorkflowRun) => return Err(ExecutionError::HandlerNotFound),
            _ => StateAccess::Exclusive { lazy },
        },
        ServiceKind::Workflow => StateAccess::Workflow {
            run: handler.access == Some(HandlerAccess::WorkflowRun),
            lazy,
        },
    };

    let scope = request.scope.map(Scope::try_new).transpose()?;
    let workflow_run = matches!(access, StateAccess::Workflow { run: true, .. });
    let origin = if workflow_run {
        IdOrigin::WorkflowRun {
            scope: scope.as_ref(),
            service: request.service.as_str(),
            key: request
                .key
                .as_deref()
                .ok_or(ExecutionError::HandlerNotFound)?,
        }
    } else if let Some(idempotency_key) = request.idempotency_key.as_deref() {
        IdOrigin::Idempotent {
            scope: scope.as_ref(),
            service: request.service.as_str(),
            key: request.key.as_deref(),
            handler: request.handler.as_str(),
            idempotency_key,
        }
    } else if let Some((caller, generation, command_index)) = command {
        IdOrigin::Command {
            caller,
            generation,
            command_index,
        }
    } else {
        IdOrigin::Versionstamped
    };
    // Workflow and idempotency identities derive placement from their
    // own inputs. Only unkeyed starts and commands need caller placement.
    let routing = match origin {
        IdOrigin::Command { .. } | IdOrigin::Versionstamped => request.key.as_ref().map_or(
            command.map_or(RoutingKey(random as u64), |(caller, _, _)| caller.routing),
            |key| RoutingKey::of_key(scope.as_ref(), key.as_bytes()),
        ),
        _ => RoutingKey(0),
    };
    let id = ExecutionId::derive(origin, routing);
    let default_retention = Duration::from_secs(86400);
    let mut retention = handler
        .options
        .journal_retention
        .or(service.options.journal_retention)
        .unwrap_or(default_retention);
    if workflow_run {
        retention = retention.max(
            handler
                .options
                .workflow_retention
                .or(service.options.workflow_retention)
                .unwrap_or(default_retention),
        );
    } else if request.idempotency_key.is_some() {
        retention = retention.max(
            handler
                .options
                .idempotency_retention
                .or(service.options.idempotency_retention)
                .unwrap_or(default_retention),
        );
    }
    Ok(StartPlan {
        namespace_access,
        namespace,
        id,
        caller,
        node,
        now,
        delay_until: scheduled_at,
        target: ExecutionTarget {
            access,
            service: request.service,
            handler: request.handler,
            key: request.key,
            scope: scope.map(Scope::into_string),
            limit_key: request.limit_key,
            rules,
            idempotency_key: request.idempotency_key,
        },
        pin: EndpointPin {
            endpoint: endpoint.id,
            version: endpoint.version,
        },
        input: Frame::input(request.headers, request.body)?,
        retention_ms: milliseconds(retention)?.max(if command.is_none() {
            MIN_INGRESS_RESULT_RETENTION_MS
        } else {
            0
        }),
        random_seed: (random >> 64) as u64,
        content_type: handler
            .output
            .as_ref()
            .and_then(|output| output.content_type.clone()),
        set_content_type_if_empty: handler
            .output
            .as_ref()
            .is_some_and(|output| output.set_content_type_if_empty),
    })
}

pub(crate) struct LocalChild {
    pub(crate) permit: Permit,
    pub(crate) wake: OwnerWake,
    pub(crate) timeouts: Timeouts,
}

impl Invoker {
    pub(crate) async fn prepare_child(
        &self,
        owner: &execution_provider::execution_store::OwnedExecution,
        index: u32,
        call: execution_provider::wire::CallCommand,
    ) -> Result<(StartPlan, Option<LocalChild>), AttemptError> {
        use tokio::time::timeout;
        let service = ServiceName::parse(call.service).map_err(|_| AttemptError::Failed)?;
        let budget = || crate::invocation_attempt::operation_budget(owner);
        let parent = owner.fence.address();
        let generation = owner.record.random_seed;
        let route = timeout(
            budget(),
            self.catalog.get_service(parent.namespace, &service),
        )
        .await
        .map_err(|_| AttemptError::Abandoned)?
        .map_err(|_| AttemptError::Failed)?;
        let now = TimestampMillis::now();
        let scheduled_at = call
            .invoke_time
            .map(|time| {
                i64::try_from(time)
                    .map(TimestampMillis::from_timestamp)
                    .map_err(|_| AttemptError::Failed)
            })
            .transpose()?
            .filter(|time| *time > now);
        let permit = if scheduled_at.is_none() {
            self.reserve(&route.1).map_err(|_| AttemptError::Failed)?
        } else {
            None
        };
        let rules = if let Some(scope) = call.scope.as_deref() {
            let rules = timeout(budget(), self.catalog.get_rules(parent.namespace))
                .await
                .map_err(|_| AttemptError::Abandoned)?
                .map_err(|_| AttemptError::Failed)?;
            execution_provider::rules::resolve(scope, call.limit_key.as_deref(), &rules)
                .map_err(|_| AttemptError::Failed)?
        } else {
            Vec::new()
        };
        let request = StartInput {
            service,
            handler: HandlerName::parse(call.handler).map_err(|_| AttemptError::Failed)?,
            key: call.key,
            scope: call.scope,
            limit_key: call.limit_key,
            idempotency_key: call.idempotency_key,
            headers: call.headers,
            body: call.body,
        };
        let definition = &route.0.definition;
        let handler = definition
            .find_handler(&request.handler)
            .ok_or(AttemptError::Failed)?;
        let plan = build_start_plan(
            request,
            StartSource::Child {
                parent,
                generation,
                index,
                result_completion: call.result_completion,
            },
            &route,
            StartContext {
                handler,
                now,
                scheduled_at,
                node: permit.as_ref().map(|_| self.node),
                rules,
            },
        )
        .map_err(|error| match error {
            ExecutionError::ProtocolViolation(fault) => {
                AttemptError::Reported(execution_provider::errors::RunFailure::Protocol(fault))
            }
            _ => AttemptError::Failed,
        })?;
        let local = permit
            .zip(self.start_interest(&plan))
            .map(|(permit, wake)| LocalChild {
                permit,
                wake,
                timeouts: self.timeouts(&definition.options, Some(&handler.options)),
            });
        Ok((plan, local))
    }
}

struct StartInput {
    service: ServiceName,
    handler: HandlerName,
    key: Option<String>,
    scope: Option<String>,
    limit_key: Option<String>,
    idempotency_key: Option<String>,
    headers: Vec<(String, Bytes)>,
    body: Bytes,
}

impl From<StartRequest> for StartInput {
    fn from(request: StartRequest) -> Self {
        Self {
            service: request.service,
            handler: request.handler,
            key: request.key,
            scope: request.scope,
            limit_key: request.limit_key,
            idempotency_key: request.idempotency_key,
            headers: request.headers,
            body: request.body,
        }
    }
}
