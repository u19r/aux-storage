use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use execution_provider::{
    endpoint::EndpointRecord,
    errors::ExecutionError,
    execution_address::ExecutionAddress,
    execution_id::NodeIncarnation,
    execution_run::ExecutionRun,
    execution_store::{ExecutionOperations, OwnedExecution, Takeover},
};
use storage_common::wake::WakeSlot;
use storage_types::TimestampMillis;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::{Instant, timeout},
};

use crate::{
    endpoint_pool::{EndpointPools, Permit},
    request_signer::RequestSigner,
    wake_dispatch::{OwnerWake, WakeDispatch},
};

#[derive(Clone, Copy)]
pub(crate) struct Timeouts {
    pub inactivity: Duration,
    pub abort: Duration,
    pub retry: execution_provider::retry_policy::ResolvedRetryPolicy,
}

pub(crate) struct Invoker {
    pub(crate) needs_slot: tokio::sync::Notify,
    disable_eager_state: bool,
    pub node: NodeIncarnation,
    pub(crate) stopping: watch::Sender<bool>,
    runs: Mutex<tokio::task::JoinSet<()>>,
    pub(crate) store: Arc<dyn ExecutionOperations>,
    pub(crate) catalog: Arc<crate::catalog_cache::CatalogCache>,
    pub(crate) shard_wakes: [watch::Sender<()>; 256],
    dispatch: Arc<WakeDispatch>,
    pub(crate) slots: Arc<Semaphore>,
    default_inactivity: Duration,
    default_retry: execution_provider::retry_policy::ResolvedRetryPolicy,
    pub(crate) pools: EndpointPools,
    completions: [watch::Sender<()>; 256],
}

impl Invoker {
    pub fn new(
        store: Arc<dyn ExecutionOperations>,
        signer: Arc<RequestSigner>,
        catalog: Arc<crate::catalog_cache::CatalogCache>,
        node: NodeIncarnation,
        settings: crate::ExecutionSettings,
        dispatch: Arc<WakeDispatch>,
    ) -> Self {
        Self {
            disable_eager_state: settings.disable_eager_state,
            needs_slot: tokio::sync::Notify::new(),
            default_retry: settings.retry,
            default_inactivity: settings.inactivity,
            catalog,
            shard_wakes: std::array::from_fn(|_| watch::channel(()).0),
            dispatch,
            node,
            stopping: watch::channel(false).0,
            runs: Mutex::default(),
            store,
            slots: Arc::new(Semaphore::new(settings.permits.get() as usize)),
            pools: EndpointPools::new(
                signer,
                settings.endpoint_in_flight.get() as usize,
                settings.endpoint_http2_connections,
            ),
            completions: std::array::from_fn(|_| watch::channel(()).0),
        }
    }

    pub(crate) fn owner_wake(&self, address: ExecutionAddress) -> OwnerWake {
        self.dispatch.register(self.store.clone(), address)
    }

    pub(crate) fn stop(&self) -> tokio::task::JoinSet<()> {
        let mut runs = self
            .runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.stopping.send_replace(true);
        std::mem::take(&mut *runs)
    }

    /// Serialize a start with `stop`, so shutdown either sees what started or
    /// prevents it.
    pub(crate) fn unless_stopping(&self, start: impl FnOnce()) {
        let _runs = self
            .runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*self.stopping.borrow() {
            start();
        }
    }

    pub fn reserve(&self, record: &EndpointRecord) -> Result<Option<Permit>, ExecutionError> {
        if *self.stopping.borrow() {
            return Ok(None);
        }
        let Ok(local) = self.slots.clone().try_acquire_owned() else {
            self.needs_slot.notify_one();
            return Ok(None);
        };
        Ok(self.pools.reserve(record, local)?)
    }

    // Unkeyed children inherit the parent's shard. Use the output hash
    // so each child doesn't wake the parent's result waiter.
    pub(crate) fn completion(&self, output: WakeSlot) -> &watch::Sender<()> {
        &self.completions[usize::from(output.index()) % self.completions.len()]
    }

    pub(crate) fn signal(&self, address: ExecutionAddress) {
        self.shard_wakes[address.id.routing.shard().0 as usize].send_replace(());
    }

    pub(crate) async fn follow_up(
        self: &Arc<Self>,
        mut next: Takeover,
        local: OwnedSemaphorePermit,
    ) {
        let address = next.address();
        let wake = self.owner_wake(address);
        next.load_after_registration();
        // Commit already succeeded. A failed load leaves the lease as the
        // durable recovery path, without changing the caller's receipt.
        let Ok(Ok(owned)) = timeout(Duration::from_secs(9), self.store.load_owned(next)).await
        else {
            return;
        };
        let Some(pin) = owned.record.pin else { return };
        let Ok(Ok(endpoint)) = timeout(
            Duration::from_secs(9),
            self.catalog.get_pinned(address.namespace, pin.endpoint),
        )
        .await
        else {
            return;
        };
        let Some(service) = endpoint
            .services
            .iter()
            .find(|s| s.definition.name == owned.record.target.service)
        else {
            return;
        };
        let Ok(Some(permit)) = self.pools.reserve(&endpoint, local) else {
            // Endpoint capacity can change while the notification commits.
            let mut run = ExecutionRun::new(owned);
            if crate::invocation_attempt::yield_run(self, &mut run)
                .await
                .is_ok()
            {
                self.signal(address);
            }
            return;
        };
        let timeouts = self.route_timeouts(service, &owned.record.target.handler);
        self.spawn_with_wake(owned, permit, timeouts, wake, None);
    }

    pub(crate) async fn dispatch_ready(
        self: &Arc<Self>,
        address: ExecutionAddress,
        stamp: [u8; 12],
        route: execution_provider::shard_rows::ReadyRoute,
        local: OwnedSemaphorePermit,
        version: Option<(storage_types::ReadVersion, Instant)>,
    ) {
        let (current, pinned);
        let (service, endpoint) = match route.endpoint {
            Some(id) => {
                let Ok(record) = self.catalog.get_pinned(address.namespace, id).await else {
                    return;
                };
                pinned = record;
                let Some(service) = pinned
                    .services
                    .iter()
                    .find(|s| s.definition.name == route.service)
                else {
                    return;
                };
                (service, pinned.as_ref())
            }
            None => {
                let Ok(record) = self
                    .catalog
                    .get_service(address.namespace, &route.service)
                    .await
                else {
                    return;
                };
                current = record;
                (&current.0, &current.1)
            }
        };
        let pin = execution_provider::execution_record::EndpointPin {
            endpoint: endpoint.id,
            version: endpoint.version,
        };
        let Ok(Some(permit)) = self.pools.reserve(endpoint, local) else {
            return;
        };
        let wake = self.owner_wake(address);
        let version = version
            .filter(|(_, started)| started.elapsed() < Duration::from_secs(2))
            .map(|(version, _)| version);
        let Ok(Some(next)) = self
            .store
            .commit_claim_at(
                address,
                stamp,
                self.node,
                pin,
                TimestampMillis::now(),
                version,
            )
            .await
        else {
            return;
        };
        let Ok(owner) = self.store.load_owned(next).await else {
            return;
        };
        let timeouts = self.route_timeouts(service, &owner.record.target.handler);
        self.spawn_with_wake(owner, permit, timeouts, wake, None);
    }

    pub(crate) fn start_interest(
        &self,
        plan: &execution_provider::execution_store::StartPlan,
    ) -> Option<OwnerWake> {
        let execution_provider::execution_id::PendingId::Known(id) = plan.id else {
            return None;
        };
        plan.node.map(|_| {
            self.owner_wake(ExecutionAddress {
                namespace: plan.namespace,
                id,
            })
        })
    }

    pub(crate) fn spawn_with_wake(
        self: &Arc<Self>,
        owned: OwnedExecution,
        permit: Permit,
        timeouts: Timeouts,
        wake: OwnerWake,
        reply: Option<tokio::sync::oneshot::Sender<crate::CompletedResult>>,
    ) {
        let invoker = self.clone();
        // Serialize registration with shutdown. A claim that finishes after
        // shutdown is recovered by its lease and cannot launch another run.
        let mut runs = self
            .runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *self.stopping.borrow() {
            return;
        }
        while runs.try_join_next().is_some() {}
        runs.spawn(invoker.run_successors(owned, permit, timeouts, wake, reply));
    }

    async fn run_successors(
        self: Arc<Self>,
        mut owned: OwnedExecution,
        permit: Permit,
        mut timeouts: Timeouts,
        mut wake: OwnerWake,
        mut reply: Option<tokio::sync::oneshot::Sender<crate::CompletedResult>>,
    ) {
        loop {
            let address = owned.fence.address();
            if self.disable_eager_state {
                owned.state.values.clear();
                owned.state.partial = owned.record.target.key.is_some();
            }
            let Ok(next) = crate::invocation_attempt::execute(
                &self,
                owned,
                &permit,
                timeouts,
                &mut wake,
                reply.take(),
            )
            .await
            else {
                break;
            };
            self.completion(address.output_slot()).send_replace(());
            let Some(mut next) = next else { break };
            // Immediate handover is restricted to the same endpoint. Keep
            // both permits until the successor finishes, including on
            // failure.
            if next.address() != address {
                timeouts = Timeouts {
                    inactivity: next.inactivity.unwrap_or(self.default_inactivity),
                    abort: next.abort,
                    retry: execution_provider::retry_policy::ResolvedRetryPolicy::resolve_with(
                        next.retry.0.as_ref(),
                        next.retry.1.as_ref(),
                        self.default_retry,
                    ),
                };
            }
            wake = self.owner_wake(next.address());
            next.load_after_registration();
            let Ok(Ok(successor)) =
                timeout(Duration::from_secs(9), self.store.load_owned(next)).await
            else {
                break;
            };
            owned = successor;
        }
    }

    fn route_timeouts(
        &self,
        service: &execution_provider::service_definition::ServiceRecord,
        handler: &execution_provider::service_definition::HandlerName,
    ) -> Timeouts {
        let definition = &service.definition;
        let options = definition.find_handler(handler).map(|h| &h.options);
        self.timeouts(&definition.options, options)
    }

    pub(crate) fn timeouts(
        &self,
        service: &execution_provider::service_definition::ServiceOptions,
        options: Option<&execution_provider::service_definition::ServiceOptions>,
    ) -> Timeouts {
        Timeouts {
            retry: execution_provider::retry_policy::ResolvedRetryPolicy::resolve_with(
                options.and_then(|o| o.retry.as_ref()),
                service.retry.as_ref(),
                self.default_retry,
            ),
            inactivity: options
                .and_then(|o| o.inactivity_timeout)
                .or(service.inactivity_timeout)
                .unwrap_or(self.default_inactivity),
            abort: options
                .and_then(|o| o.abort_timeout)
                .or(service.abort_timeout)
                .unwrap_or(Duration::from_secs(600)),
        }
    }
}
