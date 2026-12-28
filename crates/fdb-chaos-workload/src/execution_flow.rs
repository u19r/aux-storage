//! Native membership and shard lease recovery under simulated database faults.
use std::{rc::Rc, sync::Arc};

use execution_provider::{
    constants::SHARD_LEASE_TTL_MS, execution_id::Shard, execution_store::ExecutionStore,
    test_support::recorded_frame,
};

use crate::{
    common::simulation_store,
    imports::*,
    simulation_clock::{SimulationClock, drive_operation},
};

pub(crate) struct ExecutionFlowWorkload {
    context: Rc<WorkloadContext>,
    completed: bool,
}

impl ExecutionFlowWorkload {
    pub(crate) fn new(context: WorkloadContext) -> Self {
        crate::common::consume_noop_options(&context);
        Self {
            context: Rc::new(context),
            completed: false,
        }
    }

    async fn verify_recovery(
        &self,
        db: SimDatabase,
        clock: Arc<SimulationClock>,
    ) -> Result<(), String> {
        // Each client drives its own pair of nodes, including the expiry clock.
        let prefix = format!("execution-flow/{}/", self.context.client_id());
        let probe = Arc::new(CommitReplyLoss::default());
        let driver = kv_backend::foundationdb::FoundationDbBackend::from_simulation(
            Arc::clone(&db),
            Some(prefix.as_bytes()),
            None,
            storage_types::ReadVersionPolicy::Fresh,
            clock.clone(),
        )
        .with_fault_probe(probe.clone());
        let port = kv_backend::KvStore::initialize_format_with_clock(
            driver,
            storage_types::InitialStreamLineages::ONE,
            clock.clone(),
        )
        .await
        .map_err(|error| format!("initialize: {error:?}"))?;
        let store = ExecutionStore::new(Arc::new(port));
        let successor = ExecutionStore::new(Arc::new(
            simulation_store(&db, prefix.as_bytes(), Some(&clock)).await?,
        ));
        let now = TimestampMillis::now();
        let first = store
            .register_node(now)
            .await
            .map_err(|e| format!("register first: {e:?}"))?;
        let second = store
            .register_node(now)
            .await
            .map_err(|e| format!("register second: {e:?}"))?;
        let shard = Shard(self.context.client_id() as u8);
        if !store
            .acquire_shard(shard, first, now)
            .await
            .map_err(|e| format!("acquire: {e:?}"))?
        {
            return Err("initial shard acquisition failed".into());
        }
        if store
            .acquire_shard(shard, second, now)
            .await
            .map_err(|e| format!("contend: {e:?}"))?
        {
            return Err("two nodes acquired an unexpired shard".into());
        }
        let later = now + SHARD_LEASE_TTL_MS + 1;
        if !store
            .acquire_shard(shard, second, later)
            .await
            .map_err(|e| format!("recover: {e:?}"))?
        {
            return Err("expired shard was not recovered".into());
        }
        store
            .release_shard(shard, first)
            .await
            .map_err(|e| format!("stale release: {e:?}"))?;
        let view = store
            .heartbeat(second, later)
            .await
            .map_err(|e| format!("heartbeat: {e:?}"))?;
        if !view.held.contains(&shard) {
            return Err("stale owner released successor lease".into());
        }
        store
            .release_shard(shard, second)
            .await
            .map_err(|e| format!("yield: {e:?}"))?;
        self.verify_owner_flow(&store, &successor, &probe, first, second, now)
            .await?;
        Ok(())
    }
}

impl RustWorkload for ExecutionFlowWorkload {
    async fn setup(&mut self, _: SimDatabase) {}
    async fn start(&mut self, db: SimDatabase) {
        let (clock, requests) = SimulationClock::new();
        let context = Rc::clone(&self.context);
        drive_operation(context, requests, async {
            match self.verify_recovery(db, clock).await {
                Ok(()) => self.completed = true,
                Err(error) => self.context.trace(
                    Severity::Error,
                    "AuxExecutionFlowFailed",
                    details!["Reason" => error],
                ),
            }
        })
        .await;
    }
    async fn check(&mut self, _: SimDatabase) {
        if !self.completed {
            self.context.trace(
                Severity::Error,
                "AuxExecutionFlowIncomplete",
                details!["Completed" => false],
            );
        }
    }
    fn get_metrics(&self, mut out: Metrics) {
        out.push(crate::common::metric_val_u64(
            "aux_execution_flow_completed",
            u64::from(self.completed),
        ));
    }
    fn get_check_timeout(&self) -> f64 {
        60.0
    }
}

fn execution_error(error: execution_provider::errors::ExecutionError) -> String {
    format!("{error:?}")
}

impl ExecutionFlowWorkload {
    async fn verify_owner_flow(
        &self,
        store: &ExecutionStore<kv_backend::KvStore<kv_backend::foundationdb::FoundationDbBackend>>,
        successor_store: &ExecutionStore<
            kv_backend::KvStore<kv_backend::foundationdb::FoundationDbBackend>,
        >,
        probe: &CommitReplyLoss,
        first: execution_provider::execution_id::NodeIncarnation,
        second: execution_provider::execution_id::NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<(), String> {
        use execution_provider::{
            execution_id::{EndpointId, ExecutionId, PendingId, RoutingKey},
            execution_record::{EndpointPin, ExecutionPhase, ExecutionTarget},
            execution_run::ExecutionRun,
            execution_store::{StartCommitted, StartPlan},
            flush::{FlushKind, FlushPlan},
            limiter::StateAccess,
            namespace::NamespaceName,
            service_definition::{HandlerName, ServiceName},
            wire::ProtocolVersion,
        };
        let shard = Shard(self.context.client_id() as u8);
        let id = ExecutionId {
            routing: RoutingKey::in_shard(shard, 1),
            uuid: [1; 16],
        };
        let pin = EndpointPin {
            endpoint: EndpointId([1; 16]),
            version: ProtocolVersion::negotiate(7, 7).unwrap(),
        };
        let name =
            NamespaceName::try_new(format!("execution-{}", self.context.client_id())).unwrap();
        // A lost reply can also affect fixture creation. Resolve the unique
        // name before continuing, without blindly replaying the write.
        let namespace = match store.create_namespace(name.clone()).await {
            Ok(namespace) => namespace,
            Err(execution_provider::errors::ExecutionError::UnknownOutcome) => store
                .lookup_namespace(name)
                .await
                .map_err(execution_error)?,
            Err(error) => return Err(format!("namespace: {error:?}")),
        };
        let make_start = |id, now| StartPlan {
            namespace_access: None,
            namespace,
            caller: None,
            id: PendingId::Known(id),
            target: ExecutionTarget {
                limit_key: None,
                rules: vec![],
                service: ServiceName::parse("Echo".into()).unwrap(),
                handler: HandlerName::parse("echo".into()).unwrap(),
                key: None,
                scope: None,
                access: StateAccess::Stateless,
                idempotency_key: None,
            },
            pin,
            input: recorded_frame("input"),
            node: None,
            now,
            delay_until: None,
            retention_ms: 60000,
            content_type: None,
            set_content_type_if_empty: false,
            random_seed: 1,
        };
        // Start without a local permit. Both a confirmed commit and a
        // deterministic start resolved after reply loss must leave Ready.
        // A client can resend this deterministic id if even the fresh
        // outcome lookup could not establish whether the write landed.
        let start = || store.commit_start(make_start(id, now));
        let result = match start().await {
            Err(execution_provider::errors::ExecutionError::UnknownOutcome) => start().await,
            result => result,
        };
        let address = match result.map_err(|e| format!("parent start: {e:?}"))? {
            StartCommitted::Accepted(address) | StartCommitted::Existing(address, None) => address,
            _ => return Err("parent was not queued for claim".into()),
        };
        let (owned, now) = claim_parent(store, address, first, pin, now).await?;
        let child_id = ExecutionId {
            routing: id.routing,
            uuid: [2; 16],
        };
        let mut run = ExecutionRun::new(owned);
        let plan = run
            .call_plan(recorded_frame("call"), make_start(child_id, now), 1, now)
            .map_err(execution_error)?;
        probe
            .lose_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
        run.committed(
            store
                .commit_flush(plan)
                .await
                .map_err(|e| format!("call: {e:?}"))?,
        )
        .map_err(|e| format!("{e:?}"))?;
        if !matches!(
            store
                .commit_start(make_start(child_id, now))
                .await
                .map_err(execution_error)?,
            StartCommitted::Existing(..)
        ) {
            return Err("duplicate child was created".into());
        }
        let callback = execution_provider::execution_id::CallbackId::try_new(
            address.id,
            execution_provider::execution_id::SignalIndex::try_new(17).unwrap(),
        )
        .unwrap();
        let value = recorded_frame("input").bytes().clone();
        for _ in 0..2 {
            store
                .complete_callback(address.namespace, callback, Ok(value.clone()), None)
                .await
                .map_err(|e| format!("callback: {e:?}"))?;
        }
        let due = run.owned().fence.lease_due();
        let margin = execution_provider::constants::LEASE_SELF_FENCE_MS;
        if run.owned().fence.lapsed(due + (-margin - 1))
            || !run.owned().fence.lapsed(due + (-margin))
        {
            return Err("owner skew margin boundary changed".into());
        }
        let stale = run.stop(FlushKind::Renew, now).map_err(execution_error)?;
        let later = now + execution_provider::constants::EXECUTION_LEASE_MS + 1;
        if !run.owned().fence.lapsed(later) {
            return Err("expired owner remained live".into());
        }
        let scan = successor_store
            .scan_shard(shard, None, 16, later)
            .await
            .map_err(execution_error)?;
        for timer in scan.timers {
            successor_store
                .fire_timer(timer, later, scan.version, None)
                .await
                .map_err(execution_error)?;
        }
        if store
            .find_record(address)
            .await
            .map_err(execution_error)?
            .phase
            != ExecutionPhase::Ready
        {
            return Err("expired running parent was not made ready in one scan".into());
        }
        let (mut successor, later) =
            claim_parent(successor_store, address, second, pin, later).await?;
        if successor.journal.len() != 3
            || successor.journal[1].bytes() != recorded_frame("call").bytes()
        {
            return Err("parent journal order changed".into());
        }
        let renew = FlushPlan::new(&mut successor, vec![], FlushKind::Renew, later)
            .map_err(execution_error)?;
        successor.committed(store.commit_flush(renew).await.map_err(execution_error)?);
        if !matches!(
            store.commit_flush(stale).await,
            Err(execution_provider::errors::ExecutionError::Fenced)
        ) {
            return Err("stale owner committed after takeover".into());
        }
        let mut recovered = ExecutionRun::new(successor);
        let execution_provider::execution_run::RunStep::Flush(inbox) = recovered
            .apply(execution_provider::execution_run::RunEvent::Notified, later)
            .map_err(execution_error)?
        else {
            return Err("callback did not produce inbox commit".into());
        };
        let delivered = recovered
            .committed(store.commit_flush(*inbox).await.map_err(execution_error)?)
            .map_err(|e| format!("{e:?}"))?;
        if delivered.frames.len() != 1 {
            return Err("callback was lost or delivered twice".into());
        }
        Ok(())
    }
}

// An ambiguous claim cannot start an owner. As in the runner, recover
// through the lease timer if the write landed, then read a new Ready stamp.
async fn claim_parent(
    store: &ExecutionStore<kv_backend::KvStore<kv_backend::foundationdb::FoundationDbBackend>>,
    address: execution_provider::execution_address::ExecutionAddress,
    node: execution_provider::execution_id::NodeIncarnation,
    pin: execution_provider::execution_record::EndpointPin,
    mut now: TimestampMillis,
) -> Result<
    (
        execution_provider::execution_store::OwnedExecution,
        TimestampMillis,
    ),
    String,
> {
    let shard = address.id.routing.shard();
    for attempt in 0..3 {
        let page = store
            .scan_shard(shard, None, 16, now)
            .await
            .map_err(execution_error)?;
        let (_, stamp, _) = page
            .ready
            .into_iter()
            .find(|(ready, _, _)| *ready == address)
            .ok_or("missing ready parent")?;
        if let Some(takeover) = store
            .commit_claim_at(address, stamp, node, pin, now, page.version)
            .await
            .map_err(execution_error)?
        {
            let owner = store.load_owned(takeover).await.map_err(execution_error)?;
            return Ok((owner, now));
        }
        if attempt == 2 {
            break;
        }
        now = now + execution_provider::constants::EXECUTION_LEASE_MS + 1;
        let scan = store
            .scan_shard(shard, None, 16, now)
            .await
            .map_err(execution_error)?;
        for timer in scan
            .timers
            .into_iter()
            .filter(|timer| timer.address == address)
        {
            store
                .fire_timer(timer, now, scan.version, None)
                .await
                .map_err(execution_error)?;
        }
    }
    Err("parent claim still unconfirmed after two lease recovery cycles".into())
}

#[derive(Default)]
struct CommitReplyLoss {
    lose_next: std::sync::atomic::AtomicBool,
}
impl kv_backend::KvFaultProbe for CommitReplyLoss {
    fn fail(&self, _: kv_backend::KvFaultCall) -> Option<storage_types::StorageError> {
        None
    }
    fn replace_commit_answer(&self) -> Option<i32> {
        self.lose_next
            .swap(false, std::sync::atomic::Ordering::SeqCst)
            .then_some(1021)
    }
}
