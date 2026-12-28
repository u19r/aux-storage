use crate::{common::*, constants::*, imports::*};

pub(crate) struct PubsubDeliveryWorkload {
    pub(crate) name: String,
    pub(crate) profile: String,
    pub(crate) operation_count: u64,
    pub(crate) recreate_topic: bool,
    pub(crate) artifact_root: String,
    pub(crate) client_id: i32,
    pub(crate) client_count: i32,
    pub(crate) active_client_count: i32,
    pub(crate) setup_count: u64,
    pub(crate) start_count: u64,
    pub(crate) check_count: u64,
    pub(crate) publish_count: u64,
    pub(crate) unknown_publish_count: u64,
    pub(crate) unknown_materialization_count: u64,
    pub(crate) publish_audit_count: u64,
    pub(crate) publish_attempts: Vec<fdb_chaos_model::PublishAttempt>,
    pub(crate) observed_publish_acceptances: BTreeSet<String>,
    pub(crate) claim_count: u64,
    pub(crate) unknown_claim_count: u64,
    pub(crate) duplicate_claim_reject_count: u64,
    pub(crate) delivered_count: u64,
    pub(crate) failed_count: u64,
    pub(crate) retry_reschedule_count: u64,
    pub(crate) retry_claim_count: u64,
    pub(crate) direct_scan_count: u64,
    pub(crate) terminal_duplicate_reject_count: u64,
    pub(crate) orphan_check_count: u64,
    pub(crate) unknown_delivery_count: u64,
    pub(crate) terminal_effect_audit_count: u64,
    pub(crate) error_count: u64,
    pub(crate) topic_arn: Option<TopicArn>,
    pub(crate) subscription_arns: Vec<SubscriptionArn>,
    pub(crate) message_id: Option<PubsubMessageId>,
    pub(crate) delivery_record_ids: Vec<DeliveryRecordId>,
    pub(crate) context: std::rc::Rc<WorkloadContext>,
    pub(crate) clock: Option<Arc<crate::simulation_clock::SimulationClock>>,
}

impl PubsubDeliveryWorkload {
    pub(crate) fn new(name: String, context: WorkloadContext) -> Self {
        let profile = option_or_default_string(&context, OPTION_PROFILE, "smoke");
        let operation_count = option_or_default(&context, OPTION_OPERATION_COUNT, 1_u64).max(1);
        let _: u64 = option_or_default(&context, OPTION_HISTORY_SAMPLE_LIMIT, 0_u64);
        let artifact_root =
            option_or_default_string(&context, OPTION_ARTIFACT_ROOT, "run-artifacts/fdb-chaos");
        let client_id = context.client_id();
        let client_count = context.client_count();
        let active_client_count =
            option_or_default(&context, OPTION_ACTIVE_CLIENT_COUNT, 1_i32).clamp(1, client_count);
        Self {
            name,
            profile,
            operation_count,
            recreate_topic: option_or_default(&context, OPTION_RECREATE_COUNT, 0_u64) != 0,
            artifact_root,
            client_id,
            client_count,
            active_client_count,
            setup_count: 0,
            start_count: 0,
            check_count: 0,
            publish_count: 0,
            unknown_publish_count: 0,
            unknown_materialization_count: 0,
            publish_audit_count: 0,
            publish_attempts: Vec::new(),
            observed_publish_acceptances: BTreeSet::new(),
            claim_count: 0,
            unknown_claim_count: 0,
            duplicate_claim_reject_count: 0,
            delivered_count: 0,
            failed_count: 0,
            retry_reschedule_count: 0,
            retry_claim_count: 0,
            direct_scan_count: 0,
            terminal_duplicate_reject_count: 0,
            orphan_check_count: 0,
            unknown_delivery_count: 0,
            terminal_effect_audit_count: 0,
            error_count: 0,
            topic_arn: None,
            subscription_arns: Vec::new(),
            message_id: None,
            delivery_record_ids: Vec::new(),
            context: std::rc::Rc::new(context),
            clock: None,
        }
    }

    pub(crate) fn driver(
        &self,
        db: SimDatabase,
    ) -> Result<kv_backend::foundationdb::FoundationDbBackend, String> {
        Ok(
            kv_backend::foundationdb::FoundationDbBackend::from_simulation(
                db,
                Some(b"aux-storage/fdb-chaos/pubsub-delivery/"),
                None,
                storage_types::ReadVersionPolicy::Fresh,
                crate::simulation_clock::phase_clock(self.clock.as_ref())?,
            ),
        )
    }

    pub(crate) async fn provider(
        &self,
        db: SimDatabase,
    ) -> Result<Arc<kv_backend::KvStore<kv_backend::foundationdb::FoundationDbBackend>>, String>
    {
        let clock = self
            .clock
            .as_ref()
            .ok_or("simulation phase clock is absent")?;
        let store = kv_backend::KvStore::initialize_format_with_clock(
            self.driver(db)?,
            storage_types::InitialStreamLineages::ONE,
            clock.clone(),
        )
        .await
        .map_err(|error| storage_error_detail(&error))?
        .with_metadata_cache_ttl(SIMULATION_METADATA_CACHE_TTL);
        Ok(Arc::new(store))
    }

    pub(crate) fn is_active_client(&self) -> bool {
        self.client_id < self.active_client_count
    }

    pub(crate) fn topic_name(&self) -> String {
        "FdbChaosPubsubDelivery".to_string()
    }

    pub(crate) fn queue_name(&self, index: u64) -> String {
        format!("FdbChaosPubsubDeliveryQueue{index}")
    }

    pub(crate) fn endpoint_for(&self, index: u64) -> String {
        format!(
            "arn:aws:sqs:us-east-1:000000000000:{}",
            self.queue_name(index)
        )
    }

    pub(crate) fn message_body(&self, sequence: u64) -> String {
        // Over half the page byte budget forces the two accepted destinations
        // into separate commits and exposes durable cursor progress.
        format!(
            "pubsub-delivery-message-{sequence}:{}",
            "x".repeat(600 * 1024)
        )
    }

    pub(crate) fn trace_phase(&self, phase: &'static str) {
        self.context.trace(
            Severity::Info,
            "AuxStorageFdbChaosPubsubDeliveryPhase",
            details![
                "Layer" => "aux-storage",
                "Workload" => &self.name,
                "Profile" => &self.profile,
                "Phase" => phase,
                "ClientId" => self.client_id,
                "ClientCount" => self.client_count,
                "ActiveClientCount" => self.active_client_count,
                "OperationCount" => self.operation_count,
                "ArtifactRoot" => &self.artifact_root,
            ],
        );
    }

    pub(crate) fn trace_operation(&self, phase: &'static str, operation: &'static str) {
        self.context.trace(
            Severity::Info,
            "AuxStorageFdbChaosPubsubDeliveryOperation",
            details![
                "Layer" => "aux-storage",
                "Workload" => &self.name,
                "Profile" => &self.profile,
                "Phase" => phase,
                "Operation" => operation,
                "ClientId" => self.client_id,
            ],
        );
    }

    pub(crate) fn trace_error(&mut self, phase: &'static str, error: String) {
        self.error_count += 1;
        self.context.trace(
            Severity::Error,
            "AuxStorageFdbChaosPubsubDeliveryError",
            details![
                "Layer" => "aux-storage",
                "Workload" => &self.name,
                "Phase" => phase,
                "ClientId" => self.client_id,
                "Error" => error,
            ],
        );
    }
}

impl PubsubDeliveryWorkload {
    async fn run_simulation_phase(
        &mut self,
        db: SimDatabase,
        phase: crate::simulation_clock::SimulationPhase,
    ) {
        let context = std::rc::Rc::clone(&self.context);
        let (clock, requests) = crate::simulation_clock::SimulationClock::new();
        self.clock = Some(clock);
        let operation = async {
            match phase {
                crate::simulation_clock::SimulationPhase::Setup => self.setup_phase(db).await,
                crate::simulation_clock::SimulationPhase::Start => self.start_phase(db).await,
                crate::simulation_clock::SimulationPhase::Check => self.check_phase(db).await,
            }
        };
        crate::simulation_clock::drive_operation(context, requests, operation).await;
        self.clock = None;
    }
}

impl RustWorkload for PubsubDeliveryWorkload {
    async fn setup(&mut self, db: SimDatabase) {
        self.run_simulation_phase(db, crate::simulation_clock::SimulationPhase::Setup)
            .await;
    }

    async fn start(&mut self, db: SimDatabase) {
        self.run_simulation_phase(db, crate::simulation_clock::SimulationPhase::Start)
            .await;
    }

    async fn check(&mut self, db: SimDatabase) {
        self.run_simulation_phase(db, crate::simulation_clock::SimulationPhase::Check)
            .await;
    }

    fn get_metrics(&self, mut out: Metrics) {
        out.extend([
            metric_val_u64("aux_storage_pubsub_delivery_setup_count", self.setup_count),
            metric_val_u64("aux_storage_pubsub_delivery_start_count", self.start_count),
            metric_val_u64("aux_storage_pubsub_delivery_check_count", self.check_count),
            metric_val_u64(
                "aux_storage_pubsub_delivery_publish_count",
                self.publish_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_unknown_publish_count",
                self.unknown_publish_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_unknown_materialization_count",
                self.unknown_materialization_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_unknown_claim_count",
                self.unknown_claim_count,
            ),
            metric_val_u64("aux_storage_pubsub_delivery_claim_count", self.claim_count),
            metric_val_u64(
                "aux_storage_pubsub_delivery_duplicate_claim_reject_count",
                self.duplicate_claim_reject_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_delivered_count",
                self.delivered_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_failed_count",
                self.failed_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_retry_reschedule_count",
                self.retry_reschedule_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_retry_claim_count",
                self.retry_claim_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_direct_scan_count",
                self.direct_scan_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_terminal_duplicate_reject_count",
                self.terminal_duplicate_reject_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_orphan_check_count",
                self.orphan_check_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_unknown_delivery_count",
                self.unknown_delivery_count,
            ),
            metric_val_u64(
                "aux_storage_pubsub_delivery_terminal_effect_audit_count",
                self.terminal_effect_audit_count,
            ),
            metric_val_u64("aux_storage_pubsub_delivery_error_count", self.error_count),
        ]);
    }

    fn get_check_timeout(&self) -> f64 {
        60.0
    }
}
