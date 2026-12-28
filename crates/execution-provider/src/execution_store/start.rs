use std::{convert::Infallible, sync::Arc};

use storage_types::{
    AttemptPlan, AttemptTry, ReadProtection::Conflict, ReadVersionPolicy, TimestampMillis,
};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep, point},
};
use crate::{
    codec::Record,
    constants::OWNER_WRITE,
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, PendingId},
    execution_port::{ExecutionKey, ExecutionPart, ExecutionPort, ExecutionRead, WaveObservation},
    execution_record::{
        EndpointPin, ExecutionFence, ExecutionPhase, ExecutionRecord, ExecutionTarget,
    },
    execution_transition::Transition,
    limiter::InitialState,
    namespace::NamespaceId,
    owner_lease::MarkerValue,
    wire::Frame,
};

pub struct StartPlan {
    pub namespace_access: Option<crate::namespace::NamespaceAccess>,
    pub namespace: NamespaceId,
    pub caller: Option<crate::notification_effects::Caller>,
    pub id: PendingId,
    pub target: ExecutionTarget,
    pub pin: EndpointPin,
    pub input: Frame,
    pub node: Option<NodeIncarnation>,
    pub now: TimestampMillis,
    pub delay_until: Option<TimestampMillis>,
    pub retention_ms: i64,
    pub content_type: Option<String>,
    pub set_content_type_if_empty: bool,
    pub random_seed: u64,
}

pub struct OwnedExecution {
    pub fence: ExecutionFence,
    pub record: Arc<ExecutionRecord>,
    pub journal: Vec<Frame>,
    pub state: InitialState,
    pub inbound: Vec<([u8; 12], Frame)>,
}

pub enum StartCommitted {
    RunHere(Box<OwnedExecution>),
    Existing(ExecutionAddress, Option<TimestampMillis>),
    Accepted(ExecutionAddress),
}

pub(super) enum StartDecision {
    Existing(ExecutionAddress, Option<TimestampMillis>),
    New(Box<ExecutionRecord>, Option<MarkerValue>, InitialState),
}

impl StartPlan {
    pub(super) fn deterministic_address(&self) -> Option<ExecutionAddress> {
        match self.id {
            PendingId::Known(id) => Some(ExecutionAddress {
                namespace: self.namespace,
                id,
            }),
            PendingId::Versionstamped(_) => None,
        }
    }

    pub fn read_count(&self) -> usize {
        let records = usize::from(self.deterministic_address().is_some())
            * (1 + usize::from(self.caller.is_some()));
        if self.delay_until.is_some() {
            return records;
        }
        records + self.target.limit_count() + usize::from(self.loads_object())
    }

    fn loads_object(&self) -> bool {
        self.node.is_some() && self.target.access.eager() && self.target.key.is_some()
    }

    /// Independent starts may share a read wave. Starts sharing an execution,
    /// limiter, or object must observe the earlier start's committed writes.
    pub fn can_batch_with(&self, other: &Self) -> bool {
        self.deterministic_address() != other.deterministic_address()
            && !self.target.limits(self.namespace).any(|(key, _)| {
                other
                    .target
                    .limits(other.namespace)
                    .any(|(other, _)| key == other)
            })
            && self
                .target
                .object(self.namespace)
                .is_none_or(|object| other.target.object(other.namespace) != Some(object))
    }

    fn new_record(&self) -> ExecutionRecord {
        ExecutionRecord {
            owner_marker: None,
            target: self.target.clone(),
            held: 0,
            suspension_count: 0,
            awaiting_reported: false,
            phase: ExecutionPhase::Ready,
            epoch: 0,
            pin: None,
            entries: 1,
            commands: 1,
            journal_bytes: self.input.bytes().len() as u32,
            random_seed: self.random_seed,
            created_at: self.now,
            last_stored_at: self.now,
            retain_until: None,
            content_type: self.content_type.clone(),
            set_content_type_if_empty: self.set_content_type_if_empty,
            retention_ms: self.retention_ms,
            retries: 0,
            caller: self.caller,
            awaiting: vec![],
        }
    }
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn commit_start(&self, plan: StartPlan) -> Result<StartCommitted, ExecutionError> {
        let target = plan.deterministic_address();
        let plan = Arc::new(plan);
        let (decision, commit) = match self.commit_plan(Arc::clone(&plan)).await {
            Ok(result) => result,
            Err(ExecutionError::UnknownOutcome) => {
                return match target {
                    Some(address) => self.resolve_unknown_start(address).await,
                    None => Err(ExecutionError::UnknownOutcome),
                };
            }
            Err(error) => return Err(error),
        };
        let (record, marker, state) = match decision {
            StartDecision::Existing(address, due) => {
                return Ok(StartCommitted::Existing(address, due));
            }
            StartDecision::New(record, marker, state) => (record, marker, state),
        };
        let id = match plan.id {
            PendingId::Known(id) => id,
            PendingId::Versionstamped(routing) => ExecutionId::versionstamped(
                routing,
                commit.versionstamp.ok_or(ExecutionError::UnknownOutcome)?,
                0,
            ),
        };
        let address = ExecutionAddress {
            namespace: plan.namespace,
            id,
        };
        let Some(marker) = marker else {
            return Ok(StartCommitted::Accepted(address));
        };
        let fence = ExecutionFence {
            generation: record.random_seed,
            address,
            node: plan.node.ok_or(ExecutionError::Fenced)?,
            marker,
            version: commit.version,
        };
        Ok(StartCommitted::RunHere(Box::new(OwnedExecution {
            fence,
            record: record.into(),
            state,
            inbound: Vec::new(),
            journal: vec![plan.input.clone()],
        })))
    }

    async fn resolve_unknown_start(
        &self,
        address: ExecutionAddress,
    ) -> Result<StartCommitted, ExecutionError> {
        match self.find_record(address).await {
            Ok(record) => Ok(StartCommitted::Existing(
                address,
                scheduled_at(record.phase),
            )),
            Err(ExecutionError::NotFound) => Err(ExecutionError::UnknownOutcome),
            Err(error) => Err(error),
        }
    }
}

impl DecisionPlan for StartPlan {
    type Output = StartDecision;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;

    fn first_read_version(&self) -> ReadVersionPolicy {
        ReadVersionPolicy::Cached
    }

    fn namespace_to_check(&self) -> Option<NamespaceId> {
        if self
            .namespace_access
            .is_some_and(|access| access.id() == self.namespace && access.current())
        {
            None
        } else {
            Some(self.namespace)
        }
    }

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        self.requests()
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<StartDecision, Infallible>, ExecutionError> {
        let mut groups = observed.0.into_iter();
        if let Some(address) = self.deterministic_address() {
            let row = groups.next().ok_or(CodecError::Invalid)?;
            if let Some(bytes) = point(row)? {
                let record = ExecutionRecord::decode(&bytes)?;
                let mut writes = vec![];
                if let Some(caller) = self.caller {
                    super::subscribers::join_call(
                        address,
                        caller,
                        &record,
                        groups.next().ok_or(CodecError::Invalid)?,
                        &mut writes,
                    )?;
                }
                return Ok(DecisionStep::Done(Decision {
                    value: StartDecision::Existing(address, scheduled_at(record.phase)),
                    writes,
                }));
            }
        }
        if self.caller.is_some() && self.deterministic_address().is_some() {
            groups.next().ok_or(CodecError::Invalid)?;
        }
        let mut transition = Transition::create(self.namespace, self.id, self.random_seed);
        let mut record = self.new_record();
        transition.put(ExecutionPart::Journal(0), self.input.bytes().clone());
        let mut state = InitialState::default();
        if self.delay_until.is_none() {
            transition.admit_new_start(&mut record, &mut groups)?;
        }
        let marker = match self.delay_until {
            Some(due) => {
                transition.schedule(&mut record, due, self.now);
                None
            }
            None if record.phase == ExecutionPhase::Queued => None,
            None => match self.node {
                Some(node) => {
                    if self.target.access.eager() {
                        state = InitialState::from_rows(groups.next().ok_or(CodecError::Invalid)?)?;
                    } else {
                        state.partial = self.target.key.is_some();
                    }
                    Some(transition.become_running(&mut record, node, self.pin, self.now))
                }
                None => {
                    transition.become_ready(&mut record, crate::shard_rows::ReadyReason::Start);
                    None
                }
            },
        };
        transition.put(ExecutionPart::Record, record.encode());
        Ok(DecisionStep::Done(Decision {
            value: StartDecision::New(Box::new(record), marker, state),
            writes: transition.writes,
        }))
    }
}

impl StartPlan {
    pub(super) fn requests(&self) -> Vec<ExecutionRead> {
        let mut reads: Vec<_> = self
            .deterministic_address()
            .into_iter()
            .map(|address| ExecutionRead::Record(address.key(ExecutionPart::Record), Conflict))
            .collect();
        if self.caller.is_some()
            && let Some(address) = self.deterministic_address()
        {
            reads.push(ExecutionRead::Record(
                address.key(ExecutionPart::Output),
                Conflict,
            ));
        }
        if self.delay_until.is_none() {
            for (key, _) in self.target.limits(self.namespace) {
                reads.push(ExecutionRead::Record(ExecutionKey::Limiter(key), Conflict));
            }
            if self.loads_object()
                && let Some(object) = self.target.object(self.namespace)
            {
                reads.push(ExecutionRead::ObjectState(object));
            }
        }
        reads
    }
}

fn scheduled_at(phase: ExecutionPhase) -> Option<TimestampMillis> {
    match phase {
        ExecutionPhase::Scheduled(due) => Some(due),
        _ => None,
    }
}
