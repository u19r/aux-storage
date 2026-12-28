//! Checks production decisions on states reached by the fence design model.
//! This does not replace provider tests of atomic commits or unknown outcomes.
use std::collections::BTreeMap;

use quint_connect::{Config, Driver, Result, State, Step, quint_run, switch};
use serde::Deserialize;
use storage_types::TimestampMillis;

use crate::{
    codec::Record,
    constants::EXECUTION_LEASE_MS,
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, RoutingKey},
    execution_port::WaveObservation,
    execution_record::{
        ExecutionFence, ExecutionPhase, ExecutionRecord, ExecutionTarget, FenceVerdict,
    },
    execution_store::OwnedExecution,
    flush::{FlushKind, FlushPlan},
    namespace::NamespaceId,
    owner_lease::{FlushMarker, MarkerValue},
    service_definition::{HandlerName, ServiceName},
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Answer {
    kind: String,
    commands_due: i64,
    renew_due: i64,
    resolve_kind: String,
    sequence: u32,
}

#[derive(Deserialize)]
struct Observed {
    now: i64,
    record: ModelRecord,
    marker: ModelMarker,
    nodes: BTreeMap<String, ModelNode>,
}

#[derive(Deserialize)]
struct ModelRecord {
    epoch: u32,
    phase: String,
    node: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelMarker {
    epoch: u32,
    sequence: u32,
    lease_due: i64,
}
#[derive(Deserialize)]
struct ModelNode {
    fence: ModelMarker,
}

struct FenceDriver {
    answer: Answer,
}

impl Default for FenceDriver {
    fn default() -> Self {
        Self {
            answer: Answer {
                kind: "Current".into(),
                commands_due: 2,
                renew_due: 2,
                resolve_kind: "Current".into(),
                sequence: 1,
            },
        }
    }
}

impl State<FenceDriver> for Answer {
    fn from_driver(driver: &FenceDriver) -> Result<Self> {
        Ok(driver.answer.clone())
    }
}

fn time(value: i64) -> TimestampMillis {
    TimestampMillis::from_timestamp(value * (EXECUTION_LEASE_MS / 2))
}

fn node_id(node: &str) -> NodeIncarnation {
    NodeIncarnation([if node == "A" { 1 } else { 2 }; 10])
}

fn marker(value: &ModelMarker) -> MarkerValue {
    MarkerValue {
        marker: FlushMarker {
            epoch: value.epoch,
            sequence: value.sequence,
        },
        lease_due: time(value.lease_due),
    }
}

impl FenceDriver {
    fn check(&mut self, observed: Observed, node: String) -> Result {
        let fence_marker = marker(&observed.nodes[&node].fence);
        let fence = ExecutionFence {
            generation: 0,
            address: ExecutionAddress {
                namespace: NamespaceId(1),
                id: ExecutionId {
                    routing: RoutingKey(0),
                    uuid: [0; 16],
                },
            },
            node: node_id(&node),
            marker: fence_marker,
            version: None,
        };
        let record = ExecutionRecord {
            owner_marker: Some(marker(&observed.marker)),
            held: 0,
            suspension_count: 0,
            awaiting_reported: false,
            caller: None,
            awaiting: vec![],
            target: ExecutionTarget {
                limit_key: None,
                rules: vec![],
                access: crate::limiter::StateAccess::Stateless,
                service: ServiceName::parse("service".into())?,
                handler: HandlerName::parse("handler".into())?,
                key: None,
                scope: None,
                idempotency_key: None,
            },
            phase: match observed.record.phase.as_str() {
                "Running" => ExecutionPhase::Running(node_id(&observed.record.node)),
                "Ready" => ExecutionPhase::Ready,
                _ => ExecutionPhase::Completed,
            },
            epoch: observed.record.epoch,
            pin: None,
            entries: 0,
            commands: 0,
            journal_bytes: 0,
            random_seed: 0,
            created_at: time(0),
            last_stored_at: time(0),
            retain_until: None,
            retention_ms: 0,
            retries: 0,
            content_type: None,
            set_content_type_if_empty: false,
        };
        let kind = match fence.judge(Some(&record)) {
            FenceVerdict::Current => "Current",
            FenceVerdict::AlreadyCommitted => "AlreadyCommitted",
            FenceVerdict::Lost => "Lost",
        };
        let next = fence_marker.next(time(observed.now))?;
        let mut renew_due = -1;
        let mut resolve_kind = "Skipped";
        if !fence.lapsed(time(observed.now)) {
            let stored_record = record.encode();
            let mut owned = OwnedExecution {
                inbound: vec![],
                state: Default::default(),
                fence,
                record: record.into(),
                journal: vec![],
            };
            std::sync::Arc::make_mut(&mut owned.record).phase = ExecutionPhase::Running(fence.node);
            std::sync::Arc::make_mut(&mut owned.record).epoch = fence.marker.marker.epoch;
            let commands =
                FlushPlan::new(&mut owned, vec![], FlushKind::Commands, time(observed.now))?;
            assert_eq!(commands.next.lease_due, next.lease_due);
            resolve_kind = match commands.verdict(WaveObservation(vec![vec![stored_record]]))? {
                FenceVerdict::Current => "Current",
                FenceVerdict::AlreadyCommitted => "AlreadyCommitted",
                FenceVerdict::Lost => "Lost",
            };
            let renew = FlushPlan::new(&mut owned, vec![], FlushKind::Renew, time(observed.now))?;
            renew_due = renew.next.lease_due.timestamp_millis() / (EXECUTION_LEASE_MS / 2);
        }
        self.answer = Answer {
            kind: kind.into(),
            renew_due,
            resolve_kind: resolve_kind.into(),
            sequence: next.marker.sequence,
            commands_due: next.lease_due.timestamp_millis() / (EXECUTION_LEASE_MS / 2),
        };
        Ok(())
    }
}

impl Driver for FenceDriver {
    type State = Answer;
    fn config() -> Config {
        Config {
            state: &["mbtAnswer"],
            nondet: &["replay"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            Reset => *self = Self::default(),
            Move => {},
            Inspect(observed: Observed, node: String) => self.check(observed, node)?,
        })
    }
}

#[quint_run(
    spec = "../../quint/execution_fence_mbt.qnt",
    main = "execution_fence_mbt",
    init = "mbtInit",
    step = "mbtStep",
    max_samples = 300,
    max_steps = 40,
    seed = "0xf3ce"
)]
fn execution_fence_decisions_match_reachable_model_states() -> impl Driver {
    FenceDriver::default()
}
