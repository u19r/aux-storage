use std::sync::{Arc, Mutex};

use execution_provider::{
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, NodeIncarnation, PendingId, RoutingKey, Shard},
    execution_port::ExecutionPort,
    execution_record::{EndpointPin, ExecutionPhase, ExecutionTarget},
    execution_store::{
        Control, ControlOutcome, ExecutionStore, OwnedExecution, StartCommitted, StartPlan,
    },
    flush::{FlushKind, FlushPlan},
    limiter::StateAccess,
    namespace::NamespaceId,
    service_definition::{HandlerName, ServiceName},
    wire::{Frame, ProtocolVersion},
};
use quint_connect::{Config, Driver, Result, State, Step, switch};
use serde::Deserialize;
use storage_types::{AttemptDeadlines, TimestampMillis};

use crate::{
    execution_store_model_tests::{Answer, Observation},
    interleaved_test_support::Writers,
};

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
    phases: Vec<String>,
    held: Vec<usize>,
    heads: Vec<i32>,
}
struct HandoverDriver<P: ExecutionPort + 'static> {
    runtime: tokio::runtime::Runtime,
    store: ExecutionStore<P>,
    port: Arc<P>,
    addresses: [Option<ExecutionAddress>; 3],
    owned: [Option<OwnedExecution>; 3],
    view: View,
    answer: Answer,
    serial: u32,
    coverage: Arc<Mutex<std::collections::BTreeSet<String>>>,
    cleanup: Option<crate::execution_store_model_tests::Cleanup>,
}
impl<P: ExecutionPort + 'static> State<HandoverDriver<P>> for Observation<View> {
    fn from_driver(driver: &HandoverDriver<P>) -> Result<Self> {
        Ok(Self {
            mbt_state: driver.view.clone(),
            mbt_answer: driver.answer,
        })
    }
}
impl<P: ExecutionPort + 'static> HandoverDriver<P> {
    fn ready_stamp(&self, address: ExecutionAddress) -> Result<[u8; 12]> {
        let mut after = Some(NamespaceId(address.namespace.0 - 1));
        loop {
            let scan = self.runtime.block_on(self.store.scan_shard(
                Shard(0),
                after,
                100,
                TimestampMillis::from_timestamp(1000),
            ))?;
            if let Some((_, stamp, _)) = scan
                .ready
                .iter()
                .find(|(candidate, _, _)| *candidate == address)
            {
                return Ok(*stamp);
            }
            after = scan.after;
            assert!(after.is_some(), "ready execution must have a dispatch row");
        }
    }
    fn advance(&mut self, operation: &str, index: usize) -> Result {
        self.coverage.lock().unwrap().insert(operation.into());
        let now = TimestampMillis::from_timestamp(1000);
        let pin = EndpointPin {
            endpoint: EndpointId([1; 16]),
            version: ProtocolVersion::V7,
        };
        match operation {
            "Reset" => {
                self.serial += 1;
                let namespace = self.runtime.block_on(self.store.create_namespace(
                    execution_provider::namespace::NamespaceName::try_new(format!(
                        "trace-{}",
                        self.serial
                    ))?,
                ))?;
                self.serial = namespace.0;
                self.answer = Answer::NoCall;
                self.addresses = [None; 3];
                self.owned = [None, None, None];
                self.view = View {
                    phases: vec!["Idle".into(); 3],
                    held: vec![0; 3],
                    heads: vec![-1; 2],
                };
            }
            "Admit" => {
                let target = ExecutionTarget {
                    limit_key: None,
                    rules: vec![execution_provider::rules::RuleLimit {
                        path: "shared".into(),
                        capacity: 1,
                    }],
                    access: if index == 2 {
                        StateAccess::Stateless
                    } else {
                        StateAccess::Exclusive { lazy: true }
                    },
                    service: ServiceName::parse("Echo".into())?,
                    handler: HandlerName::parse("echo".into())?,
                    key: (index != 2).then(|| self.serial.to_string()),
                    scope: None,
                    idempotency_key: None,
                };
                let result = self.runtime.block_on(self.store.commit_start(StartPlan {
                    namespace_access: None,
                    caller: None,
                    namespace: NamespaceId(self.serial),
                    id: PendingId::Versionstamped(RoutingKey(1)),
                    target,
                    pin,
                    input: Frame::input(vec![], bytes::Bytes::from_static(b"input"))?,
                    node: None,
                    now,
                    delay_until: None,
                    retention_ms: 60000,
                    content_type: None,
                    set_content_type_if_empty: false,
                    random_seed: 1,
                }))?;
                let StartCommitted::Accepted(address) = result else {
                    panic!("start must enqueue work")
                };
                self.answer = Answer::Accepted;
                self.addresses[index] = Some(address);
            }
            "Cancel" => {
                let address = self.addresses[index].expect("admitted execution");
                assert_eq!(
                    self.runtime
                        .block_on(self.store.control(address, Control::Cancel, now))?,
                    ControlOutcome::Done
                );
                self.answer = Answer::Done;
            }

            "Claim" => {
                let address = self.addresses[index].expect("admitted execution");
                let stamp = self.ready_stamp(address)?;
                let takeover = self.runtime.block_on(self.store.commit_claim(
                    address,
                    stamp,
                    NodeIncarnation([1; 10]),
                    pin,
                    now,
                ))?;
                self.answer = if let Some(takeover) = takeover {
                    assert!(takeover.address() == address);
                    self.owned[index] =
                        Some(self.runtime.block_on(self.store.load_owned(takeover))?);
                    Answer::Claimed
                } else {
                    Answer::Queued
                };
            }
            "End" => {
                // The canonical model assumes a local permit after handover.
                // This fixture has no registered route, so claim the durable
                // Ready row before executing the model's Running receiver.
                if self.owned[index].is_none() {
                    let address = self.addresses[index].expect("admitted execution");
                    let stamp = self.ready_stamp(address)?;
                    let takeover = self
                        .runtime
                        .block_on(self.store.commit_claim(
                            address,
                            stamp,
                            NodeIncarnation([1; 10]),
                            pin,
                            now,
                        ))?
                        .expect("receiver ownership");
                    self.owned[index] =
                        Some(self.runtime.block_on(self.store.load_owned(takeover))?);
                }
                let owned = self.owned[index].as_mut().expect("owned execution");
                let output = Frame::from_bytes(bytes::Bytes::from_static(&[
                    4, 1, 0, 0, 0, 0, 0, 2, 114, 0,
                ]))?;
                let plan =
                    FlushPlan::new(owned, vec![output.clone()], FlushKind::End(output), now)?;
                let receipt = self.runtime.block_on(self.store.commit_flush(plan))?;
                assert!(
                    receipt.takeover.is_none(),
                    "unregistered route becomes ready"
                );
                assert!(receipt.fence.address() == self.addresses[index].unwrap());
                self.answer = Answer::flush(&receipt.phase);
                self.owned[index] = None;
            }
            _ => unreachable!(),
        }
        for (i, address) in self.addresses.iter().enumerate() {
            if let Some(address) = address {
                let record = self.runtime.block_on(self.store.find_record(*address))?;
                self.view.held[i] = usize::from(record.held);
                self.view.phases[i] = match record.phase {
                    // Normalize only ownership: a fully admitted unregistered
                    // receiver has the model's permit but still needs dispatch.
                    ExecutionPhase::Ready
                        if self.view.phases[i] != "Idle"
                            && self.view.phases[i] != "Ready"
                            && usize::from(record.held) == if i == 2 { 1 } else { 2 } =>
                    {
                        "Running"
                    }
                    ExecutionPhase::Ready => "Ready",
                    ExecutionPhase::Queued => "Queued",
                    ExecutionPhase::Running(_) => "Running",
                    ExecutionPhase::Completed => "Completed",
                    _ => panic!("unexpected phase"),
                }
                .into();
            }
        }
        use execution_provider::{
            execution_port::{ExecutionAttempt, ExecutionRead},
            limiter::{LimitKey, ObjectAddress},
            shard_rows::ReadyEntry,
        };
        let keys = [
            LimitKey::Object(ObjectAddress {
                namespace: NamespaceId(self.serial),
                scope: None,
                service: ServiceName::parse("Echo".into())?,
                key: self.serial.to_string(),
            }),
            LimitKey::Rule(NamespaceId(self.serial), "shared".into()),
        ];
        let request = storage_types::AttemptPlan::new(
            storage_types::AttemptMode::ReadWrite,
            storage_types::DeadlineClass::Transaction,
        )
        .start(AttemptDeadlines::default());
        let rows = self
            .runtime
            .block_on(self.port.with_attempt(request, move |attempt| {
                Box::pin(async move {
                    attempt
                        .load_wave(&keys.map(ExecutionRead::WaitingHead))
                        .await
                })
            }))?;
        self.view.heads = rows
            .0
            .iter()
            .map(|rows| {
                rows.first().map_or(-1, |row| {
                    let id = ReadyEntry::from_waiting_row(row).unwrap();
                    self.addresses
                        .iter()
                        .position(|address| address.is_some_and(|address| address.id == id))
                        .expect("waiting execution") as i32
                })
            })
            .collect();

        Ok(())
    }
}
impl<P: ExecutionPort + 'static> Driver for HandoverDriver<P> {
    type State = Observation<View>;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["replay"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            Prepare => self.answer = Answer::NoCall,
            Reset => self.advance("Reset", 0)?,
            Admit(index: usize) => self.advance("Admit", index)?,
            Claim(index: usize) => self.advance("Claim", index)?,
            Cancel(index: usize) => self.advance("Cancel", index)?,
            End(index: usize) => self.advance("End", index)?,
        })
    }
}
#[test]
fn given_sqlite_when_handover_model_replays_then_stored_phases_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    let port = runtime.block_on(crate::test_support::sqlite_port(&root));
    run_replay(runtime, port, Writers::Serialized, None);
}

impl<P: ExecutionPort + 'static> Drop for HandoverDriver<P> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup(&self.runtime);
        }
    }
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB"]
fn given_foundationdb_when_handover_model_replays_then_stored_phases_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    run_replay(runtime, port, Writers::Concurrent, Some(cleanup));
}

fn run_replay<P: ExecutionPort + 'static>(
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
    writers: Writers,
    cleanup: Option<crate::execution_store_model_tests::Cleanup>,
) {
    replay_second_limit(&runtime, port.clone(), writers, false);
    replay_second_limit(&runtime, port.clone(), writers, true);
    let coverage = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
    let driver = HandoverDriver {
        runtime,
        store: ExecutionStore::new(port.clone()),
        port,
        addresses: [None; 3],
        owned: [None, None, None],
        view: View::default(),
        answer: Answer::NoCall,
        serial: 0,
        coverage: coverage.clone(),
        cleanup,
    };
    quint_connect::runner::run_test(
        driver,
        quint_connect::runner::Config {
            test_name: "object limiter handover".into(),
            gen_config: quint_connect::runner::RunConfig {
                spec: "../../quint/execution_handover_mbt.qnt".into(),
                main: Some("execution_handover_mbt".into()),
                init: Some("mbtInit".into()),
                step: Some("mbtStep".into()),
                max_samples: Some(12),
                max_steps: Some(40),
                seed: "0x4a4d".into(),
            },
        },
    )
    .unwrap();
    for operation in ["Admit", "Claim", "End", "Cancel"] {
        assert!(coverage.lock().unwrap().contains(operation));
    }
}

#[cfg(any(feature = "turso", feature = "postgres", feature = "rocksdb"))]
pub(super) fn replay_native<P: ExecutionPort + 'static>(
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
) {
    run_replay(runtime, port, Writers::Serialized, None);
}

// A and B acquire the object before the shared rule; C needs only the rule.
// Releasing A gives B the object and C the rule, so B must queue a second time.
fn replay_second_limit<P: ExecutionPort + 'static>(
    runtime: &tokio::runtime::Runtime,
    port: Arc<P>,
    writers: Writers,
    race: bool,
) {
    runtime.block_on(async {
        let raw_port = port;
        let port = crate::interleaved_test_support::Interleaved::new(raw_port.clone(), writers);
        let store = ExecutionStore::new(port.clone());
        let namespace = store
            .create_namespace(
                execution_provider::namespace::NamespaceName::try_new(format!("handover-{race}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        let now = TimestampMillis::from_timestamp(1000);
        let pin = EndpointPin {
            endpoint: EndpointId([1; 16]),
            version: ProtocolVersion::V7,
        };
        let mut addresses = Vec::new();
        for index in 0..3 {
            let target = ExecutionTarget {
                limit_key: None,
                rules: vec![execution_provider::rules::RuleLimit {
                    path: "shared".into(),
                    capacity: 1,
                }],
                access: if index == 2 {
                    StateAccess::Stateless
                } else {
                    StateAccess::Exclusive { lazy: true }
                },
                service: ServiceName::parse("Echo".into()).unwrap(),
                handler: HandlerName::parse("echo".into()).unwrap(),
                key: (index != 2).then(|| "object".into()),
                scope: None,
                idempotency_key: None,
            };
            let StartCommitted::Accepted(address) = store
                .commit_start(StartPlan {
                    namespace_access: None,
                    caller: None,
                    namespace,
                    id: PendingId::Versionstamped(RoutingKey(1)),
                    target,
                    pin,
                    input: Frame::input(vec![], bytes::Bytes::from_static(b"input")).unwrap(),
                    node: None,
                    now,
                    delay_until: None,
                    retention_ms: 60000,
                    content_type: None,
                    set_content_type_if_empty: false,
                    random_seed: 1,
                })
                .await
                .unwrap()
            else {
                panic!("accepted start")
            };
            addresses.push(address);
        }
        let (head, stamp) = store
            .ready_head(namespace, Shard(0))
            .await
            .unwrap()
            .unwrap();
        assert!(head == addresses[0]);
        let takeover = store
            .commit_claim(head, stamp, NodeIncarnation([1; 10]), pin, now)
            .await
            .unwrap()
            .unwrap();
        let mut owner = store.load_owned(takeover).await.unwrap();
        let output =
            Frame::from_bytes(bytes::Bytes::from_static(&[4, 1, 0, 0, 0, 0, 0, 2, 114, 0]))
                .unwrap();
        store
            .commit_flush(
                FlushPlan::new(
                    &mut owner,
                    vec![output.clone()],
                    FlushKind::End(output),
                    now,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        for (index, held) in [(1, 1), (2, 1)] {
            let record = store.find_record(addresses[index]).await.unwrap();
            assert!(matches!(record.phase, ExecutionPhase::Ready));
            assert_eq!(record.held, held);
        }
        // The rule receiver was made ready first by reverse-order release.
        let (head, stamp) = store
            .ready_head(namespace, Shard(0))
            .await
            .unwrap()
            .unwrap();
        assert!(head == addresses[2]);
        let c = store
            .commit_claim(head, stamp, NodeIncarnation([1; 10]), pin, now)
            .await
            .unwrap()
            .unwrap();
        let (head, stamp) = store
            .ready_head(namespace, Shard(0))
            .await
            .unwrap()
            .unwrap();
        assert!(head == addresses[1]);
        if race {
            let competitor = ExecutionStore::new(raw_port);
            let mut owner = competitor.load_owned(c).await.unwrap();
            port.before_commit(async move {
                let output =
                    Frame::from_bytes(bytes::Bytes::from_static(&[4, 1, 0, 0, 0, 0, 0, 2, 114, 0]))
                        .unwrap();
                competitor
                    .commit_flush(
                        FlushPlan::new(
                            &mut owner,
                            vec![output.clone()],
                            FlushKind::End(output),
                            now,
                        )
                        .unwrap(),
                    )
                    .await
                    .unwrap();
            });
            assert!(
                store
                    .commit_claim(head, stamp, NodeIncarnation([1; 10]), pin, now)
                    .await
                    .unwrap()
                    .is_some()
            );
            let record = store.find_record(addresses[1]).await.unwrap();
            assert!(matches!(record.phase, ExecutionPhase::Running(_)));
            assert_eq!(
                record.held, 2,
                "enqueue retries after the occupied limit is released"
            );
            return;
        }
        assert!(
            store
                .commit_claim(head, stamp, NodeIncarnation([1; 10]), pin, now)
                .await
                .unwrap()
                .is_none()
        );
        let record = store.find_record(addresses[1]).await.unwrap();
        assert!(matches!(record.phase, ExecutionPhase::Queued));
        assert_eq!(record.held, 1);
        use execution_provider::{
            execution_port::{ExecutionAttempt, ExecutionRead},
            limiter::LimitKey,
        };
        let request = storage_types::AttemptPlan::new(
            storage_types::AttemptMode::ReadWrite,
            storage_types::DeadlineClass::Transaction,
        )
        .start(AttemptDeadlines::default());
        let rows = port
            .with_attempt(request, move |attempt| {
                Box::pin(async move {
                    attempt
                        .load_wave(&[ExecutionRead::WaitingHead(LimitKey::Rule(
                            namespace,
                            "shared".into(),
                        ))])
                        .await
                })
            })
            .await
            .unwrap();
        let row = &rows.0[0][0];
        // A claim queues an existing execution, so the waiting value ends in
        // its full id24.
        assert_eq!(&row[row.len() - 24..], &addresses[1].id.to_bytes());
        let mut owner = store.load_owned(c).await.unwrap();
        let output =
            Frame::from_bytes(bytes::Bytes::from_static(&[4, 1, 0, 0, 0, 0, 0, 2, 114, 0]))
                .unwrap();
        store
            .commit_flush(
                FlushPlan::new(
                    &mut owner,
                    vec![output.clone()],
                    FlushKind::End(output),
                    now,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let record = store.find_record(addresses[1]).await.unwrap();
        assert!(matches!(record.phase, ExecutionPhase::Ready));
        assert_eq!(record.held, 2);
        assert_eq!(
            store
                .control(addresses[1], Control::Cancel, now)
                .await
                .unwrap(),
            ControlOutcome::Done
        );
        let record = store.find_record(addresses[1]).await.unwrap();
        assert!(matches!(record.phase, ExecutionPhase::Completed));
        assert_eq!(
            record.held, 0,
            "cancelling the unclaimed receiver releases both limits"
        );
    });
}
