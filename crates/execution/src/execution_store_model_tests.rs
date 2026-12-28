use std::sync::Arc;

use execution_provider::{
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey},
    execution_port::{ExecutionAttempt, ExecutionKey, ExecutionPort, ExecutionRead},
    execution_record::{EndpointPin, ExecutionPhase, ExecutionTarget},
    execution_store::{
        Control, ControlOutcome, DueTimer, ExecutionStore, OwnedExecution, StartCommitted,
        StartPlan,
    },
    flush::{FlushKind, FlushPlan},
    namespace::NamespaceId,
    service_definition::{HandlerName, ServiceName},
    wire::{Frame, ProtocolVersion},
};
use quint_connect::{Config, Driver, Result, State, Step, switch};
use serde::Deserialize;
use storage_types::{
    AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection, TimestampMillis,
};

use crate::interleaved_test_support::Writers;

// Quint Connect reads both fields at the trace root. Keep the returned
// answer separate from the subsequent database observation.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Observation<V> {
    pub(super) mbt_state: V,
    pub(super) mbt_answer: Answer,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub(super) enum Answer {
    NoCall,
    RunHere,
    Accepted,
    Claimed,
    Queued,
    Done,
    NoTakeover,
    Running,
    Suspended,
    Completed,
}

impl Answer {
    pub(super) fn flush(phase: &ExecutionPhase) -> Self {
        match phase {
            ExecutionPhase::Running(_) => Self::Running,
            ExecutionPhase::Suspended => Self::Suspended,
            ExecutionPhase::Completed => Self::Completed,
            _ => panic!("unexpected flush phase"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Default)]
struct View {
    running: bool,
    started: bool,
    now: i64,
    sequence: u32,
    due: i64,
    entries: u32,
    epoch: u32,
    ready: bool,
}
struct StoreDriver<P: ExecutionPort + 'static> {
    runtime: tokio::runtime::Runtime,
    port: Arc<crate::interleaved_test_support::Interleaved<P>>,
    store: ExecutionStore<crate::interleaved_test_support::Interleaved<P>>,
    owned: Option<Box<OwnedExecution>>,
    abandoned_flush: Option<FlushPlan>,
    view: View,
    answer: Answer,
    serial: u64,
    coverage: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    _root: Option<tempfile::TempDir>,
    cleanup: Option<Cleanup>,
}
pub(super) type Cleanup = Box<dyn FnOnce(&tokio::runtime::Runtime)>;

impl<P: ExecutionPort + 'static> State<StoreDriver<P>> for Observation<View> {
    fn from_driver(driver: &StoreDriver<P>) -> Result<Self> {
        Ok(Self {
            mbt_state: driver.view.clone(),
            mbt_answer: driver.answer,
        })
    }
}
impl<P: ExecutionPort + 'static> StoreDriver<P> {
    fn address(&self) -> execution_provider::execution_address::ExecutionAddress {
        execution_provider::execution_address::ExecutionAddress {
            namespace: NamespaceId(self.serial as u32),
            id: ExecutionId {
                routing: RoutingKey(self.serial),
                uuid: [7; 16],
            },
        }
    }
    fn advance(&mut self, operation: &str) -> Result {
        self.advance_inner(operation).map_err(|error| {
            anyhow::anyhow!(
                "trace {} step {operation} at {:?}: {error}",
                self.serial,
                self.view
            )
        })
    }
    fn advance_inner(&mut self, operation: &str) -> Result {
        self.answer = Answer::NoCall;
        let now = TimestampMillis::from_timestamp(self.view.now * 10000);
        match operation {
            "Reset" => {
                self.serial += 1;
                let namespace = self.runtime.block_on(self.store.create_namespace(
                    execution_provider::namespace::NamespaceName::try_new(format!(
                        "trace-{}",
                        self.serial
                    ))?,
                ))?;
                assert_eq!(namespace.0, self.serial as u32);
                self.owned = None;
                self.abandoned_flush = None;
                self.view = View::default();
            }
            "Tick" => self.view.now += 1,
            "Abandon" => {
                self.abandoned_flush = self
                    .owned
                    .as_mut()
                    .and_then(|owned| FlushPlan::new(owned, vec![], FlushKind::Renew, now).ok());
                self.owned = None;
                self.view.running = false;
            }
            "FireLease" => {
                let address = self.address();
                let key = ExecutionKey::Timer {
                    namespace: address.namespace,
                    id: PendingId::Known(address.id),
                    due_ms: (self.view.due * 10000) as u64,
                    kind: 0,
                    index: self.view.epoch,
                    generation: 1,
                };
                let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
                    .start(AttemptDeadlines::default());
                let rows =
                    self.runtime
                        .block_on(self.port.with_attempt(request, move |attempt| {
                            Box::pin(async move {
                                attempt
                                    .load_wave(&[ExecutionRead::Record(
                                        key,
                                        ReadProtection::Snapshot,
                                    )])
                                    .await
                            })
                        }))?;
                let takeover = self.runtime.block_on(self.store.fire_timer(
                    DueTimer {
                        address,
                        due_ms: (self.view.due * 10000) as u64,
                        kind: execution_provider::execution_transition::TimerKind::OwnerLease,
                        index: self.view.epoch,
                        generation: 1,
                        value: rows.0[0][0].clone(),
                    },
                    now,
                    None,
                    None,
                ))?;
                assert!(takeover.is_none());
                self.answer = Answer::NoTakeover;
                if let Some(plan) = self.abandoned_flush.take() {
                    assert!(matches!(
                        self.runtime.block_on(self.store.commit_flush(plan)),
                        Err(execution_provider::errors::ExecutionError::Fenced)
                    ));
                    self.coverage.lock().unwrap().insert("ZombieFenced".into());
                }
            }
            "ClaimReady" => {
                let address = self.address();
                let (head, stamp) = self
                    .runtime
                    .block_on(
                        self.store
                            .ready_head(address.namespace, address.id.routing.shard()),
                    )?
                    .expect("expired execution must be ready");
                assert!(head == address);
                let takeover = self
                    .runtime
                    .block_on(self.store.commit_claim(
                        head,
                        stamp,
                        NodeIncarnation([2; 10]),
                        EndpointPin {
                            endpoint: EndpointId([1; 16]),
                            version: ProtocolVersion::V7,
                        },
                        now,
                    ))?
                    .expect("ready execution must be claimed");
                assert!(takeover.address() == address);
                self.answer = Answer::Claimed;
                self.owned = Some(Box::new(
                    self.runtime.block_on(self.store.load_owned(takeover))?,
                ));
                self.view.running = true;
                assert!(
                    self.runtime
                        .block_on(
                            self.store
                                .ready_head(address.namespace, address.id.routing.shard())
                        )?
                        .is_none()
                );
            }
            "Kill" => {
                // Build while the old owner is still valid, then submit after
                // kill commits.
                let stale_plan = self
                    .owned
                    .as_mut()
                    .and_then(|owned| FlushPlan::new(owned, vec![], FlushKind::Renew, now).ok());
                assert_eq!(
                    self.runtime.block_on(self.store.control(
                        self.address(),
                        Control::Kill,
                        now
                    ))?,
                    ControlOutcome::Done
                );
                self.answer = Answer::Done;
                if let Some(plan) = stale_plan {
                    assert!(matches!(
                        self.runtime.block_on(self.store.commit_flush(plan)),
                        Err(execution_provider::errors::ExecutionError::Fenced)
                    ));
                    self.coverage
                        .lock()
                        .unwrap()
                        .insert("KilledOwnerRejected".into());
                }
                self.owned = None;
                self.view.running = false;
            }
            "Start" => {
                let plan = StartPlan {
                    namespace_access: None,
                    caller: None,
                    namespace: NamespaceId(self.serial as u32),
                    id: PendingId::Known(self.address().id),
                    target: ExecutionTarget {
                        limit_key: None,
                        rules: vec![],
                        access: execution_provider::limiter::StateAccess::Stateless,
                        service: ServiceName::parse("Echo".into())?,
                        handler: HandlerName::parse("echo".into())?,
                        key: None,
                        scope: None,
                        idempotency_key: None,
                    },
                    pin: EndpointPin {
                        endpoint: EndpointId([1; 16]),
                        version: ProtocolVersion::V7,
                    },
                    input: Frame::input(vec![], bytes::Bytes::from_static(b"input"))?,
                    node: Some(NodeIncarnation([1; 10])),
                    now,
                    delay_until: None,
                    retention_ms: 60000,
                    content_type: None,
                    set_content_type_if_empty: false,
                    random_seed: 1,
                };
                let StartCommitted::RunHere(owned) =
                    self.runtime.block_on(self.store.commit_start(plan))?
                else {
                    panic!("new start must return ownership")
                };
                assert!(owned.fence.address() == self.address());
                self.answer = Answer::RunHere;
                self.owned = Some(owned);
                self.view.started = true;
                self.view.running = true;
            }
            _ => {
                let owned = self.owned.as_mut().unwrap();
                let entries = if matches!(
                    operation,
                    "Commands" | "UnknownLanded" | "UnknownDropped" | "LateLanding"
                ) {
                    vec![Frame::from_bytes(bytes::Bytes::from_static(
                        b"\x04\x01\0\0\0\0\0\x0a\x72\x08\x0a\x06\"wire\"",
                    ))?]
                } else {
                    vec![]
                };
                let kind = if matches!(
                    operation,
                    "Commands" | "UnknownLanded" | "UnknownDropped" | "LateLanding"
                ) {
                    FlushKind::Commands
                } else {
                    FlushKind::Renew
                };
                let previous_due = owned.fence.lease_due().timestamp_millis();
                let address = owned.fence.address();
                let previous_epoch = self.view.epoch;
                let timer_key = ExecutionKey::Timer {
                    namespace: address.namespace,
                    id: PendingId::Known(address.id),
                    due_ms: previous_due as u64,
                    kind: 0,
                    index: previous_epoch,
                    generation: 1,
                };
                let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
                    .start(AttemptDeadlines::default());
                let previous_timer =
                    self.runtime
                        .block_on(self.port.with_attempt(request, move |attempt| {
                            Box::pin(async move {
                                attempt
                                    .load_wave(&[ExecutionRead::Record(
                                        timer_key,
                                        ReadProtection::Snapshot,
                                    )])
                                    .await
                            })
                        }))?;
                let competing_plan = if operation == "LateLanding" {
                    let previous_record = owned.record.clone();
                    let plan = FlushPlan::new(owned, entries.clone(), FlushKind::Commands, now)?;
                    owned.record = previous_record;
                    Some(plan)
                } else {
                    None
                };
                let plan = FlushPlan::new(owned, entries, kind, now)?;
                if let Some(competing_plan) = competing_plan {
                    let competitor = ExecutionStore::new(self.port.clone());
                    self.port.before_commit(async move {
                        competitor.commit_flush(competing_plan).await.unwrap();
                    });
                }
                if operation == "UnknownLanded" {
                    self.port.lose_reply();
                } else if operation == "UnknownDropped" {
                    self.port.unknown_before_commit();
                }
                let receipt = if operation == "RenewRace" {
                    let result = Arc::new(std::sync::Mutex::new(None));
                    let saved = result.clone();
                    let competitor = ExecutionStore::new(self.port.clone());
                    self.port.before_commit(async move {
                        *saved.lock().unwrap() = Some(competitor.commit_flush(plan).await.unwrap());
                    });
                    let takeover = self.runtime.block_on(self.store.fire_timer(
                        DueTimer {
                            address,
                            due_ms: previous_due as u64,
                            kind: execution_provider::execution_transition::TimerKind::OwnerLease,
                            index: previous_epoch,
                            generation: 1,
                            value: previous_timer.0[0][0].clone(),
                        },
                        TimestampMillis::from_timestamp(previous_due),
                        None,
                        None,
                    ))?;
                    assert!(takeover.is_none());
                    result
                        .lock()
                        .unwrap()
                        .take()
                        .expect("renewal must interleave with lease fire")
                } else {
                    self.runtime.block_on(self.store.commit_flush(plan))?
                };
                assert!(receipt.fence.address() == address);
                self.answer = Answer::flush(&receipt.phase);
                owned.fence = receipt.fence;
                owned.journal.extend(receipt.entries);
                if operation == "Commands" && previous_epoch > 1 {
                    self.coverage
                        .lock()
                        .unwrap()
                        .insert("AbandonedResumed".into());
                }
                if operation == "Renew" && owned.fence.lease_due().timestamp_millis() > previous_due
                {
                    let takeover = self.runtime.block_on(self.store.fire_timer(
                        DueTimer {
                            address,
                            due_ms: previous_due as u64,
                            kind: execution_provider::execution_transition::TimerKind::OwnerLease,
                            index: previous_epoch,
                            generation: 1,
                            value: previous_timer.0[0][0].clone(),
                        },
                        TimestampMillis::from_timestamp(previous_due),
                        None,
                        None,
                    ))?;
                    assert!(takeover.is_none());
                    self.coverage
                        .lock()
                        .unwrap()
                        .insert("StaleLeaseTimerIgnored".into());
                }
            }
        }
        if !self.view.started {
            return Ok(());
        }
        let address = self.address();
        let record = self.runtime.block_on(self.store.find_record(address))?;
        self.view.ready = matches!(record.phase, ExecutionPhase::Ready);
        self.view.epoch = record.epoch;
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default());
        let rows = self
            .runtime
            .block_on(self.port.with_attempt(request, move |attempt| {
                Box::pin(async move {
                    attempt
                        .load_wave(&[ExecutionRead::Journal {
                            namespace: address.namespace,
                            id: address.id,
                            from: 0,
                            limit: 1000,
                        }])
                        .await
                })
            }))?;
        let marker = record
            .owner_marker
            .expect("started owner must retain its marker");
        assert_eq!(marker.marker.epoch, record.epoch);
        if let Some(owned) = &self.owned {
            assert_eq!(owned.fence.lease_due(), marker.lease_due);
        }
        assert_eq!(
            &rows.0[0][0],
            Frame::input(vec![], bytes::Bytes::from_static(b"input"))?.bytes()
        );
        for frame in rows.0[0].iter().skip(1) {
            assert_eq!(
                frame.as_ref(),
                b"\x04\x01\0\0\0\0\0\x0a\x72\x08\x0a\x06\"wire\""
            );
        }
        self.view.sequence = marker.marker.sequence;
        self.view.due = marker.lease_due.timestamp_millis() / 10000;
        self.view.entries = rows.0[0].len() as u32;
        assert_eq!(record.entries, self.view.entries);
        let timer = ExecutionKey::Timer {
            namespace: address.namespace,
            id: PendingId::Known(address.id),
            due_ms: marker.lease_due.timestamp_millis() as u64,
            kind: 0,
            index: record.epoch,
            generation: 1,
        };
        let rows = self
            .runtime
            .block_on(self.port.with_attempt(request, move |attempt| {
                Box::pin(async move {
                    attempt
                        .load_wave(&[ExecutionRead::Record(timer, ReadProtection::Snapshot)])
                        .await
                })
            }))?;
        assert_eq!(
            rows.0[0].len(),
            usize::from(matches!(record.phase, ExecutionPhase::Running(_))),
            "lease timer matches phase"
        );
        self.coverage.lock().unwrap().insert(operation.to_owned());
        Ok(())
    }
}
impl<P: ExecutionPort + 'static> Driver for StoreDriver<P> {
    type State = Observation<View>;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["replay"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            Kill => self.advance("Kill")?, Reset => self.advance("Reset")?, Start => self.advance("Start")?,
            UnknownLanded => self.advance("UnknownLanded")?,
            UnknownDropped => self.advance("UnknownDropped")?,
            RenewRace => self.advance("RenewRace")?,
            LateLanding => self.advance("LateLanding")?,
            Commands => self.advance("Commands")?, Renew => self.advance("Renew")?,
            FireLease => self.advance("FireLease")?, ClaimReady => self.advance("ClaimReady")?,
            Abandon => self.advance("Abandon")?, Tick => self.advance("Tick")?,
        })
    }
}
#[test]
fn given_sqlite_when_model_operations_commit_then_stored_rows_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    let port = runtime.block_on(crate::test_support::sqlite_port(&root));
    let port = crate::interleaved_test_support::Interleaved::new(port, Writers::Serialized);
    run_replay(StoreDriver {
        store: ExecutionStore::new(port.clone()),
        runtime,
        port,
        owned: None,
        abandoned_flush: None,
        view: View::default(),
        answer: Answer::NoCall,
        serial: 0,
        coverage: Default::default(),
        _root: Some(root),
        cleanup: None,
    });
}

impl<P: ExecutionPort + 'static> Drop for StoreDriver<P> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup(&self.runtime);
        }
    }
}
#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_model_operations_commit_then_stored_rows_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = fdb_fixture(&runtime);
    let port = crate::interleaved_test_support::Interleaved::new(port, Writers::Concurrent);
    run_replay(StoreDriver {
        store: ExecutionStore::new(port.clone()),
        runtime,
        port,
        owned: None,
        abandoned_flush: None,
        view: View::default(),
        answer: Answer::NoCall,
        serial: 0,
        coverage: Default::default(),
        _root: None,
        cleanup: Some(cleanup),
    });
}

fn run_replay<P: ExecutionPort + 'static>(driver: StoreDriver<P>) {
    let coverage = driver.coverage.clone();
    quint_connect::runner::run_test(
        driver,
        quint_connect::runner::Config {
            test_name: "whole execution operations".into(),
            gen_config: quint_connect::runner::RunConfig {
                spec: "../../quint/execution_store_mbt.qnt".into(),
                main: Some("execution_store_mbt".into()),
                init: Some("mbtInit".into()),
                step: Some("mbtStep".into()),
                max_samples: Some(60),
                max_steps: Some(40),
                seed: "0xfe4ce".into(),
            },
        },
    )
    .unwrap();
    for operation in [
        "Start",
        "Commands",
        "Renew",
        "Abandon",
        "Tick",
        "FireLease",
        "ClaimReady",
        "Kill",
        "KilledOwnerRejected",
        "StaleLeaseTimerIgnored",
        "AbandonedResumed",
        "UnknownLanded",
        "UnknownDropped",
        "RenewRace",
        "LateLanding",
        "ZombieFenced",
    ] {
        assert!(
            coverage.lock().unwrap().contains(operation),
            "fixed traces did not cover {operation}"
        );
    }
}

#[cfg(feature = "foundationdb")]
pub(super) fn fdb_fixture(
    runtime: &tokio::runtime::Runtime,
) -> (Arc<impl ExecutionPort + 'static>, Cleanup) {
    fdb_fixture_at(runtime, storage_types::ambient::uuid_v4().to_string())
}

#[cfg(feature = "foundationdb")]
pub(super) fn fdb_fixture_at(
    runtime: &tokio::runtime::Runtime,
    namespace: String,
) -> (Arc<impl ExecutionPort + 'static>, Cleanup) {
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    let port = runtime.block_on(async {
        let backend = kv_backend::foundationdb::FoundationDbBackend::initialize(
            kv_backend::foundationdb::FoundationDbOptions {
                cluster_file: Some(&cluster),
                cache_read_version_ms: 100,
                subspace_prefix: Some(namespace.as_bytes()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        Arc::new(
            kv_backend::KvStore::initialize_format(
                backend,
                storage_types::InitialStreamLineages::ONE,
            )
            .await
            .unwrap(),
        )
    });
    println!("OWNED_FIXTURE created foundationdb namespace={namespace}");
    let cleanup_backend = runtime
        .block_on(kv_backend::foundationdb::FoundationDbBackend::initialize(
            kv_backend::foundationdb::FoundationDbOptions {
                cluster_file: Some(&cluster),
                subspace_prefix: Some(namespace.as_bytes()),
                ..Default::default()
            },
        ))
        .unwrap();
    let cleanup: Cleanup = Box::new(move |runtime: &tokio::runtime::Runtime| {
        runtime.block_on(async {
            cleanup_backend.delete_namespace_keys().await.unwrap();
            assert!(!cleanup_backend.namespace_has_keys().await.unwrap());
        });
        println!("OWNED_FIXTURE deleted foundationdb namespace={namespace}");
    });
    (port, cleanup)
}

#[cfg(any(feature = "turso", feature = "postgres", feature = "rocksdb"))]
pub(super) fn replay_native<P: ExecutionPort + 'static>(
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
) {
    let port = crate::interleaved_test_support::Interleaved::new(port, Writers::Serialized);
    run_replay(StoreDriver {
        store: ExecutionStore::new(port.clone()),
        runtime,
        port,
        owned: None,
        abandoned_flush: None,
        view: View::default(),
        answer: Answer::NoCall,
        serial: 0,
        coverage: Default::default(),
        _root: None,
        cleanup: None,
    });
}
