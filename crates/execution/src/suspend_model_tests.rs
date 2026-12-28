use std::sync::Arc;

use execution_provider::{
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, ExecutionId, NodeIncarnation, PendingId, RoutingKey, Shard},
    execution_port::{ExecutionAttempt, ExecutionPort, ExecutionRead},
    execution_record::{EndpointPin, ExecutionPhase, ExecutionTarget},
    execution_run::{ExecutionRun, RunEvent, RunStep},
    execution_store::{ExecutionStore, StartCommitted, StartPlan},
    execution_transition::TimerKind,
    limiter::StateAccess,
    namespace::NamespaceId,
    wire::{Frame, ProtocolVersion},
};
use quint_connect::{Config, Driver, Result, State, Step, switch};
use serde::Deserialize;
use storage_types::{AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, TimestampMillis};

use crate::{
    execution_store_model_tests::{Answer, Observation},
    interleaved_test_support::Writers,
};
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct View {
    phase: String,
    inbound: bool,
    entries: u32,
}
struct SuspendDriver<P: ExecutionPort + 'static> {
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
    store: ExecutionStore<P>,
    run: Option<ExecutionRun>,
    child: Option<Box<execution_provider::execution_store::OwnedExecution>>,
    address: ExecutionAddress,
    serial: u32,
    view: View,
    answer: Answer,
    coverage: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>>,
    cleanup: Option<crate::execution_store_model_tests::Cleanup>,
}
impl<P: ExecutionPort + 'static> State<SuspendDriver<P>> for Observation<View> {
    fn from_driver(driver: &SuspendDriver<P>) -> Result<Self> {
        Ok(Self {
            mbt_state: driver.view.clone(),
            mbt_answer: driver.answer,
        })
    }
}
impl<P: ExecutionPort + 'static> SuspendDriver<P> {
    fn apply_event(&mut self, event: RunEvent) -> Result {
        let run = self.run.as_mut().expect("running owner");
        let RunStep::Flush(plan) = run.apply(event, TimestampMillis::from_timestamp(1))? else {
            panic!("expected flush")
        };
        let receipt = self.runtime.block_on(self.store.commit_flush(*plan))?;
        assert!(receipt.fence.address() == self.address);
        self.answer = Answer::flush(&receipt.phase);
        run.committed(receipt)?;
        Ok(())
    }
    const PIN: EndpointPin = EndpointPin {
        endpoint: EndpointId([1; 16]),
        version: ProtocolVersion::V7,
    };
    fn start(
        &self,
        id: PendingId,
        caller: Option<execution_provider::notification_effects::Caller>,
    ) -> Result<Box<execution_provider::execution_store::OwnedExecution>> {
        let now = TimestampMillis::from_timestamp(1);
        let target = ExecutionTarget {
            limit_key: None,
            rules: vec![],
            access: StateAccess::Stateless,
            service: execution_provider::service_definition::ServiceName::parse("Echo".into())?,
            handler: execution_provider::service_definition::HandlerName::parse("echo".into())?,
            key: None,
            scope: None,
            idempotency_key: None,
        };
        let StartCommitted::RunHere(owned) =
            self.runtime.block_on(self.store.commit_start(StartPlan {
                namespace_access: None,
                caller,
                namespace: self.address.namespace,
                id,
                target,
                pin: Self::PIN,
                input: Frame::input(vec![], bytes::Bytes::from_static(b"input"))?,
                node: Some(NodeIncarnation([1; 10])),
                now,
                delay_until: None,
                retention_ms: 60000,
                content_type: None,
                set_content_type_if_empty: false,
                random_seed: 1,
            }))?
        else {
            panic!("new owner")
        };
        Ok(owned)
    }
    fn advance(&mut self, operation: &str) -> Result {
        self.coverage.lock().unwrap().insert(operation.into());
        let previous = self.view.clone();
        let now = TimestampMillis::from_timestamp(1);
        match operation {
            "Reset" => {
                self.serial += 1;
                let namespace = self.runtime.block_on(self.store.create_namespace(
                    execution_provider::namespace::NamespaceName::try_new(format!(
                        "trace-{}",
                        self.serial
                    ))?,
                ))?;
                assert_eq!(namespace.0, self.serial);
                self.address.namespace = NamespaceId(self.serial);
                self.child = None;
                let owned = self.start(PendingId::Known(self.address.id), None)?;
                let mut run = ExecutionRun::new(*owned);
                run.start_attempt(ProtocolVersion::V7, now)?;
                self.run = Some(run);
                self.apply_event(RunEvent::Frame(Ok(Some(Frame::from_bytes(
                    hex::decode("040c00000000000408015806")?.into(),
                )?))))?;
            }
            "Progress" => {
                // Pin the child's reply before the parent updates its running
                // record.
                self.child = Some(self.start(
                    PendingId::Versionstamped(RoutingKey(1)),
                    Some(execution_provider::notification_effects::Caller {
                        id: self.address.id,
                        generation: 1,
                        completion_id: 6,
                    }),
                )?);
                let run = self.run.as_mut().expect("running owner");
                let RunStep::Flush(plan) = run.report_wait(now)? else {
                    unreachable!()
                };
                let receipt = self.runtime.block_on(self.store.commit_flush(*plan))?;
                self.answer = Answer::flush(&receipt.phase);
                run.committed(receipt)?;
            }
            "Suspend" => self.apply_event(RunEvent::Frame(Ok(Some(Frame::from_bytes(
                hex::decode("000100000000000722050a01062801")?.into(),
            )?))))?,
            "Absorb" => self.apply_event(RunEvent::Notified)?,
            "Notify" if self.child.is_some() => {
                use execution_provider::flush::{FlushKind, FlushPlan};
                let mut child = self.child.take().unwrap();
                let output = Frame::from_bytes(hex::decode("04010000000000027200")?.into())?;
                let plan = FlushPlan::new(&mut child, vec![], FlushKind::End(output), now)?;
                self.runtime.block_on(self.store.commit_flush(plan))?;
                self.coverage
                    .lock()
                    .unwrap()
                    .insert("reply_after_progress".into());
                self.answer = Answer::NoTakeover;
            }
            "Notify" => {
                let mut after = Some(NamespaceId(self.serial - 1));
                loop {
                    let scan =
                        self.runtime
                            .block_on(self.store.scan_shard(Shard(0), after, 100, now))?;
                    if let Some(timer) = scan
                        .timers
                        .into_iter()
                        .find(|t| t.address == self.address && t.kind == TimerKind::Sleep)
                    {
                        let takeover = self.runtime.block_on(self.store.fire_timer(
                            timer,
                            now,
                            scan.version,
                            None,
                        ))?;
                        assert!(takeover.is_none());
                        self.answer = Answer::NoTakeover;
                        break;
                    }
                    after = scan.after;
                    assert!(after.is_some(), "stored sleep timer");
                }
            }
            "End" => {
                let output = Frame::from_bytes(bytes::Bytes::from_static(&[
                    4, 1, 0, 0, 0, 0, 0, 2, 114, 0,
                ]))?;
                self.run
                    .as_mut()
                    .expect("running owner")
                    .apply(RunEvent::Frame(Ok(Some(output))), now)?;
                self.apply_event(RunEvent::Frame(Ok(Some(Frame::from_bytes(
                    bytes::Bytes::from_static(&[0, 3, 0, 0, 0, 0, 0, 0]),
                )?))))?;
                self.run = None;
            }
            "Claim" => {
                let (address, stamp) = self
                    .runtime
                    .block_on(self.store.ready_head(self.address.namespace, Shard(0)))?
                    .expect("ready notification");
                let takeover = self
                    .runtime
                    .block_on(self.store.commit_claim(
                        address,
                        stamp,
                        NodeIncarnation([1; 10]),
                        Self::PIN,
                        now,
                    ))?
                    .expect("claim");
                assert!(takeover.address() == self.address);
                self.answer = Answer::Claimed;
                let owned = self.runtime.block_on(self.store.load_owned(takeover))?;
                let mut run = ExecutionRun::new(owned);
                run.start_attempt(ProtocolVersion::V7, now)?;
                self.run = Some(run);
            }
            _ => unreachable!(),
        }
        let record = self
            .runtime
            .block_on(self.store.find_record(self.address))?;
        let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default());
        let address = self.address;
        let rows = self
            .runtime
            .block_on(self.port.with_attempt(request, move |attempt| {
                Box::pin(async move {
                    attempt
                        .load_wave(&[ExecutionRead::Inbound(
                            address.namespace,
                            address.id,
                            storage_types::ReadProtection::Snapshot,
                        )])
                        .await
                })
            }))?;
        self.view = View {
            phase: match record.phase {
                ExecutionPhase::Running(_) => "Running",
                ExecutionPhase::Suspended => "Suspended",
                ExecutionPhase::Ready => "Ready",
                ExecutionPhase::Completed => "Completed",
                _ => panic!("unexpected phase"),
            }
            .into(),
            inbound: !rows.0[0].is_empty(),
            entries: record.entries
                - 2
                - u32::from(matches!(record.phase, ExecutionPhase::Completed)),
        };
        let witness = match operation {
            "Suspend"
                if previous.inbound && self.view.phase == "Running" && self.view.entries == 1 =>
            {
                Some("reinvoked")
            }
            "Notify" if previous.phase == "Suspended" && self.view.phase == "Ready" => {
                Some("resumed")
            }
            "End" if self.view.phase == "Completed" && self.view.entries == 1 => Some("completed"),
            _ => None,
        };
        if let Some(witness) = witness {
            self.coverage.lock().unwrap().insert(witness.into());
        }
        Ok(())
    }
}
impl<P: ExecutionPort + 'static> Driver for SuspendDriver<P> {
    type State = Observation<View>;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["replay"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        switch!(step { Prepare => self.answer = Answer::NoCall, Progress => self.advance("Progress")?, Reset => self.advance("Reset")?, Suspend => self.advance("Suspend")?, Notify => self.advance("Notify")?, Absorb => self.advance("Absorb")?, Claim => self.advance("Claim")?, End => self.advance("End")?, })
    }
}
impl<P: ExecutionPort + 'static> Drop for SuspendDriver<P> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup(&self.runtime);
        }
    }
}
fn verify_local_resume<P: ExecutionPort + 'static>(driver: &mut SuspendDriver<P>) {
    use execution_provider::execution_id::{CallbackId, SignalIndex};
    let node = NodeIncarnation([3; 10]);
    let now = TimestampMillis::from_timestamp(1);
    driver.advance("Reset").unwrap();
    driver.advance("Suspend").unwrap();
    let address = driver.address;
    driver.runtime.block_on(async {
        let scan = driver
            .store
            .scan_shard(Shard(0), Some(NamespaceId(driver.serial - 1)), 100, now)
            .await
            .unwrap();
        let timer = scan
            .timers
            .into_iter()
            .find(|t| t.address == address && t.kind == TimerKind::Sleep)
            .unwrap();
        let next = driver
            .store
            .fire_timer(timer, now, scan.version, Some(node))
            .await
            .unwrap()
            .unwrap();
        let owned = driver.store.load_owned(next).await.unwrap();
        assert!(owned.record.phase == ExecutionPhase::Running(node));
        assert_eq!(owned.inbound.len(), 1);
        assert!(
            driver
                .store
                .ready_head(address.namespace, Shard(0))
                .await
                .unwrap()
                .is_none()
        );
    });
    driver.advance("Reset").unwrap();
    // Suspend on signal 17 instead of the outstanding sleep completion.
    let suspend = Frame::from_bytes(
        hex::decode("000100000000000722051201112801")
            .unwrap()
            .into(),
    )
    .unwrap();
    driver
        .apply_event(RunEvent::Frame(Ok(Some(suspend))))
        .unwrap();
    let address = driver.address;
    driver.runtime.block_on(async {
        let id = CallbackId::try_new(address.id, SignalIndex::try_new(17).unwrap()).unwrap();
        let next = driver
            .store
            .complete_callback(
                address.namespace,
                id,
                Ok(bytes::Bytes::new()),
                Some((node, now)),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            driver
                .store
                .complete_callback(
                    address.namespace,
                    id,
                    Ok(bytes::Bytes::new()),
                    Some((node, now))
                )
                .await
                .unwrap()
                .is_none()
        );
        let owned = driver.store.load_owned(next).await.unwrap();
        assert!(owned.record.phase == ExecutionPhase::Running(node));
        assert_eq!(owned.inbound.len(), 2);
        assert!(
            driver
                .store
                .ready_head(address.namespace, Shard(0))
                .await
                .unwrap()
                .is_none()
        );
    });
}

fn run_replay<P: ExecutionPort + 'static>(
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
    writers: Writers,
    cleanup: Option<crate::execution_store_model_tests::Cleanup>,
) {
    let coverage = Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
    let raw_port = port;
    let port = crate::interleaved_test_support::Interleaved::new(raw_port.clone(), writers);
    let mut driver = SuspendDriver {
        store: ExecutionStore::new(port.clone()),
        runtime,
        port,
        run: None,
        child: None,
        address: ExecutionAddress {
            namespace: NamespaceId(0),
            id: ExecutionId {
                routing: RoutingKey(0),
                uuid: [8; 16],
            },
        },
        serial: 0,
        view: View::default(),
        answer: Answer::NoCall,
        coverage: coverage.clone(),
        cleanup,
    };
    driver.advance("Reset").unwrap();
    let address = driver.address;
    let competitor = ExecutionStore::new(raw_port.clone());
    driver.port.before_commit(async move {
        let now = TimestampMillis::from_timestamp(1);
        let scan = competitor
            .scan_shard(
                Shard(0),
                Some(NamespaceId(address.namespace.0 - 1)),
                100,
                now,
            )
            .await
            .unwrap();
        let timer = scan
            .timers
            .into_iter()
            .find(|timer| {
                timer.address == address
                    && timer.kind == execution_provider::execution_transition::TimerKind::Sleep
            })
            .expect("sleep timer");
        competitor
            .fire_timer(timer, now, scan.version, None)
            .await
            .unwrap();
    });
    driver.advance("Suspend").unwrap();
    assert_eq!(
        driver.view.phase, "Running",
        "suspend retries after the notifier wins"
    );
    assert_eq!(
        driver.view.entries, 1,
        "retry journals the notification once"
    );
    assert!(!driver.view.inbound);
    coverage.lock().unwrap().insert("suspend_aborted".into());
    let port = driver.port.clone();
    let cancel_before_commit = |address| {
        let competitor = ExecutionStore::new(raw_port.clone());
        port.before_commit(async move {
            assert!(matches!(
                competitor
                    .control(
                        address,
                        execution_provider::execution_store::Control::Cancel,
                        TimestampMillis::from_timestamp(1)
                    )
                    .await
                    .unwrap(),
                execution_provider::execution_store::ControlOutcome::Accepted
            ));
        });
    };
    // Pause after reading the first notification. A concurrent append
    // must survive this commit and be journalled by the next wake.
    #[cfg(feature = "foundationdb")]
    if matches!(writers, Writers::Concurrent) {
        // An append after an empty snapshot must remain visible even when
        // that snapshot needs no owner write.
        driver.advance("Reset").unwrap();
        cancel_before_commit(driver.address);
        driver.advance("Absorb").unwrap();
        assert_eq!(driver.view.entries, 0);
        assert!(driver.view.inbound);
        driver.advance("Absorb").unwrap();
        assert_eq!(driver.view.entries, 1);
        assert!(!driver.view.inbound);

        driver.advance("Reset").unwrap();
        driver.advance("Notify").unwrap();
        cancel_before_commit(driver.address);
        driver.advance("Absorb").unwrap();
        assert_eq!(driver.view.entries, 1);
        assert!(driver.view.inbound);
        driver.advance("Absorb").unwrap();
        assert_eq!(driver.view.entries, 2);
        assert!(!driver.view.inbound);
    }
    // A concurrent cancellation appends another inbound row after the claim
    // reads.
    driver.advance("Reset").unwrap();
    driver.advance("Suspend").unwrap();
    driver.advance("Notify").unwrap();
    cancel_before_commit(driver.address);
    driver.advance("Claim").unwrap();
    assert_eq!(driver.view.phase, "Running");
    driver.advance("Absorb").unwrap();
    assert_eq!(
        driver.view.entries, 2,
        "fresh claim retains both notifications"
    );
    assert!(!driver.view.inbound);
    coverage.lock().unwrap().insert("claim_aborted".into());
    verify_local_resume(&mut driver);
    quint_connect::runner::run_test(
        driver,
        quint_connect::runner::Config {
            test_name: "suspend notification".into(),
            gen_config: quint_connect::runner::RunConfig {
                spec: "../../quint/execution_suspend_notify_mbt.qnt".into(),
                main: Some("execution_suspend_notify_mbt".into()),
                init: Some("mbtInit".into()),
                step: Some("mbtStep".into()),
                max_samples: Some(40),
                max_steps: Some(24),
                seed: "0x5e11".into(),
            },
        },
    )
    .unwrap();
    for operation in [
        "Progress",
        "reply_after_progress",
        "Suspend",
        "Notify",
        "Absorb",
        "Claim",
        "End",
        "resumed",
        "reinvoked",
        "completed",
        "suspend_aborted",
        "claim_aborted",
    ] {
        assert!(
            coverage.lock().unwrap().contains(operation),
            "missing {operation}"
        );
    }
}
#[test]
fn given_sqlite_when_suspend_notifications_replay_then_rows_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    let port = runtime.block_on(crate::test_support::sqlite_port(&root));
    run_replay(runtime, port, Writers::Serialized, None);
}
#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_suspend_notifications_replay_then_rows_match() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    run_replay(runtime, port, Writers::Concurrent, Some(cleanup));
}

#[cfg(any(feature = "turso", feature = "postgres", feature = "rocksdb"))]
pub(super) fn replay_native<P: ExecutionPort + 'static>(
    runtime: tokio::runtime::Runtime,
    port: Arc<P>,
) {
    run_replay(runtime, port, Writers::Serialized, None);
}
