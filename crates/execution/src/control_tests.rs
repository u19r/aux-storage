use std::sync::Arc;

use execution_provider::{
    errors::ExecutionError,
    execution_id::{NodeIncarnation, Shard},
    execution_port::{ExecutionAttempt, ExecutionPort, ExecutionRead},
    execution_record::ExecutionPhase as Phase,
    execution_store::{Control, ControlOutcome, ExecutionStore, OutputState, StartCommitted},
    execution_transition::TimerKind,
    flush::{FlushKind, FlushPlan},
    limiter::StateAccess,
    namespace::{NamespaceId, NamespaceName},
    wire::{Failure, Frame},
};
use storage_types::{AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, TimestampMillis};

use super::{
    interleaved_test_support::{Interleaved, Writers},
    subscriber_tests::start_plan,
};

pub(super) async fn verify<P: ExecutionPort + 'static>(port: Arc<P>) {
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("fixture".into()).unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(namespace.0, 1);
    verify_rule_handover(&store).await;
    given_queued_work_when_capacity_grows_then_admit_in_order(&store).await;
    verify_stale_kill_page(&store).await;
    verify_cancel_takeover(&store).await;
    let now = TimestampMillis::from_timestamp(10);
    let exclusive = |id| {
        let mut plan = start_plan(id, None);
        plan.target.key = Some("object".to_owned());
        plan.target.access = StateAccess::Exclusive { lazy: true };
        plan
    };
    let pin = exclusive(1).pin;
    let StartCommitted::RunHere(mut owner) = store.commit_start(exclusive(1)).await.unwrap() else {
        panic!()
    };
    let address = owner.fence.address();
    let key = execution_provider::limiter::LimitKey::Object(
        owner.record.target.object(address.namespace).unwrap(),
    );
    let StartCommitted::Accepted(queued) = store.commit_start(exclusive(2)).await.unwrap() else {
        panic!()
    };
    assert!(store.find_record(queued).await.unwrap().phase == Phase::Queued);
    for action in [Control::Pause, Control::Cancel] {
        let outcome = store.control(queued, action, now).await.unwrap();
        let request = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default());
        let key = key.clone();
        let rows = port
            .with_attempt(request, move |attempt| {
                Box::pin(async move { attempt.load_wave(&[ExecutionRead::WaitingHead(key)]).await })
            })
            .await
            .unwrap();
        assert!(
            rows.0[0].is_empty(),
            "queued control must remove the waiting row"
        );
        if matches!(action, Control::Pause) {
            assert_eq!(outcome, ControlOutcome::Accepted);
            assert!(store.find_record(queued).await.unwrap().phase == Phase::PausedAdmission);
            store
                .control(queued, Control::Resume(None), now)
                .await
                .unwrap();
            assert!(store.find_record(queued).await.unwrap().phase == Phase::Queued);
        } else {
            assert_eq!(outcome, ControlOutcome::Done);
            let OutputState::Completed(output) = store.find_output(queued).await.unwrap() else {
                panic!()
            };
            assert_eq!(output.result.unwrap_err().code, 409);
        }
    }
    let late = FlushPlan::new(&mut owner, vec![], FlushKind::Renew, now).unwrap();
    store.control(address, Control::Pause, now).await.unwrap();
    assert!(matches!(
        store.commit_flush(late).await,
        Err(ExecutionError::Fenced)
    ));
    store
        .control(address, Control::Resume(None), now)
        .await
        .unwrap();
    let (ready, stamp) = store
        .ready_head(NamespaceId(1), Shard(0))
        .await
        .unwrap()
        .unwrap();
    assert!(address == ready);
    let takeover = store
        .commit_claim(address, stamp, NodeIncarnation([2; 10]), pin, now)
        .await
        .unwrap()
        .unwrap();
    // An intervening pause invalidates an already committed claim. A fresh
    // load must reject it before any SDK call, even with the journal in hand.
    let mut stale = takeover;
    stale.load_after_registration();
    store.control(address, Control::Pause, now).await.unwrap();
    assert!(matches!(
        store.load_owned(stale).await,
        Err(ExecutionError::Fenced)
    ));
    store
        .control(address, Control::Resume(None), now)
        .await
        .unwrap();
    let (ready, stamp) = store
        .ready_head(NamespaceId(1), Shard(0))
        .await
        .unwrap()
        .unwrap();
    assert!(address == ready);
    let takeover = store
        .commit_claim(address, stamp, NodeIncarnation([2; 10]), pin, now)
        .await
        .unwrap()
        .unwrap();
    let mut resumed = store.load_owned(takeover).await.unwrap();
    let retry = FlushPlan::new(&mut resumed, vec![], FlushKind::Retry(now + 10), now).unwrap();
    store.commit_flush(retry).await.unwrap();
    store
        .control(address, Control::Resume(None), now)
        .await
        .unwrap();
    assert!(store.find_record(address).await.unwrap().phase == Phase::Ready);
    store.control(address, Control::Kill, now).await.unwrap();
    assert_eq!(
        store.control(address, Control::Kill, now).await.unwrap(),
        ControlOutcome::Conflict
    );
    let (_, input) = store.restart_input(address).await.unwrap();
    assert_eq!(input.input_parts().unwrap().1.as_ref(), b"input");
    store.control(address, Control::Purge, now).await.unwrap();
    assert!(matches!(
        store.find_record(address).await,
        Err(ExecutionError::NotFound)
    ));
    let mut plan = start_plan(3, None);
    plan.retention_ms = 0;
    let StartCommitted::RunHere(mut immediate) = store.commit_start(plan).await.unwrap() else {
        panic!()
    };
    let failure = Frame::terminal_failure(Failure::new(500, "failure")).unwrap();
    let end = FlushPlan::new(
        &mut immediate,
        vec![failure.clone()],
        FlushKind::End(failure),
        now,
    )
    .unwrap();
    store.commit_flush(end).await.unwrap();
    assert!(matches!(
        store.find_record(immediate.fence.address()).await,
        Err(ExecutionError::NotFound)
    ));
    // Reads do not expire due records. Only the matching timer can clear them.
    let overdue = now + 1001;
    let scan = store
        .scan_shard(Shard(0), None, 100, overdue)
        .await
        .unwrap();
    let timer = scan
        .timers
        .into_iter()
        .find(|t| t.address == queued && t.kind == TimerKind::Retention)
        .unwrap();
    assert!(matches!(
        store.find_output(queued).await.unwrap(),
        OutputState::Completed(_)
    ));
    store
        .fire_timer(timer, overdue, scan.version, None)
        .await
        .unwrap();
    assert!(matches!(
        store.find_output(queued).await,
        Err(ExecutionError::NotFound)
    ));
}

#[test]
fn sqlite_controls_and_retention() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let root = tempfile::tempdir().unwrap();
    runtime.block_on(async {
        let port = crate::test_support::sqlite_port(&root).await;
        verify(port).await;
    });
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn foundationdb_controls_and_retention() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(Box::pin(verify(port)));
    cleanup(&runtime);
}

pub(super) async fn verify_interrupted<P: ExecutionPort + 'static>(port: Arc<P>) {
    Box::pin(given_landed_control_when_reply_is_lost_then_outcome_resolves(port.clone())).await;
    Box::pin(given_landed_namespace_change_when_reply_is_lost_then_retry_succeeds(port.clone()))
        .await;
    Box::pin(given_queued_child_when_admitted_during_cancel_then_parent_commits(port)).await;
}

#[tokio::test]
async fn given_sqlite_when_commits_are_interrupted_then_controls_resolve() {
    let root = tempfile::tempdir().unwrap();
    verify_interrupted(crate::test_support::sqlite_port(&root).await).await;
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_commits_are_interrupted_then_controls_resolve() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(verify_interrupted(port));
    cleanup(&runtime);
}

async fn given_landed_control_when_reply_is_lost_then_outcome_resolves<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    use execution_provider::rules::RuleLimit;
    let now = TimestampMillis::from_timestamp(10);
    let port = Interleaved::new(port, Writers::Serialized);
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(NamespaceName::try_new("lost-control".into()).unwrap())
        .await
        .unwrap();
    // Without a local slot a landed cancel leaves its target Ready. With one,
    // the target is Running in the next epoch.
    for (id, local) in [(1, None), (2, Some(NodeIncarnation([9; 10])))] {
        let mut plan = start_plan(id, None);
        plan.namespace = namespace;
        let StartCommitted::RunHere(mut owner) = store.commit_start(plan).await.unwrap() else {
            panic!("owner")
        };
        let address = owner.fence.address();
        let suspend = FlushPlan::new(&mut owner, vec![], FlushKind::Suspend, now).unwrap();
        store.commit_flush(suspend).await.unwrap();
        port.lose_reply();
        let (outcome, _) = store
            .control_local(address, Control::Cancel, now, None, local)
            .await
            .unwrap();
        assert_eq!(outcome, ControlOutcome::Accepted);
        let phase = store.find_record(address).await.unwrap().phase;
        assert!(match local {
            Some(node) => phase == Phase::Running(node),
            None => phase == Phase::Ready,
        });
    }
    let limited = |id| {
        let mut plan = start_plan(id, None);
        plan.namespace = namespace;
        plan.target.scope = Some("full".into());
        plan.target.rules.push(RuleLimit {
            path: "full".into(),
            capacity: 1,
        });
        plan
    };
    let StartCommitted::RunHere(_) = store.commit_start(limited(3)).await.unwrap() else {
        panic!("slot owner")
    };
    let StartCommitted::Accepted(waiting) = store.commit_start(limited(4)).await.unwrap() else {
        panic!("queued")
    };
    store.control(waiting, Control::Pause, now).await.unwrap();
    port.lose_reply();
    let resumed = store.control(waiting, Control::Resume(None), now).await;
    assert_eq!(resumed.unwrap(), ControlOutcome::Done);
    assert!(store.find_record(waiting).await.unwrap().phase == Phase::Queued);
    // The id is reused before the lost purge is resolved.
    store.control(waiting, Control::Kill, now).await.unwrap();
    port.lose_reply();
    let reuse = ExecutionStore::new(port.clone());
    let mut replacement = limited(4);
    replacement.random_seed = 2;
    port.after_unknown(async move {
        reuse.commit_start(replacement).await.unwrap();
    });
    let purged = store.control(waiting, Control::Purge, now).await;
    assert_eq!(purged.unwrap(), ControlOutcome::Done);
    assert_eq!(store.find_record(waiting).await.unwrap().random_seed, 2);
}

async fn given_landed_namespace_change_when_reply_is_lost_then_retry_succeeds<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    let port = Interleaved::new(port, Writers::Serialized);
    let store = ExecutionStore::new(port.clone());
    let name = NamespaceName::try_new("lost-namespace".into()).unwrap();
    port.lose_reply();
    let created = store.create_namespace(name.clone()).await.unwrap();
    assert!(store.lookup_namespace(name.clone()).await.unwrap() == created);
    port.lose_reply();
    store.delete_namespace(name.clone()).await.unwrap();
    assert!(matches!(
        store.lookup_namespace(name).await,
        Err(ExecutionError::NamespaceNotFound)
    ));
}

async fn given_queued_child_when_admitted_during_cancel_then_parent_commits<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    use execution_provider::{
        execution_id::PendingId,
        execution_run::{ExecutionRun, RunEvent, RunStep},
        rules::RuleLimit,
        wire::{Message, ProtocolVersion, decode_message},
    };
    // Recorded from the Go SDK in
    // execution-provider/fixtures/cancellation.json.
    let cancel = hex::decode(concat!(
        "041000000000002c0a26696e765f313541656d7039666261664c345048333579427a655875396664",
        "767a4d74686f746a10012200",
    ))
    .unwrap();
    let cancel = Frame::from_bytes(cancel.into()).unwrap();
    let Message::Notify { target, .. } = decode_message(&cancel, ProtocolVersion::V7).unwrap()
    else {
        panic!("cancellation signal")
    };
    let now = TimestampMillis::from_timestamp(10);
    let port = Interleaved::new(port, Writers::Serialized);
    let store = ExecutionStore::new(port.clone());
    let namespace = store
        .create_namespace(NamespaceName::try_new("child-moves".into()).unwrap())
        .await
        .unwrap();
    let limited = |id, capacity| {
        let mut plan = start_plan(1, None);
        plan.id = id;
        plan.namespace = namespace;
        plan.target.scope = Some("moves".into());
        plan.target.rules.push(RuleLimit {
            path: "moves".into(),
            capacity,
        });
        plan
    };
    let parent = start_plan(1, None).id;
    let StartCommitted::RunHere(owner) = store.commit_start(limited(parent, 1)).await.unwrap()
    else {
        panic!("parent owner")
    };
    let StartCommitted::Accepted(child) = store
        .commit_start(limited(PendingId::Known(target), 1))
        .await
        .unwrap()
    else {
        panic!("queued child")
    };
    let growth = start_plan(3, None).id;
    store.commit_start(limited(growth, 3)).await.unwrap();
    let scan = store
        .scan_shard(Shard(0), Some(NamespaceId(namespace.0 - 1)), 100, now)
        .await
        .unwrap();
    let admission = scan
        .timers
        .into_iter()
        .find(|timer| timer.kind == TimerKind::LimitAdmission)
        .expect("growth schedules admission");
    let parent = owner.fence.address();
    let mut run = ExecutionRun::new(*owner);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let RunStep::Flush(plan) = run.apply(RunEvent::Frame(Ok(Some(cancel))), now).unwrap() else {
        panic!("signal flush")
    };
    let competitor = ExecutionStore::new(port.clone());
    port.before_commit(async move {
        competitor
            .fire_timer(admission, now, None, None)
            .await
            .unwrap();
    });
    run.committed(store.commit_flush(*plan).await.unwrap())
        .unwrap();
    assert!(store.find_record(child).await.unwrap().phase == Phase::Completed);
    let record = store.find_record(parent).await.unwrap();
    assert!(matches!(record.phase, Phase::Running(_)) && record.epoch == 1);
}

/// A start joins the queue after an admission page has read it and before the
/// page commits. It must not be left waiting beside a free slot.
#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_admission_page_when_start_queues_before_commit_then_it_is_admitted() {
    use execution_provider::rules::RuleLimit;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (inner, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(async {
        let port = Interleaved::new(inner, Writers::Concurrent);
        let store = ExecutionStore::new(port.clone());
        let namespace = store
            .create_namespace(NamespaceName::try_new("late-start".into()).unwrap())
            .await
            .unwrap();
        let now = TimestampMillis::from_timestamp(10);
        let limited = |id, capacity| {
            let mut plan = start_plan(id, None);
            plan.namespace = namespace;
            plan.target.scope = Some("growth".into());
            plan.target.rules.push(RuleLimit {
                path: "growth".into(),
                capacity,
            });
            plan
        };
        store.commit_start(limited(1, 1)).await.unwrap();
        let StartCommitted::Accepted(growth) = store.commit_start(limited(2, 3)).await.unwrap()
        else {
            panic!("growth queues behind its own admission page")
        };
        let scan = store.scan_shard(Shard(0), None, 100, now).await.unwrap();
        let admission = scan
            .timers
            .into_iter()
            .find(|timer| timer.kind == TimerKind::LimitAdmission)
            .expect("growth schedules admission");
        let (sender, queued) = tokio::sync::oneshot::channel();
        let competitor = ExecutionStore::new(port.clone());
        let late = limited(3, 3);
        port.before_commit(async move {
            let StartCommitted::Accepted(address) = competitor.commit_start(late).await.unwrap()
            else {
                panic!("admission keeps arrival order")
            };
            assert!(sender.send(address).is_ok());
        });
        store.fire_timer(admission, now, None, None).await.unwrap();
        for address in [growth, queued.await.unwrap()] {
            let record = store.find_record(address).await.unwrap();
            assert!(record.phase == Phase::Ready && record.held == 1);
        }
    });
    cleanup(&runtime);
}

/// Postgres deletes one table at a time. A flush that is open when the reap
/// starts must not leave a child in a table the reap has already cleared.
#[cfg(feature = "postgres")]
pub(super) async fn given_open_flush_when_namespace_is_reaped_then_no_child_survives<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    use execution_provider::{
        execution_address::ExecutionAddress, execution_id::PendingId, execution_run::ExecutionRun,
        wire::ProtocolVersion,
    };
    let port = Interleaved::new(port, Writers::Concurrent);
    let store = ExecutionStore::new(port.clone());
    let name = NamespaceName::try_new("reaped".into()).unwrap();
    let namespace = store.create_namespace(name.clone()).await.unwrap();
    let now = TimestampMillis::now();
    let mut plan = start_plan(1, None);
    plan.namespace = namespace;
    plan.now = now;
    let StartCommitted::RunHere(owner) = store.commit_start(plan).await.unwrap() else {
        panic!("parent owner")
    };
    let mut child = start_plan(2, None);
    child.namespace = namespace;
    child.now = now;
    let PendingId::Known(id) = child.id else {
        unreachable!()
    };
    let mut run = ExecutionRun::new(*owner);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let call = hex::decode("040d0000000000100a044563686f12046563686f50065807").unwrap();
    let flush = run
        .call_plan(Frame::from_bytes(call.into()).unwrap(), child, 6, now)
        .unwrap();
    store.delete_namespace(name).await.unwrap();
    let reaper = ExecutionStore::new(port.clone());
    let (sender, reaping) = tokio::sync::oneshot::channel();
    port.before_commit(async move {
        let reap = tokio::spawn(async move { reaper.reap_namespaces(now + 86_400_000).await });
        // The reap cannot finish while the flush holds its locks. Give it time
        // to reach the first one it needs.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(sender.send(reap).is_ok());
    });
    store.commit_flush(flush).await.unwrap();
    reaping.await.unwrap().await.unwrap().unwrap();
    assert!(matches!(
        store.find_record(ExecutionAddress { namespace, id }).await,
        Err(ExecutionError::NotFound)
    ));
}

async fn verify_rule_handover<P: ExecutionPort + 'static>(store: &ExecutionStore<P>) {
    use execution_provider::rules::RuleLimit;
    let now = TimestampMillis::from_timestamp(10);
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("handover".into()).unwrap(),
        )
        .await
        .unwrap();
    let scoped = |id, capacity, nested| {
        let mut plan = start_plan(id, None);
        plan.namespace = namespace;
        plan.target.scope = Some("orders".into());
        plan.target.rules.push(RuleLimit {
            path: "orders".into(),
            capacity,
        });
        if nested {
            plan.target.limit_key = Some("submit".into());
            plan.target.rules.push(RuleLimit {
                path: "orders/submit".into(),
                capacity: 1,
            });
        }
        plan
    };
    let StartCommitted::RunHere(first) = store.commit_start(scoped(1, 2, true)).await.unwrap()
    else {
        panic!()
    };
    let StartCommitted::Accepted(second) = store.commit_start(scoped(2, 2, true)).await.unwrap()
    else {
        panic!()
    };
    let StartCommitted::Accepted(third) = store.commit_start(scoped(3, 2, true)).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(store.find_record(second).await.unwrap().held, 1);
    assert_eq!(store.find_record(third).await.unwrap().held, 0);
    store
        .control(first.fence.address(), Control::Kill, now)
        .await
        .unwrap();
    // One commit hands the inner slot to the second and the outer slot to the
    // third.
    let scan = store.scan_shard(Shard(0), None, 16, now).await.unwrap();
    assert_eq!(scan.ready.len(), 2);
    let stamp = scan.ready.iter().find(|entry| entry.0 == third).unwrap().1;
    assert!(
        store
            .commit_claim(
                third,
                stamp,
                NodeIncarnation([1; 10]),
                scoped(3, 2, true).pin,
                now
            )
            .await
            .unwrap()
            .is_none()
    );
    let record = store.find_record(third).await.unwrap();
    assert!(record.phase == Phase::Queued && record.held == 1);
    store.control(third, Control::Pause, now).await.unwrap();
    store
        .control(third, Control::Resume(None), now)
        .await
        .unwrap();
    assert!(store.find_record(third).await.unwrap().phase == Phase::Queued);
    store.control(third, Control::Cancel, now).await.unwrap();
    let StartCommitted::RunHere(fourth) = store.commit_start(scoped(4, 2, false)).await.unwrap()
    else {
        panic!()
    };
    // Lowering capacity drains the surplus before another handover.
    let StartCommitted::Accepted(fifth) = store.commit_start(scoped(5, 1, false)).await.unwrap()
    else {
        panic!()
    };
    assert!(store.find_record(second).await.unwrap().phase == Phase::Ready);
    assert!(matches!(
        store
            .find_record(fourth.fence.address())
            .await
            .unwrap()
            .phase,
        Phase::Running(_)
    ));
    store.control(second, Control::Kill, now).await.unwrap();
    assert!(store.find_record(fifth).await.unwrap().phase == Phase::Queued);
    store
        .control(fourth.fence.address(), Control::Kill, now)
        .await
        .unwrap();
    assert!(store.find_record(fifth).await.unwrap().phase == Phase::Ready);
}

async fn verify_stale_kill_page<P: ExecutionPort + 'static>(store: &ExecutionStore<P>) {
    use execution_provider::{
        execution_id::PendingId, execution_run::ExecutionRun, notification_effects::Caller,
    };
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("stale-page".into()).unwrap(),
        )
        .await
        .unwrap();
    // Both calls name the same deterministic child, as when the caller
    // specifies an explicit child idempotency key. Leave the first page
    // unprocessed while purging and recreating both executions.
    for generation in 1..=2 {
        let now = TimestampMillis::from_timestamp(9 + generation as i64);
        let mut plan = start_plan(81, None);
        plan.namespace = namespace;
        plan.random_seed = generation;
        let StartCommitted::RunHere(parent) = store.commit_start(plan).await.unwrap() else {
            panic!("parent owner")
        };
        let address = parent.fence.address();
        let mut child = start_plan(
            82,
            Some(Caller {
                id: address.id,
                completion_id: 7,
                generation,
            }),
        );
        child.namespace = namespace;
        child.random_seed = generation;
        let PendingId::Known(id) = child.id else {
            unreachable!()
        };
        let target = execution_provider::execution_address::ExecutionAddress { namespace, id };
        let mut run = ExecutionRun::new(*parent);
        run.start_attempt(execution_provider::wire::ProtocolVersion::V7, now)
            .unwrap();
        let call = Frame::from_bytes(
            hex::decode("040d0000000000100a044563686f12046563686f50065807")
                .unwrap()
                .into(),
        )
        .unwrap();
        let flush = run.call_plan(call, child, 6, now).unwrap();
        run.committed(store.commit_flush(flush).await.unwrap())
            .unwrap();
        store.control(address, Control::Kill, now).await.unwrap();
        if generation == 1 {
            store.control(address, Control::Purge, now).await.unwrap();
            store.control(target, Control::Kill, now).await.unwrap();
            store.control(target, Control::Purge, now).await.unwrap();
            continue;
        }
        let before = store.find_record(target).await.unwrap();
        assert!(matches!(before.phase, Phase::Running(_)));
        let scan = store
            .scan_shard(Shard(0), Some(NamespaceId(namespace.0 - 1)), 16, now)
            .await
            .unwrap();
        let mut pages = scan
            .timers
            .into_iter()
            .filter(|timer| timer.kind == TimerKind::KillPropagation);
        let stale = pages.next().expect("previous parent page");
        let current = pages.next().expect("replacement parent page");
        assert!(stale.due_ms < current.due_ms);
        store.fire_timer(stale, now, None, None).await.unwrap();
        let after = store.find_record(target).await.unwrap();
        assert!(after.phase == before.phase);
        assert_eq!(after.epoch, before.epoch);
        store.fire_timer(current, now, None, None).await.unwrap();
        assert!(store.find_record(target).await.unwrap().phase == Phase::Completed);
    }
}

async fn verify_cancel_takeover<P: ExecutionPort + 'static>(store: &ExecutionStore<P>) {
    let now = TimestampMillis::from_timestamp(10);
    let mut plan = start_plan(93, None);
    plan.namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("cancel".into()).unwrap(),
        )
        .await
        .unwrap();
    let StartCommitted::RunHere(mut owner) = store.commit_start(plan).await.unwrap() else {
        panic!()
    };
    let address = owner.fence.address();
    let stale = FlushPlan::new(&mut owner, vec![], FlushKind::Renew, now).unwrap();
    let suspend = FlushPlan::new(&mut owner, vec![], FlushKind::Suspend, now).unwrap();
    store.commit_flush(suspend).await.unwrap();
    assert!(store.find_record(address).await.unwrap().phase == Phase::Suspended);
    let (outcome, takeover) = store
        .control_local(
            address,
            Control::Cancel,
            now,
            None,
            Some(NodeIncarnation([9; 10])),
        )
        .await
        .unwrap();
    assert_eq!(outcome, ControlOutcome::Accepted);
    let takeover = takeover.expect("reserved cancellation resumes locally");
    assert!(matches!(
        store.find_record(address).await.unwrap().phase,
        Phase::Running(_)
    ));
    let resumed = store.load_owned(takeover).await.unwrap();
    assert!(resumed.fence.address() == address);
    assert!(matches!(
        store.commit_flush(stale).await,
        Err(ExecutionError::Fenced)
    ));
}

async fn given_queued_work_when_capacity_grows_then_admit_in_order<P: ExecutionPort + 'static>(
    store: &ExecutionStore<P>,
) {
    use execution_provider::rules::RuleLimit;
    let now = TimestampMillis::from_timestamp(10);
    let namespace = store
        .create_namespace(
            execution_provider::namespace::NamespaceName::try_new("growth".into()).unwrap(),
        )
        .await
        .unwrap();
    let scoped = |id, capacity| {
        let mut plan = start_plan(id, None);
        plan.namespace = namespace;
        plan.target.scope = Some("growth".into());
        plan.target.rules.push(RuleLimit {
            path: "growth".into(),
            capacity,
        });
        plan
    };
    let StartCommitted::RunHere(owner) = store.commit_start(scoped(1, 1)).await.unwrap() else {
        panic!()
    };
    let mut queued = Vec::new();
    for id in 2..=13 {
        let StartCommitted::Accepted(address) = store.commit_start(scoped(id, 1)).await.unwrap()
        else {
            panic!()
        };
        queued.push(address);
    }
    let StartCommitted::Accepted(growth) = store.commit_start(scoped(14, 12)).await.unwrap() else {
        panic!()
    };
    let StartCommitted::Accepted(newcomer) = store.commit_start(scoped(15, 12)).await.unwrap()
    else {
        panic!()
    };
    for _ in 0..2 {
        let scan = store
            .scan_shard(Shard(0), Some(NamespaceId(namespace.0 - 1)), 100, now)
            .await
            .unwrap();
        let timer = scan
            .timers
            .into_iter()
            .find(|timer| timer.kind == TimerKind::LimitAdmission)
            .expect("growth keeps a durable admission page");
        store.fire_timer(timer, now, None, None).await.unwrap();
    }
    for address in queued.iter().take(11) {
        assert!(store.find_record(*address).await.unwrap().phase == Phase::Ready);
    }
    for address in [queued[11], growth, newcomer] {
        assert!(store.find_record(address).await.unwrap().phase == Phase::Queued);
    }
    // A queued execution carries its old capacity, which must not lower the
    // current limiter while claiming its newly assigned slot.
    let scan = store
        .scan_shard(Shard(0), Some(NamespaceId(namespace.0 - 1)), 100, now)
        .await
        .unwrap();
    let stamp = scan
        .ready
        .iter()
        .find(|entry| entry.0 == queued[0])
        .unwrap()
        .1;
    assert!(
        store
            .commit_claim(
                queued[0],
                stamp,
                NodeIncarnation([1; 10]),
                scoped(2, 1).pin,
                now
            )
            .await
            .unwrap()
            .is_some()
    );
    store
        .control(owner.fence.address(), Control::Kill, now)
        .await
        .unwrap();
    assert!(store.find_record(queued[11]).await.unwrap().phase == Phase::Ready);
}
