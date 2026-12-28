use bytes::Bytes;
use storage_types::TimestampMillis;

use super::{errors::RunFailure, execution_run::*};
use crate::{
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, RoutingKey},
    execution_record::{ExecutionFence, ExecutionPhase, ExecutionRecord, ExecutionTarget},
    execution_store::OwnedExecution,
    namespace::NamespaceId,
    owner_lease::MarkerValue,
    test_support::recorded_frame as captured,
    wire::{Frame, ProtocolVersion},
};

fn run() -> ExecutionRun {
    ExecutionRun::new(initial_owner())
}

fn initial_owner() -> OwnedExecution {
    let now = TimestampMillis::from_timestamp(0);
    let node = NodeIncarnation([0; 10]);
    let input = Frame::input(Vec::new(), Bytes::from_static(b"input")).unwrap();
    OwnedExecution {
        inbound: vec![],
        state: Default::default(),
        fence: ExecutionFence {
            generation: 7,
            address: ExecutionAddress {
                namespace: NamespaceId(0),
                id: ExecutionId {
                    routing: RoutingKey(0),
                    uuid: [0; 16],
                },
            },
            node,
            marker: MarkerValue::opened(1, now),
            version: None,
        },
        record: ExecutionRecord {
            owner_marker: Some(MarkerValue::opened(1, now)),
            held: 0,
            suspension_count: 0,
            awaiting_reported: false,
            caller: None,
            awaiting: vec![],
            target: ExecutionTarget {
                limit_key: None,
                rules: vec![],
                access: crate::limiter::StateAccess::Stateless,
                service: crate::service_definition::ServiceName::parse("service".into()).unwrap(),
                handler: crate::service_definition::HandlerName::parse("handler".into()).unwrap(),
                key: None,
                scope: None,
                idempotency_key: None,
            },
            content_type: None,
            set_content_type_if_empty: false,
            phase: ExecutionPhase::Running(node),
            epoch: 1,
            pin: None,
            entries: 1,
            commands: 1,
            journal_bytes: input.bytes().len() as u32,
            random_seed: 7,
            created_at: now,
            last_stored_at: now,
            retain_until: None,
            retention_ms: 60000,
            retries: 0,
        }
        .into(),
        journal: vec![input],
    }
}
#[test]
fn replay_keeps_input_bytes() {
    let mut run = run();
    let original = run.owned().journal[0].bytes().clone();
    let start = run
        .start_attempt(ProtocolVersion::V9, TimestampMillis::from_timestamp(0))
        .unwrap();
    assert_eq!(start.frames.len(), 2);
    assert_eq!(start.frames[1].bytes(), &original);
}
#[test]
fn inactivity_closes_then_aborts() {
    let mut run = run();
    let now = TimestampMillis::from_timestamp(0);
    assert!(matches!(
        run.apply(RunEvent::Inactive, now).unwrap(),
        RunStep::CloseInput
    ));
    assert!(matches!(
        run.apply(RunEvent::Inactive, now).unwrap(),
        RunStep::Fail(RunFailure::AbortTimeout)
    ));
}
#[test]
fn stalled_task_cannot_start_or_continue_at_the_self_fence() {
    let now = TimestampMillis::from_timestamp(
        crate::constants::EXECUTION_LEASE_MS - crate::constants::LEASE_SELF_FENCE_MS,
    );
    assert!(matches!(
        run().start_attempt(ProtocolVersion::V9, now),
        Err(crate::errors::ExecutionError::Fenced)
    ));
    assert!(matches!(
        run().apply(RunEvent::Inactive, now).unwrap(),
        RunStep::Fail(RunFailure::LeaseLapsed)
    ));
}
#[test]
fn elapsed_lease_rejects_renewal() {
    assert!(matches!(
        run()
            .apply(RunEvent::LeaseDue, TimestampMillis::from_timestamp(20000))
            .unwrap(),
        RunStep::Fail(RunFailure::LeaseLapsed)
    ));
}
#[test]
fn stream_end_is_failure() {
    assert!(matches!(
        run()
            .apply(
                RunEvent::Frame(Ok(None)),
                TimestampMillis::from_timestamp(0)
            )
            .unwrap(),
        RunStep::Fail(RunFailure::StreamEnded)
    ));
}

#[test]
fn run_proposal_replies_once_after_commit_in_the_requested_form() {
    use crate::{flush::FlushReceipt, wire::MessageKind};
    for (command, proposal, response) in [
        (
            "run-one",
            "propose-with-ack",
            MessageKind::ProposeRunCompletionAck,
        ),
        ("run-five", "propose-without-ack", MessageKind::RunResult),
    ] {
        let mut run = run();
        let now = TimestampMillis::from_timestamp(1);
        run.start_attempt(ProtocolVersion::V7, now).unwrap();
        for frame in [captured(command), captured("awaiting-on")] {
            assert!(matches!(
                run.apply(RunEvent::Frame(Ok(Some(frame))), now).unwrap(),
                RunStep::Continue
            ));
        }
        let proposal = captured(proposal);
        let RunStep::Flush(plan) = run
            .apply(RunEvent::Frame(Ok(Some(proposal.clone()))), now)
            .unwrap()
        else {
            panic!("proposal must flush")
        };
        assert_eq!(plan.entries.len(), 2);
        assert_eq!(plan.entries[1].header().kind(), MessageKind::RunResult);
        assert_eq!(run.owned().journal.len(), 1);
        let mut fence = plan.fence;
        fence.marker = plan.next;
        let committed = run
            .committed(FlushReceipt {
                output: None,
                now,
                delivered: vec![],
                children: vec![],
                response: None,
                takeover: None,
                fence,
                entries: plan.entries,
                phase: plan.phase,
            })
            .unwrap();
        assert_eq!(committed.frames.len(), 1);
        assert_eq!(committed.frames[0].header().kind(), response);
        assert_eq!(run.owned().journal.len(), 3);
        assert!(matches!(
            run.apply(RunEvent::Frame(Ok(Some(proposal))), now).unwrap(),
            RunStep::Fail(RunFailure::Protocol(_))
        ));
    }
}

#[test]
fn shared_handler_rejects_every_mutation_before_commit() {
    for kind in ["set-state", "clear-state", "clear-all-state"] {
        let mut owned = initial_owner();
        std::sync::Arc::make_mut(&mut owned.record).target.key = Some("counter".into());
        std::sync::Arc::make_mut(&mut owned.record).target.access =
            crate::limiter::StateAccess::Shared { lazy: false };
        let mut run = ExecutionRun::new(owned);
        let event = RunEvent::Frame(Ok(Some(captured(kind))));
        let RunStep::Fail(RunFailure::Protocol(fault)) = run
            .apply(event, TimestampMillis::from_timestamp(1))
            .unwrap()
        else {
            panic!("shared mutation was not rejected")
        };
        assert_eq!(fault.code(), 571);
        assert_eq!(run.owned().journal.len(), 1);
    }
}

#[test]
fn allocations_for_retry_preserving_pending_commands() {
    let mut run = run();
    let now = TimestampMillis::from_timestamp(0);
    let command = captured("run-one");
    let bytes = command.bytes().clone();
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "allocations_for_retry_preserving_pending_commands",
        file!(),
        line!(),
        Some("retry"),
    );
    assert!(matches!(
        run.apply(RunEvent::Frame(Ok(Some(command))), now).unwrap(),
        RunStep::Continue
    ));
    let plan = run
        .stop(
            crate::flush::FlushKind::Retry(TimestampMillis::from_timestamp(500)),
            now,
        )
        .unwrap();
    let report = guard.finish();
    alloc_counter::emit_report(&report).unwrap();
    assert_eq!(plan.entries.len(), 1);
    assert_eq!(plan.entries[0].bytes(), &bytes);
}

#[test]
fn journal_progress_preserves_the_record_encoding_on_resume() {
    use crate::{codec::Record, wire::NotificationId};
    let mut owner = initial_owner();
    let record = std::sync::Arc::make_mut(&mut owner.record);
    record.phase = ExecutionPhase::Suspended;
    record.retries = 3;
    record.suspension_count = 7;
    record.awaiting.push(NotificationId::Signal(17));
    let mut progress = record.progress();
    assert_eq!(record.encode_progress(progress), record.encode());
    let now = TimestampMillis::from_timestamp(42);
    progress.append(13, now);
    progress.phase = ExecutionPhase::Running(NodeIncarnation([1; 10]));
    let encoded = record.encode_progress(progress);
    record.apply_progress(progress);
    assert_eq!(encoded, record.encode());
    let stored = ExecutionRecord::decode(&encoded).unwrap();
    assert!(stored.awaiting.is_empty());
    assert_eq!(stored.suspension_count, 6);
    assert_eq!(stored.retries, 0);
    assert_eq!(stored.entries, 2);
    assert_eq!(stored.last_stored_at, now);
    assert_eq!(
        stored.journal_bytes as usize,
        owner.journal[0].bytes().len() + 13
    );
}

#[test]
fn duplicate_inbound_page_only_reinvokes_with_real_lookahead() {
    use crate::{
        execution_id::EndpointId,
        execution_record::EndpointPin,
        flush::{FlushKind, FlushPlan},
    };
    for extra in [0, 1] {
        let mut owner = initial_owner();
        let notification = Frame::timer_fired(99).unwrap();
        let record = std::sync::Arc::make_mut(&mut owner.record);
        record.pin = Some(EndpointPin {
            endpoint: EndpointId([0; 16]),
            version: ProtocolVersion::V9,
        });
        owner.journal.push(notification.clone());
        let mut plan = FlushPlan::new(
            &mut owner,
            vec![],
            FlushKind::Suspend,
            TimestampMillis::from_timestamp(0),
        )
        .unwrap();
        plan.read_inbox(&owner, owner.journal.len(), None).unwrap();
        let mut rows = Vec::new();
        for index in 0..crate::constants::INBOUND_ABSORB_LIMIT + extra {
            let mut stamp = [0; 12];
            stamp[8..].copy_from_slice(&index.to_be_bytes());
            rows.push(Bytes::copy_from_slice(&stamp));
            rows.push(notification.bytes().clone());
        }
        let mut writes = plan.writes.clone();
        let (notifications, phase) = plan
            .absorb(plan.inbox.as_ref().unwrap(), rows, &mut writes)
            .unwrap();
        assert!(notifications.is_empty());
        assert_eq!(matches!(phase, ExecutionPhase::Running(_)), extra == 1);
        assert_eq!(
            writes
                .iter()
                .filter(|write| matches!(
                    write,
                    crate::execution_port::ExecutionWrite::Delete(
                        crate::execution_port::ExecutionKey::Inbound(..)
                    )
                ))
                .count(),
            crate::constants::INBOUND_ABSORB_LIMIT as usize
        );
    }
}

#[test]
fn allocations_for_start_and_replay() {
    for (count, label) in [(0, "start"), (24, "replay_24_with_8_inbound")] {
        let mut owner = initial_owner();
        for id in 0..count {
            let frame = Frame::timer_fired(id).unwrap();
            let record = std::sync::Arc::make_mut(&mut owner.record);
            record.entries += 1;
            record.journal_bytes += frame.bytes().len() as u32;
            owner.journal.push(frame);
        }
        if count > 0 {
            owner.inbound = (count..count + 8)
                .map(|id| ([id as u8; 12], Frame::timer_fired(id).unwrap()))
                .collect();
        }
        let expected = owner.journal.len() + owner.inbound.len();
        let mut run = ExecutionRun::new(owner);
        let guard = alloc_counter::AllocationGuard::start(
            module_path!(),
            "allocations_for_start_and_replay",
            file!(),
            line!(),
            Some(label),
        );
        let start = run
            .start_attempt(ProtocolVersion::V7, TimestampMillis::from_timestamp(1))
            .unwrap();
        let report = guard.finish();
        alloc_counter::emit_report(&report).unwrap();
        assert_eq!(start.frames.len(), expected + 1);
        assert_eq!(start.frames[1].bytes(), run.owned().journal[0].bytes());
    }
}

#[test]
fn allocations_for_idempotent_route_and_text() {
    use crate::execution_id::{IdOrigin, PendingId};
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "allocations_for_idempotent_route_and_text",
        file!(),
        line!(),
        Some("idempotent_route"),
    );
    let PendingId::Known(id) = ExecutionId::derive(
        IdOrigin::Idempotent {
            scope: None,
            service: "FrozenService",
            key: None,
            handler: "echo",
            idempotency_key: "example-key",
        },
        RoutingKey(0),
    ) else {
        panic!("expected a deterministic id")
    };
    let text = id.to_text();
    let report = guard.finish();
    alloc_counter::emit_report(&report).unwrap();
    assert_eq!(ExecutionId::parse_text(&text).unwrap(), id);
}

#[test]
fn call_index_counts_commands_once_across_flush_and_restore() {
    let mut run = run();
    let now = TimestampMillis::from_timestamp(1);
    let apply =
        |run: &mut ExecutionRun, frame| run.apply(RunEvent::Frame(Ok(Some(frame))), now).unwrap();
    let call_index = |run: &mut ExecutionRun| {
        let RunStep::Call { index, .. } = apply(run, captured("call")) else {
            panic!("expected call")
        };
        index
    };
    assert_eq!(call_index(&mut run), 1);
    assert!(matches!(
        apply(&mut run, captured("run-one")),
        RunStep::Continue
    ));
    assert_eq!(call_index(&mut run), 2);
    let plan = run.stop(crate::flush::FlushKind::Commands, now).unwrap();
    assert_eq!(plan.entries.len(), 1);
    assert_eq!(call_index(&mut run), 2);
    assert!(matches!(
        apply(&mut run, captured("run-five")),
        RunStep::Continue
    ));
    assert_eq!(call_index(&mut run), 3);
    run.restore_record((*initial_owner().record).clone());
    assert_eq!(call_index(&mut run), 1);
}

#[test]
fn preparing_parallel_runs_stops_at_the_existing_wave_limit() {
    let mut run = run();
    let now = TimestampMillis::from_timestamp(1);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let command = captured("run-one");
    run.apply(RunEvent::Frame(Ok(Some(command))), now).unwrap();
    let proposal = captured("propose-with-ack");
    let RunStep::Flush(_first) = run.apply(RunEvent::Frame(Ok(Some(proposal))), now).unwrap()
    else {
        panic!("expected a commit in progress")
    };
    let limit = crate::constants::MAX_WAVE_REQUESTS / 2;
    for index in 0..=limit {
        let id = u8::try_from(index + 2).unwrap();
        let command =
            Frame::from_bytes(Bytes::from(vec![4, 17, 0, 0, 0, 0, 0, 2, 88, id])).unwrap();
        assert_eq!(run.prepare_run(&command), index < limit);
    }
    assert!(run.has_prepared_results());
    assert_eq!(run.owned().journal.len(), 1);
}

#[test]
fn collecting_results_leaves_new_commands_and_invalid_proposals_in_order() {
    use crate::wire::MessageKind;
    let mut run = run();
    let now = TimestampMillis::from_timestamp(1);
    run.start_attempt(ProtocolVersion::V7, now).unwrap();
    let apply =
        |run: &mut ExecutionRun, frame| run.apply(RunEvent::Frame(Ok(Some(frame))), now).unwrap();
    for command in ["run-one", "run-five"] {
        assert!(matches!(
            apply(&mut run, captured(command)),
            RunStep::Continue
        ));
    }
    assert!(matches!(
        apply(&mut run, captured("propose-with-ack")),
        RunStep::CollectResults
    ));
    assert!(run.can_collect_results());
    assert!(!run.prepare_run(&captured("propose-with-ack")));
    assert!(!run.prepare_run(&captured("run-one")));
    assert!(!run.prepare_run(&captured("awaiting-on")));
    assert_eq!(run.owned().journal.len(), 1);
    let RunStep::Flush(plan) = run.apply(RunEvent::StreamPending, now).unwrap() else {
        panic!("expected one outstanding result to be persisted")
    };
    assert_eq!(plan.entries.len(), 3);
    assert_eq!(plan.entries[2].header().kind(), MessageKind::RunResult);
    assert!(run.prepare_run(&captured("propose-without-ack")));
    assert!(!run.can_collect_results());
}

#[test]
fn future_leases_leave_durable_hints_and_imminent_timers_also_wake_the_shard() {
    use crate::{
        constants::{EXECUTION_LEASE_MS, SHARD_RESCAN_MS, TIMER_HORIZON_MS},
        execution_id::PendingId,
        execution_port::{ExecutionKey, ExecutionWrite},
        execution_transition::{TimerKind, Transition},
    };
    const {
        assert!(
            2 * SHARD_RESCAN_MS as i64 <= EXECUTION_LEASE_MS
                && EXECUTION_LEASE_MS <= TIMER_HORIZON_MS
        );
    }
    let now = TimestampMillis::from_timestamp(100);
    for (kind, delay, wake) in [
        (TimerKind::OwnerLease, EXECUTION_LEASE_MS, false),
        (TimerKind::Sleep, 2 * SHARD_RESCAN_MS as i64 - 1, true),
        (TimerKind::Backoff, 0, true),
    ] {
        let mut plan =
            Transition::create(NamespaceId(1), PendingId::Versionstamped(RoutingKey(3)), 1);
        plan.put_timer(now + delay, kind, 0, now);
        assert!(matches!(
            plan.writes.as_slice(),
            [
                ExecutionWrite::Put(ExecutionKey::Timer { .. }, _),
                ExecutionWrite::Put(ExecutionKey::WorkHint(..), _),
                ..
            ]
        ));
        assert_eq!(
            plan.writes
                .iter()
                .any(|write| matches!(write, ExecutionWrite::TouchWake(_))),
            wake
        );
    }
}
