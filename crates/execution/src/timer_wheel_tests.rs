use bytes::Bytes;
use execution_provider::{
    constants::TIMER_SCAN_LIMIT,
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, RoutingKey},
    execution_store::DueTimer,
    namespace::NamespaceId,
};

use super::timer_wheel::TimerWheel;

fn make_timer(due_ms: u64, index: u32) -> DueTimer {
    DueTimer {
        address: ExecutionAddress {
            namespace: NamespaceId(1),
            id: ExecutionId {
                routing: RoutingKey(0),
                uuid: [0; 16],
            },
        },
        due_ms,
        kind: execution_provider::execution_transition::TimerKind::OwnerLease,
        index,
        generation: 1,
        value: Bytes::from_static(b"initial"),
    }
}

#[test]
fn given_unsorted_timers_when_taking_due_then_deadlines_and_limit_apply() {
    let mut wheel = TimerWheel::default();
    assert_eq!(wheel.next_due_ms(), None);
    wheel.merge(vec![
        make_timer(30, 0),
        make_timer(10, 0),
        make_timer(20, 0),
    ]);
    assert!(wheel.take_due(30, 0).is_empty());
    assert!(wheel.take_due(9, 10).is_empty());
    assert_eq!(wheel.take_due(20, 1)[0].due_ms, 10);
    assert_eq!(wheel.next_due_ms(), Some(20));
    assert_eq!(wheel.take_due(20, 10)[0].due_ms, 20);
    assert_eq!(wheel.next_due_ms(), Some(30));
    assert_eq!(wheel.take_due(30, 10).len(), 1);
    assert_eq!(wheel.next_due_ms(), None);
}

#[test]
fn given_repeated_identity_when_merging_then_latest_payload_replaces_previous() {
    let mut wheel = TimerWheel::default();
    wheel.merge(vec![make_timer(10, 0), make_timer(10, 1)]);
    let mut replacement = make_timer(10, 0);
    replacement.value = Bytes::from_static(b"updated");
    wheel.merge(vec![replacement]);
    let due = wheel.take_due(10, 10);
    assert_eq!(due.len(), 2);
    assert_eq!(due[0].value, Bytes::from_static(b"updated"));
    assert_eq!(due[1].index, 1);
}

#[test]
fn given_excess_timers_when_merging_then_earliest_are_retained_and_omission_is_reported() {
    let mut wheel = TimerWheel::default();
    wheel.merge(
        (0..TIMER_SCAN_LIMIT + 2)
            .rev()
            .map(|index| make_timer(u64::from(index), index))
            .collect(),
    );
    assert_eq!(
        wheel.take_omitted_due_ms(),
        Some(u64::from(TIMER_SCAN_LIMIT))
    );
    assert_eq!(wheel.take_omitted_due_ms(), None);
    let due = wheel.take_due(u64::MAX, usize::MAX);
    assert_eq!(due.len(), TIMER_SCAN_LIMIT as usize);
    assert_eq!(due.first().unwrap().due_ms, 0);
    assert_eq!(due.last().unwrap().due_ms, u64::from(TIMER_SCAN_LIMIT - 1));
}
