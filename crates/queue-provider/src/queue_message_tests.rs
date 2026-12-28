//! The claim selection rule of W2 (decisions D3, D14 to D16).

use std::num::NonZeroU32;

use storage_types::TimestampMillis;

use crate::{QueueDueMark, QueueDueRequest, QueueIncarnation};

fn request(limit: u32, rotation: u32) -> QueueDueRequest<'static> {
    QueueDueRequest {
        queue_name: "test",
        backlogged: false,
        has_message_groups: false,
        incarnation: QueueIncarnation::new(),
        retention: crate::QueueRetentionBounds {
            expired_through: TimestampMillis::from_timestamp(-1_000_000),
            version: 0,
        },
        captured_at: TimestampMillis::from_timestamp(10_000),
        clock_skew_millis: 500,
        limit: NonZeroU32::new(limit).unwrap(),
        window: NonZeroU32::new(8).unwrap(),
        rotation,
        dead_letter_target: None,
    }
}

fn head(at: i64, leased: bool) -> crate::QueueDueHead {
    crate::QueueDueHead {
        fresh: !leased,
        inline_body: None,
        group: None,
        received_at: None,
        message_id: crate::MessageId::default(),
        mark: QueueDueMark {
            due_at: TimestampMillis::from_timestamp(at),
            leased,
        },
        created_at: TimestampMillis::from_timestamp(0),
        retention_version: 0,
    }
}

#[test]
fn claim_skips_guarded_leases_and_reports_the_earliest_effective_wake() {
    let rule = request(2, 0);
    let selection = rule.select(
        vec![
            head(9_900, false),
            head(9_800, true),
            head(9_000, true),
            head(1_000, false),
        ],
        &[],
    );
    assert_eq!(
        selection
            .selected
            .iter()
            .map(|row| row.mark.due_at.timestamp_millis())
            .collect::<Vec<_>>(),
        [1_000, 9_000]
    );
    assert!(!selection.drained);
    let selection = rule.select(
        vec![head(9_800, true), head(9_900, false), head(12_000, false)],
        &[],
    );
    assert_eq!(selection.selected.len(), 1);
    assert!(selection.drained);
    assert_eq!(
        selection.next_due,
        Some(TimestampMillis::from_timestamp(10_300))
    );
    let selection = rule.select(vec![head(11_000, true), head(11_200, false)], &[]);
    assert!(selection.drained && selection.selected.is_empty());
    assert_eq!(
        selection.next_due,
        Some(TimestampMillis::from_timestamp(11_200))
    );
}

#[test]
fn given_queue_request_constants_when_read_then_each_has_its_mode_class_durability_retry_and_work()
{
    use storage_types::{
        AttemptDurability::{Durable, Relaxed},
        AttemptMode, DeadlineClass, NativeWork,
    };

    use crate::constants::{
        CATALOG_POINT_READ, CATALOG_RANGE_READ, CATALOG_WRITE, CLEANUP_PAGE, MESSAGE_CLAIM,
        MESSAGE_PUBLISH, RECEIVE_PROBE, message_request,
    };

    let table = [
        (
            "CATALOG_WRITE",
            CATALOG_WRITE,
            AttemptMode::ReadWrite,
            DeadlineClass::SchemaChange,
            Durable,
            NativeWork::Write,
        ),
        (
            "CATALOG_POINT_READ",
            CATALOG_POINT_READ,
            AttemptMode::ReadOnly,
            DeadlineClass::PointRead,
            Durable,
            NativeWork::PointRead,
        ),
        (
            "CATALOG_RANGE_READ",
            CATALOG_RANGE_READ,
            AttemptMode::ReadOnly,
            DeadlineClass::RangeRead,
            Durable,
            NativeWork::RangeRead,
        ),
        (
            "CLEANUP_PAGE",
            CLEANUP_PAGE,
            AttemptMode::ReadWrite,
            DeadlineClass::BackgroundPage,
            Durable,
            NativeWork::Write,
        ),
        (
            "RECEIVE_PROBE",
            RECEIVE_PROBE,
            AttemptMode::ReadOnly,
            DeadlineClass::LongPollProbe,
            Relaxed,
            NativeWork::PointRead,
        ),
        (
            "MESSAGE_CLAIM",
            MESSAGE_CLAIM,
            AttemptMode::ReadWriteItems,
            DeadlineClass::Write,
            Relaxed,
            NativeWork::Write,
        ),
        (
            "MESSAGE_PUBLISH",
            MESSAGE_PUBLISH,
            AttemptMode::ReadWriteItems,
            DeadlineClass::Write,
            Durable,
            NativeWork::Write,
        ),
        (
            "message_request(1, Durable)",
            message_request(1, Durable),
            AttemptMode::ReadWriteItems,
            DeadlineClass::Write,
            Durable,
            NativeWork::Write,
        ),
        (
            "message_request(2, Relaxed)",
            message_request(2, Relaxed),
            AttemptMode::ReadWriteItems,
            DeadlineClass::Transaction,
            Relaxed,
            NativeWork::Write,
        ),
    ];
    for (name, request, mode, class, durability, work) in table {
        assert_eq!(request.mode, mode, "{name} mode");
        assert_eq!(request.class, class, "{name} class");
        assert_eq!(request.durability, durability, "{name} durability");
        assert_eq!(request.work, work, "{name} work");
        assert_eq!(request.retry.max_attempts(), 5, "{name} max attempts");
    }
}

#[test]
fn live_leases_prefer_quiet_tenants_and_use_remaining_capacity() {
    let request = request(2, 0);
    let slow = crate::MessageGroupId::try_from("slow".to_owned()).unwrap();
    let now = request.captured_at;
    let busy = (Some(slow.clone()), now);
    for (count, classified) in [(29, false), (30, true)] {
        assert_eq!(
            !request
                .noisy_groups(std::iter::repeat_n(busy.clone(), count))
                .is_empty(),
            classified
        );
    }
    // Exactly 10% of processing time is quiet. A single slow lease over the
    // threshold can still dominate consumers even without 30 messages.
    let leases = |age| [(Some(slow.clone()), now - age), (None, now - 900)];
    assert!(request.noisy_groups(leases(100)).is_empty());
    let noisy = request.noisy_groups(leases(101));
    assert_eq!(noisy, std::slice::from_ref(&slow));
    let mut old = head(10, false);
    old.group = Some(slow);
    let rows = request
        .select(vec![old.clone(), old, head(100, false)], &noisy)
        .selected;
    assert_eq!(rows.len(), 2);
    assert!(rows[0].group.is_none() && rows[1].group.is_some());
}
