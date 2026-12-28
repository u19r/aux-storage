//! Node-local queue catalog hints (W7-D): lifetime, removal and the entry
//! bound.

use storage_types::TimestampMillis;

use crate::{Queue, QueueCatalogHints, QueueCatalogRecord, QueueId, QueueIncarnation};

fn record(name: &str) -> QueueCatalogRecord {
    QueueCatalogRecord {
        has_message_groups: false,
        queue: Queue {
            queue_name: name.to_owned(),
            ..Default::default()
        },
        completed_count: None,
        id: QueueId::new(),
        incarnation: QueueIncarnation::new(),
        last_purged_at: None,
        retention_version: 0,
    }
}

fn at(millis: i64) -> TimestampMillis {
    TimestampMillis::from_timestamp(millis)
}

#[test]
fn given_row_observed_when_read_within_five_seconds_then_it_is_returned() {
    let hints = QueueCatalogHints::default();
    let observed = record("q");
    hints.observe("q", Some(&observed), at(1_000));
    for (now, fresh) in [(999, false), (1_000, true), (5_999, true), (6_000, false)] {
        assert_eq!(hints.get("q", at(now)).as_deref() == Some(&observed), fresh);
    }
}

#[test]
fn given_absent_row_observed_when_read_then_hint_is_gone() {
    let hints = QueueCatalogHints::default();
    hints.observe("q", Some(&record("q")), at(1_000));
    hints.observe("q", None, at(1_001));
    assert!(hints.get("q", at(1_002)).is_none());

    hints.observe("q", Some(&record("q")), at(1_003));
    assert!(hints.get("q", at(1_004)).is_some());
    hints.forget("q");
    assert!(hints.get("q", at(1_005)).is_none());
}

#[test]
fn inserting_into_a_full_cache_only_evicts_the_least_recently_read_hint() {
    let hints = QueueCatalogHints::default();
    for index in 0..4_096 {
        let name = format!("q{index}");
        hints.observe(&name, Some(&record(&name)), at(1_000));
    }
    assert!(
        hints.get("q0", at(1_001)).is_some(),
        "the map is full, not over"
    );
    hints.observe("new", Some(&record("new")), at(1_001));
    assert!(hints.get("q1", at(1_002)).is_none());
    assert!(hints.get("q0", at(1_002)).is_some());
    assert!(hints.get("q4095", at(1_002)).is_some());
    assert!(hints.get("new", at(1_002)).is_some());
}
