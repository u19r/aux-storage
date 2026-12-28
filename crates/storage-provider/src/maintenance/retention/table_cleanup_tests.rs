//! Progress and schedule of one table's cleanup lane.

use std::{num::NonZeroU64, sync::Arc};

use storage_types::{
    BoundTableInfo, StreamRetentionDuration, SystemStreamOffset, SystemStreamPosition,
    SystemStreamScope, TimestampMillis,
};
use stream_provider::{
    SYSTEM_HISTORY_WINDOW_MILLIS, SystemStreamHistory, SystemStreamHistoryBounds,
    SystemStreamLineage, SystemStreamLineageCatalog, TableHistoryObservation,
    TableHistoryObservationPage,
};

use super::{StreamTrimDueMarker, StreamTrimState, table_cleanup::TableCleanupWork};

fn now() -> TimestampMillis {
    TimestampMillis::from_timestamp(40 * 86_400_000)
}

fn table() -> BoundTableInfo {
    let request: storage_types::CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "lane",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
    }))
    .unwrap();
    BoundTableInfo {
        history_id: 1_u32.into(),
        info: Arc::new(request.stored_table_info_at(now()).unwrap()),
        binding: storage_types::TableBinding::default(),
    }
}

fn offset(order: u64) -> SystemStreamOffset {
    SystemStreamOffset::try_new(format!("{order:020}")).unwrap()
}

fn work(
    retired: Option<u64>,
    cleaned: Option<u64>,
    head: u64,
    retention: StreamRetentionDuration,
) -> TableCleanupWork {
    let root = SystemStreamLineage::try_new("root", "root", None, false).unwrap();
    let bounds = vec![SystemStreamHistoryBounds {
        lineage_id: root.lineage_id().clone(),
        initial_sequence: NonZeroU64::MIN,
        next_sequence: NonZeroU64::new(head + 1).unwrap(),
        sealed_after: None,
    }];
    let scope = SystemStreamScope::try_new("retention", 1).unwrap();
    let source = SystemStreamHistory::try_new(
        SystemStreamLineageCatalog::try_new(scope, vec![root]).unwrap(),
        bounds,
    )
    .unwrap();
    let mut frontier = crate::retention_test_support::frontier(1);
    frontier.lineages[0].retired_through = retired.map(offset);
    frontier.lineages[0].cleaned_through = cleaned.map(offset);
    let scope = crate::retention_test_support::scope("lane");
    let state = StreamTrimState {
        scope: scope.clone(),
        policy_version: 1,
        frontier,
        retention,
        next_due_at: Some(now()),
        updated_at: now(),
    };
    let table = Arc::new(table());
    TableCleanupWork::prepare(
        StreamTrimDueMarker::new(now(), scope, 1),
        table,
        state,
        &source,
    )
    .unwrap()
}

fn observe(work: &mut TableCleanupWork, rows: &[(u64, TimestampMillis)]) {
    let entries = rows
        .iter()
        .map(|(order, created_at)| TableHistoryObservation {
            history_id: work.table.history_id,
            position: SystemStreamPosition::try_new("root", "root", format!("{order:020}"))
                .unwrap(),
            created_at: *created_at,
        })
        .collect::<Vec<_>>();
    let page = TableHistoryObservationPage {
        last_position: entries.last().map(|entry| entry.position.clone()),
        entries,
        more: false,
    };
    work.observe_pages(&mut std::iter::once(page), now())
        .unwrap();
}

/// A stream change retires the committed tail, which can lie beyond the head
/// that readers may see. Rows between the two still need cleanup.
#[test]
fn given_a_retired_bound_above_the_head_when_the_lane_is_empty_then_the_pending_cleanup_survives() {
    let mut work = work(
        Some(9),
        Some(2),
        5,
        StreamRetentionDuration::from_hours(24).unwrap(),
    );
    observe(&mut work, &[]);
    let lineage = &work.state.frontier.lineages[0];
    assert_eq!(lineage.retired_through, Some(offset(9)));
    assert_eq!(lineage.cleaned_through, Some(offset(5)));
    let state = work
        .finish(now(), None)
        .unwrap()
        .update
        .unwrap()
        .write
        .state;
    assert!(state.frontier.has_pending_cleanup().unwrap());
    assert_eq!(
        state.next_due_at,
        Some(now() + crate::constants::REGIONAL_HOLD_RECHECK_MILLIS)
    );
}

#[test]
fn given_cleaned_progress_above_the_head_when_the_lane_is_empty_then_no_bound_moves_back() {
    let mut work = work(
        Some(9),
        Some(8),
        5,
        StreamRetentionDuration::from_hours(24).unwrap(),
    );
    observe(&mut work, &[]);
    let lineage = &work.state.frontier.lineages[0];
    assert_eq!(lineage.retired_through, Some(offset(9)));
    assert_eq!(lineage.cleaned_through, Some(offset(8)));
}

/// Deleting a row raises the system stream's floor for every table, so a row
/// inside the system window waits even when its own table retired it.
#[test]
fn given_a_retired_row_inside_the_system_window_when_cleaned_then_it_waits_until_the_window_ends() {
    let edge = now() - SYSTEM_HISTORY_WINDOW_MILLIS;
    for retention in [
        StreamRetentionDuration::from_hours(24).unwrap(),
        StreamRetentionDuration::Forever,
    ] {
        let mut work = work(Some(4), None, 5, retention);
        observe(&mut work, &[(1, edge), (2, edge + 1), (3, edge)]);
        let (deleted, last_lane) = work.select_deletes(10);
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].position.offset(), &offset(1));
        let state = work
            .finish(now(), last_lane)
            .unwrap()
            .update
            .unwrap()
            .write
            .state;
        assert_eq!(state.next_due_at, Some(now() + 1));
    }
}

#[test]
fn given_saved_bounds_when_the_highest_order_is_read_then_retired_and_cleaned_both_count() {
    let mut frontier = crate::retention_test_support::frontier(1);
    assert_eq!(frontier.highest_order().unwrap(), 0);
    frontier.lineages[0].cleaned_through = Some(offset(3));
    assert_eq!(frontier.highest_order().unwrap(), 3);
    frontier.lineages[0].retired_through = Some(offset(7));
    assert_eq!(frontier.highest_order().unwrap(), 7);
}
