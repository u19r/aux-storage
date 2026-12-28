pub(super) const fn expiration_progress_revision() -> &'static str {
    "SELECT revision FROM sys_maintenance_task WHERE kind = ?1"
}

/// Waits until every transaction that holds an ID now has ended. Each loop
/// condition takes a fresh READ COMMITTED snapshot.
#[cfg(feature = "postgres")]
pub(super) const fn stream_frontier_barrier() -> &'static str {
    "DO $$ DECLARE target xid8 := pg_snapshot_xmax(pg_current_snapshot()); deadline timestamptz := \
     clock_timestamp() + interval '30 seconds'; BEGIN WHILE \
     pg_snapshot_xmin(pg_current_snapshot()) < target LOOP IF clock_timestamp() > deadline THEN \
     RAISE EXCEPTION 'a transaction older than % is still open after 30 s', target; END IF; \
     PERFORM pg_sleep(0.01); END LOOP; END $$"
}
