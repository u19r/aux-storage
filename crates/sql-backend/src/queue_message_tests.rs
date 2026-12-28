use std::num::NonZeroU32;

use queue_provider::{QueueDueRequest, QueueIncarnation, QueueRetentionBounds};
use storage_types::{ReadProtection, TimestampMillis};

use super::queue_message::claim_statement;
use crate::SqlEngine;

#[test]
fn given_postgres_claim_when_hydrating_selected_ids_then_mutable_rows_are_locked_too() {
    let request = QueueDueRequest {
        queue_name: "checkpoint",
        backlogged: false,
        has_message_groups: false,
        incarnation: QueueIncarnation::new(),
        retention: QueueRetentionBounds {
            expired_through: TimestampMillis::from_timestamp(0),
            version: 0,
        },
        captured_at: TimestampMillis::from_timestamp(1000),
        clock_skew_millis: 500,
        limit: NonZeroU32::MIN,
        window: NonZeroU32::MIN,
        rotation: 0,
        dead_letter_target: None,
    };
    for engine in [SqlEngine::Postgres, SqlEngine::Sqlite, SqlEngine::Turso] {
        let (statement, protection) = claim_statement(engine, &request, Vec::new()).unwrap();
        let (sql, _) = statement.into_parts();
        let postgres = engine == SqlEngine::Postgres;
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert_eq!(sql.contains("FOR UPDATE SKIP LOCKED"), postgres, "{sql}");
        assert_eq!(sql.contains("FOR UPDATE OF m"), postgres, "{sql}");
        let expected = if postgres {
            ReadProtection::Snapshot
        } else {
            ReadProtection::Claim
        };
        assert!(protection == expected);
    }
}
