//! One SQL queue message layout for SQLite, Turso, and Postgres.

use std::borrow::Cow;

use queue_provider::{
    MessageGroupId, MessageId, QUEUE_LEASE_SAMPLE, QueueCleanupPage, QueueCleanupRequest,
    QueueDueBatch, QueueDueMark, QueueDueRequest, QueueIncarnation, QueueMessageBody,
    QueueMessageRecord, QueueMessageState,
};
use storage_types::{
    Exact, ReadProtection, StorageError, StorageResult, TimestampMillis, storage_serde,
};

use crate::{
    SqlAttempt, SqlLayout, SqlRow, SqlStatement, SqlValue,
    constants::{
        QUEUE_CLEANUP_READ_BYTES as CLEANUP_READ_BYTES,
        QUEUE_MESSAGE_READ_BYTES as MESSAGE_READ_BYTES,
    },
    queue_catalog::{self, expect_one},
};

macro_rules! queue_lease_sql {
    ($engine:expr, $binds:ident, $receipt:expr, $index:literal; $($prefix:tt)+) => {
        match $receipt {
            Some(handle) => {
                $binds.push(SqlValue::Blob(handle.id.as_bytes().to_vec()));
                crate::sql_template::sql_template!(
                    $engine, $($prefix)+ " AND lease_id = " {$index},
                )
            }
            None => crate::sql_template::sql_template!(
                $engine, $($prefix)+ " AND lease_id IS NULL",
            ),
        }
    };
}

pub(crate) async fn initialize_queue_messages<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {relation_sys_queue_messages} (incarnation {} NOT NULL, \
         message_id {} NOT NULL, due_at {} NOT NULL, lease_id {}, state_blob {} NOT NULL, \
         body_blob {} NOT NULL, created_at {} NOT NULL, retention_version {} NOT NULL, \
         message_group_id {}, current_received_at {}, PRIMARY KEY (incarnation, message_id)){}",
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().integer_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().blob_type(),
        engine.engine().integer_type(),
        engine.engine().integer_type(),
        engine.engine().text_type(),
        engine.engine().integer_type(),
        engine.engine().table_suffix(),
        relation_sys_queue_messages = engine.relation_name("sys_queue_messages"),
    );
    attempt.execute(SqlStatement::new(sql, vec![])).await?;
    Ok(())
}

pub(crate) async fn initialize_message_indexes<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let messages = engine.relation_name("sys_queue_messages");
    for (name, columns, condition) in [
        (
            "sys_queue_unleased_due",
            "incarnation, due_at, message_id",
            "lease_id IS NULL",
        ),
        (
            "sys_queue_leased_due",
            "incarnation, due_at, message_id, message_group_id, current_received_at",
            "lease_id IS NOT NULL",
        ),
        ("sys_queue_due", "incarnation, due_at, message_id", ""),
    ] {
        let predicate = if condition.is_empty() {
            String::new()
        } else {
            format!(" WHERE {condition}")
        };
        native
            .execute(SqlStatement::new(
                format!(
                    "CREATE INDEX IF NOT EXISTS {} ON {messages} ({columns}){predicate}",
                    engine.relation_name(name),
                ),
                vec![],
            ))
            .await?;
    }
    Ok(())
}

/// Ordinary polls read the claim, count and next deadlines in one batch.
/// Grouped polls first sample current leases, then use the shared preference
/// without changing eligibility or protecting the sampled rows.
pub(crate) async fn read_due_messages<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    request: &QueueDueRequest<'_>,
) -> StorageResult<QueueDueBatch> {
    let noisy_groups = if request.has_message_groups {
        let leases = read_active_leases(native, engine, request).await?;
        request.noisy_groups(leases)
    } else {
        Vec::new()
    };
    let (claim, claim_protection) = claim_statement(engine, request, noisy_groups)?;
    let count = crate::sql_template::sql_template!(engine,
        "SELECT COUNT(*) FROM (SELECT 1 FROM " ["sys_queue_messages"],
        " WHERE incarnation = " {1},
        " AND due_at <= " {2},
        " AND (lease_id IS NULL OR due_at <= " {3},
        ") LIMIT " {4},
        ") AS due_rows",
    );
    let incarnation = || SqlValue::Blob(request.incarnation.as_bytes().to_vec());
    let captured_at = || SqlValue::Integer(request.captured_at.timestamp_millis());
    let binds = |limit: u32| {
        vec![
            incarnation(),
            captured_at(),
            SqlValue::Integer(request.leased_due_by().timestamp_millis()),
            SqlValue::Integer(i64::from(limit)),
        ]
    };
    let mut statements = vec![
        (claim, claim_protection),
        (
            SqlStatement::new(count, binds(request.limit.get().saturating_add(1))),
            ReadProtection::Snapshot,
        ),
        (
            due_head_statement(
                engine,
                request.incarnation,
                Some((request.captured_at, request.leased_due_by())),
            ),
            ReadProtection::Snapshot,
        ),
    ];
    if let Some(name) = &request.dead_letter_target {
        statements.push((
            queue_catalog::queue_by_name_statement(engine, name),
            ReadProtection::Shared,
        ));
    }
    let pages = native
        .query_batch_protected_exact(statements, MESSAGE_READ_BYTES)
        .await?;
    let ([claimed, counted, after], dead_letter_target) = match &request.dead_letter_target {
        Some(name) => {
            let [claimed, counted, after, catalog] = pages.into_array::<4>()?;
            (
                [claimed, counted, after],
                queue_catalog::decode_named_page(catalog, name)?,
            )
        }
        None => (pages.into_array::<3>()?, None),
    };
    let claimed_count = claimed.rows.len();
    let mut records = Vec::with_capacity(claimed_count);
    let mut expired = Vec::new();
    for row in claimed.rows {
        let values: [SqlValue; 7] = row
            .into_values()
            .try_into()
            .map_err(|_| StorageError::internal("SQL due row width differs"))?;
        let [incarnation, id, due, receipt, state, body, cutoff] = values;
        let state = decode_state([incarnation, id, due, receipt, state])?;
        let cutoff = match cutoff {
            SqlValue::Null => None,
            SqlValue::Integer(value) => Some(TimestampMillis::from_timestamp(value)),
            _ => {
                return Err(StorageError::internal(
                    "SQL due retention cutoff type differs",
                ));
            }
        };
        if request
            .retention
            .is_expired(state.delivery.created_at, cutoff)
        {
            expired.push(state);
        } else {
            let SqlValue::Blob(bytes) = body else {
                return Err(StorageError::internal("SQL live due row has no body"));
            };
            records.push(QueueMessageRecord {
                state,
                body: storage_serde::from_bytes(&bytes)?,
            });
        }
    }
    let [row] = counted
        .rows
        .try_into()
        .map_err(|_| StorageError::internal("SQL queue due count row is missing"))?;
    let [due_count] =
        row.into_columns(|| StorageError::internal("SQL queue due count row has invalid width"))?;
    let after = after
        .rows
        .into_iter()
        .map(decode_mark)
        .collect::<StorageResult<Vec<_>>>()?;
    let (drained, next_due) = request.head_outcome(claimed_count, count_value(due_count)?, &after);
    Ok(QueueDueBatch {
        records,
        expired,
        drained,
        next_due,
        dead_letter_target,
    })
}

/// The partial lease index bounds both the number and width of sampled rows.
/// Expired receipts never contribute, even if cleanup has not touched the row.
async fn read_active_leases<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    request: &QueueDueRequest<'_>,
) -> StorageResult<Vec<(Option<MessageGroupId>, TimestampMillis)>> {
    let source = index_relation(engine, "sys_queue_leased_due");
    let sql = format!(
        "SELECT message_group_id, current_received_at FROM {source} WHERE incarnation = {} AND \
         lease_id IS NOT NULL AND due_at > {} ORDER BY due_at, message_id LIMIT \
         {QUEUE_LEASE_SAMPLE}",
        engine.engine().placeholder(1),
        engine.engine().placeholder(2),
    );
    let page = native
        .query(
            SqlStatement::new(
                sql,
                vec![
                    SqlValue::Blob(request.incarnation.as_bytes().to_vec()),
                    SqlValue::Integer(request.captured_at.timestamp_millis()),
                ],
            ),
            ReadProtection::Snapshot,
            MESSAGE_READ_BYTES,
        )
        .await?;
    page.rows
        .into_iter()
        .map(|row| {
            let [group, received] = row
                .into_columns(|| StorageError::internal("SQL queue lease row has invalid width"))?;
            let group = match group {
                SqlValue::Null => None,
                SqlValue::Text(group) => Some(
                    MessageGroupId::try_from(group)
                        .map_err(|_| StorageError::internal("SQL queue lease group is invalid"))?,
                ),
                _ => return Err(StorageError::internal("SQL queue lease group type differs")),
            };
            let SqlValue::Integer(received) = received else {
                return Err(StorageError::internal(
                    "SQL active queue lease has no receive time",
                ));
            };
            Ok((group, TimestampMillis::from_timestamp(received)))
        })
        .collect()
}

pub(crate) fn claim_statement(
    engine: impl SqlLayout,
    request: &QueueDueRequest<'_>,
    noisy_groups: Vec<MessageGroupId>,
) -> StorageResult<(SqlStatement, ReadProtection)> {
    let mut binds = vec![
        SqlValue::Blob(request.incarnation.as_bytes().to_vec()),
        SqlValue::Integer(request.captured_at.timestamp_millis()),
        SqlValue::Integer(request.leased_due_by().timestamp_millis()),
        SqlValue::Integer(i64::from(request.limit.get())),
        SqlValue::Integer(request.retention.expired_through.timestamp_millis()),
        SqlValue::Integer(
            i64::try_from(request.retention.version)
                .map_err(|_| StorageError::internal("queue retention version is out of range"))?,
        ),
    ];
    let preference = if noisy_groups.is_empty() {
        String::new()
    } else {
        let slots = noisy_groups
            .into_iter()
            .map(|group| {
                binds.push(SqlValue::Text(group.into()));
                engine.engine().placeholder(binds.len())
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("CASE WHEN message_group_id IN ({slots}) THEN 1 ELSE 0 END, ")
    };
    let [identity, now, leased, limit, expired, version] =
        [1, 2, 3, 4, 5, 6].map(|slot| engine.engine().placeholder(slot));
    let messages = engine.relation_name("sys_queue_messages");
    let retention = engine.relation_name("sys_queue_retention");
    let (locking, hydration_lock, protection) = match engine.engine() {
        crate::SqlEngine::Postgres => (
            " FOR UPDATE SKIP LOCKED",
            " FOR UPDATE OF m",
            ReadProtection::Snapshot,
        ),
        crate::SqlEngine::Sqlite | crate::SqlEngine::Turso => ("", "", ReadProtection::Claim),
    };
    // Sort only identities, then hydrate at most the requested rows. Postgres
    // locks inside that bounded selection so locked rows do not consume LIMIT.
    // Use membership rather than a derived-table join: Turso 0.8.4 returns only
    // one candidate for the joined form of this query, even with a larger
    // LIMIT. READ COMMITTED can lock a newer row in the ID selection while m
    // still sees its earlier state. Lock m too so a committed checkpoint is
    // refreshed before the claim copies it into the new lease.
    let sql = format!(
        "SELECT incarnation, message_id, due_at, lease_id, state_blob, CASE WHEN created_at > \
         {expired} AND (retention_cutoff IS NULL OR created_at > retention_cutoff) THEN body_blob \
         ELSE NULL END, retention_cutoff FROM (SELECT m.*, CASE WHEN retention_version < \
         {version} THEN (SELECT expired_through FROM {retention} AS r WHERE r.incarnation = \
         m.incarnation AND r.version > m.retention_version ORDER BY r.version LIMIT 1) ELSE NULL \
         END AS retention_cutoff FROM {messages} AS m WHERE m.incarnation = {identity} AND \
         m.message_id IN (SELECT message_id FROM {messages} WHERE incarnation = {identity} AND \
         due_at <= {now} AND (lease_id IS NULL OR due_at <= {leased}) ORDER BY \
         {preference}due_at, message_id LIMIT {limit}{locking}){hydration_lock}) AS candidates \
         ORDER BY {preference}due_at, message_id"
    );
    Ok((SqlStatement::new(sql, binds), protection))
}

pub(crate) async fn read_due_head<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
) -> StorageResult<Vec<QueueDueMark>> {
    let page = native
        .query(
            due_head_statement(engine, incarnation, None),
            ReadProtection::Snapshot,
            MESSAGE_READ_BYTES,
        )
        .await?;
    page.rows.into_iter().map(decode_mark).collect()
}

pub(crate) fn decode_mark(row: SqlRow) -> StorageResult<QueueDueMark> {
    let [due, receipt] =
        row.into_columns(|| StorageError::internal("SQL queue due mark has invalid width"))?;
    let SqlValue::Integer(due) = due else {
        return Err(StorageError::internal(
            "SQL queue due time has invalid type",
        ));
    };
    let leased = match receipt {
        SqlValue::Integer(0) => false,
        SqlValue::Integer(1) => true,
        _ => {
            return Err(StorageError::internal(
                "SQL queue lease flag has invalid type",
            ));
        }
    };
    Ok(QueueDueMark {
        due_at: TimestampMillis::from_timestamp(due),
        leased,
    })
}

fn state_by_id_sql(engine: impl SqlLayout) -> Cow<'static, str> {
    crate::sql_template::sql_template!(engine,
        "SELECT incarnation, message_id, due_at, lease_id, state_blob FROM "
            ["sys_queue_messages"],
        " WHERE incarnation = " {1},
        " AND message_id = " {2},
    )
}

fn record_by_id_sql(engine: impl SqlLayout) -> Cow<'static, str> {
    crate::sql_template::sql_template!(engine,
        "SELECT incarnation, message_id, due_at, lease_id, state_blob, body_blob FROM "
            ["sys_queue_messages"],
        " WHERE incarnation = " {1},
        " AND message_id = " {2},
    )
}

pub(crate) async fn read_messages_by_id<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    ids: Vec<MessageId>,
) -> StorageResult<storage_types::Exact<Option<QueueMessageRecord>>> {
    read_rows_by_id(
        native,
        record_by_id_sql(engine),
        ids.iter().map(|id| (incarnation, *id)),
        ReadProtection::Conflict,
        decode_record_row,
        QueueMessageRecord::identity,
    )
    .await
}

pub(crate) async fn read_message_states_by_id<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    ids: Vec<MessageId>,
) -> StorageResult<storage_types::Exact<Option<QueueMessageState>>> {
    read_rows_by_id(
        native,
        state_by_id_sql(engine),
        ids.iter().map(|id| (incarnation, *id)),
        ReadProtection::Conflict,
        decode_state_row,
        |state: &QueueMessageState| (state.incarnation, state.message_id),
    )
    .await
}

pub(crate) async fn read_cleanup_states<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    addresses: Vec<queue_provider::QueueCleanupCursor>,
    protection: ReadProtection,
) -> StorageResult<Exact<Option<QueueMessageState>>> {
    read_rows_by_id(
        native,
        state_by_id_sql(engine),
        addresses
            .iter()
            .map(|address| (address.incarnation, address.message_id)),
        protection,
        decode_state_row,
        QueueMessageState::identity,
    )
    .await
}

/// One protected point statement per id, one batch, input order.
async fn read_rows_by_id<A: SqlAttempt, T>(
    native: &mut A,
    sql: Cow<'static, str>,
    addresses: impl ExactSizeIterator<Item = (QueueIncarnation, MessageId)> + Clone + Send,
    protection: ReadProtection,
    decode: fn(SqlRow) -> StorageResult<T>,
    identity: fn(&T) -> (QueueIncarnation, MessageId),
) -> StorageResult<storage_types::Exact<Option<T>>> {
    if addresses.len() == 0 {
        return Ok(Exact::empty());
    }
    let statements = addresses
        .clone()
        .map(|(incarnation, id)| {
            SqlStatement::new(
                sql.clone(),
                vec![
                    SqlValue::Blob(incarnation.as_bytes().to_vec()),
                    SqlValue::Blob(id.as_bytes().to_vec()),
                ],
            )
        })
        .collect();
    let pages = native
        .query_batch_exact(statements, protection, MESSAGE_READ_BYTES)
        .await?;
    pages.try_zip_map(addresses, |address, page| {
        let row = page
            .optional_row("SQL queue message lookup is not unique")?
            .map(decode)
            .transpose()?;
        if row.as_ref().is_some_and(|row| identity(row) != address) {
            return Err(StorageError::internal(
                "SQL queue message lookup identity differs",
            ));
        }
        Ok(row)
    })
}

/// One `INSERT` per record, each expected to change exactly one row.
pub(crate) fn insert_statements(
    engine: impl SqlLayout,
    records: Vec<QueueMessageRecord>,
) -> StorageResult<Vec<SqlStatement>> {
    let sql = crate::sql_template::sql_template!(engine,
        "INSERT INTO " ["sys_queue_messages"],
        " (incarnation, message_id, due_at, lease_id, state_blob, body_blob, created_at, retention_version, message_group_id, current_received_at) VALUES ("
            {1},
        ", " {2},
        ", " {3},
        ", " {4},
        ", " {5},
        ", " {6},
        ", " {7},
        ", " {8},
        ", " {9},
        ", " {10},
        ") ON CONFLICT DO NOTHING",
    );
    records
        .into_iter()
        .map(|record| {
            let QueueMessageRecord { state, body } = record;
            Ok(SqlStatement::new(
                sql.clone(),
                vec![
                    SqlValue::Blob(state.incarnation.as_bytes().to_vec()),
                    SqlValue::Blob(state.message_id.as_bytes().to_vec()),
                    SqlValue::Integer(state.delivery.visible_at.timestamp_millis()),
                    lease_value(&state),
                    SqlValue::Blob(storage_serde::to_bytes(&state.delivery)?),
                    SqlValue::Blob(storage_serde::to_bytes(&body)?),
                    SqlValue::Integer(state.delivery.created_at.timestamp_millis()),
                    SqlValue::Integer(i64::try_from(state.delivery.retention_version).map_err(
                        |_| StorageError::internal("queue retention version is out of range"),
                    )?),
                    message_group_value(&state),
                    current_received_value(&state),
                ],
            ))
        })
        .collect()
}

pub(crate) async fn insert_messages<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    records: Vec<QueueMessageRecord>,
) -> StorageResult<()> {
    if records.is_empty() {
        return Ok(());
    }
    let statements = insert_statements(engine, records)?;
    expect_each(
        native.execute_batch_exact(statements).await?,
        "SQL queue message already exists",
    )
}

/// `(new, previous)`: the update matches the previous due time and receipt
/// (the state read in this attempt) and never writes the body.
pub(crate) fn state_write_statements(
    engine: impl SqlLayout,
    changes: Vec<(QueueMessageState, QueueMessageState)>,
) -> StorageResult<Vec<SqlStatement>> {
    changes
        .into_iter()
        .map(|(state, previous)| {
            let mut binds = vec![
                SqlValue::Integer(state.delivery.visible_at.timestamp_millis()),
                lease_value(&state),
                SqlValue::Blob(storage_serde::to_bytes(&state.delivery)?),
                SqlValue::Blob(state.incarnation.as_bytes().to_vec()),
                SqlValue::Blob(state.message_id.as_bytes().to_vec()),
                SqlValue::Integer(previous.delivery.visible_at.timestamp_millis()),
                current_received_value(&state),
            ];
            let sql = queue_lease_sql!(engine, binds, previous.delivery.lease, 8;
                "UPDATE " ["sys_queue_messages"],
                " SET due_at = " {1},
                ", lease_id = " {2},
                ", state_blob = " {3},
                ", current_received_at = " {7},
                " WHERE incarnation = " {4},
                " AND message_id = " {5},
                " AND due_at = " {6},
            );
            Ok(SqlStatement::new(sql, binds))
        })
        .collect()
}

pub(crate) async fn write_message_states<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    changes: Vec<(QueueMessageState, QueueMessageState)>,
) -> StorageResult<()> {
    if changes.is_empty() {
        return Ok(());
    }
    let statements = state_write_statements(engine, changes)?;
    expect_each(
        native.execute_batch_exact(statements).await?,
        "SQL queue message changed during write",
    )
}

/// One `DELETE` per state, each expected to change exactly one row.
pub(crate) fn delete_statements(
    engine: impl SqlLayout,
    states: Vec<QueueMessageState>,
) -> Vec<SqlStatement> {
    states
        .into_iter()
        .map(|state| {
            let mut binds = vec![
                SqlValue::Blob(state.incarnation.as_bytes().to_vec()),
                SqlValue::Blob(state.message_id.as_bytes().to_vec()),
            ];
            let sql = queue_lease_sql!(engine, binds, state.delivery.lease, 3;
                "DELETE FROM " ["sys_queue_messages"],
                " WHERE incarnation = " {1},
                " AND message_id = " {2},
            );
            SqlStatement::new(sql, binds)
        })
        .collect()
}

pub(crate) async fn delete_messages<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    states: Vec<QueueMessageState>,
) -> StorageResult<()> {
    if states.is_empty() {
        return Ok(());
    }
    let statements = delete_statements(engine, states);
    expect_each(
        native.execute_batch_exact(statements).await?,
        "SQL queue message changed during delete",
    )
}

fn expect_each(changed: Exact<u64>, message: &'static str) -> StorageResult<()> {
    for count in changed {
        expect_one(count, message)?;
    }
    Ok(())
}

/// Two bounded regions in one statement (decision D6): each stops after
/// `scan_limit` index entries. The statement groups the rows by their
/// physical facts; the provider's bucket rule gives the facts their meaning.
pub(crate) async fn read_queue_count_records<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    captured_at: TimestampMillis,
    scan_limit: queue_provider::QueueCountLimits,
) -> StorageResult<Vec<queue_provider::QueueMessageCountRecord>> {
    // Four fixed-width integers per selected row; receipt strings and bodies
    // are excluded. The explicit entry bound also bounds returned bytes.
    let max_bytes = std::num::NonZeroUsize::new(
        (scan_limit.due.get() as usize)
            .saturating_add(scan_limit.later.get() as usize)
            .saturating_mul(32),
    )
    .ok_or_else(|| StorageError::internal("queue count byte bound is zero"))?;
    let page = native
        .query(
            count_records_statement(engine, incarnation, captured_at, scan_limit),
            ReadProtection::Snapshot,
            max_bytes,
        )
        .await?;
    page.rows
        .into_iter()
        .map(|row| {
            let values: [SqlValue; 4] = row
                .into_values()
                .try_into()
                .map_err(|_| StorageError::internal("SQL queue count row width differs"))?;
            let [
                SqlValue::Integer(due),
                SqlValue::Integer(leased),
                SqlValue::Integer(created_at),
                SqlValue::Integer(version),
            ] = values
            else {
                return Err(StorageError::internal("SQL queue count row types differ"));
            };
            Ok(queue_provider::QueueMessageCountRecord {
                due: due <= captured_at.timestamp_millis(),
                leased: leased == 1,
                created_at: TimestampMillis::from_timestamp(created_at),
                retention_version: u64::try_from(version)
                    .map_err(|_| StorageError::internal("SQL queue count version is negative"))?,
            })
        })
        .collect()
}

pub(crate) async fn read_message_cleanup_page<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    request: &QueueCleanupRequest,
    protection: ReadProtection,
) -> StorageResult<QueueCleanupPage> {
    let limit = SqlValue::Integer(i64::from(request.limit.get()) + 1);
    let (sql, binds) = match request.exclusive_start {
        Some(cursor) => (
            crate::sql_template::sql_template!(engine,
                "SELECT incarnation, message_id, due_at, lease_id, state_blob FROM "
                    ["sys_queue_messages"],
                " WHERE (incarnation, message_id) > (" {1}, ", " {2},
                ") ORDER BY incarnation, message_id LIMIT " {3},
            ),
            vec![
                SqlValue::Blob(cursor.incarnation.as_bytes().to_vec()),
                SqlValue::Blob(cursor.message_id.as_bytes().to_vec()),
                limit,
            ],
        ),
        None => (
            crate::sql_template::sql_template!(engine,
                "SELECT incarnation, message_id, due_at, lease_id, state_blob FROM "
                    ["sys_queue_messages"],
                " ORDER BY incarnation, message_id LIMIT " {1},
            ),
            vec![limit],
        ),
    };
    let page = native
        .query(
            SqlStatement::new(sql, binds),
            protection,
            CLEANUP_READ_BYTES,
        )
        .await?;
    Ok(QueueCleanupPage {
        rows: page
            .rows
            .into_iter()
            .map(decode_state_row)
            .collect::<StorageResult<Vec<_>>>()?,
        more: page.more,
    })
}

pub(crate) fn decode_record_row(row: SqlRow) -> StorageResult<QueueMessageRecord> {
    let [incarnation, id, due, receipt, state, body] =
        row.into_columns(|| StorageError::internal("SQL queue message row has invalid width"))?;
    let state = decode_state([incarnation, id, due, receipt, state])?;
    let SqlValue::Blob(body) = body else {
        return Err(StorageError::internal(
            "SQL queue message body has invalid type",
        ));
    };
    let body: QueueMessageBody = storage_serde::from_bytes(&body)?;
    Ok(QueueMessageRecord { state, body })
}

pub(crate) fn decode_state_row(row: SqlRow) -> StorageResult<QueueMessageState> {
    let fields =
        row.into_columns(|| StorageError::internal("SQL queue state row has invalid width"))?;
    decode_state(fields)
}

fn decode_state(
    [incarnation, id, due, receipt, bytes]: [SqlValue; 5],
) -> StorageResult<QueueMessageState> {
    let (
        SqlValue::Blob(incarnation),
        SqlValue::Blob(id),
        SqlValue::Integer(due),
        SqlValue::Blob(bytes),
    ) = (incarnation, id, due, bytes)
    else {
        return Err(StorageError::internal(
            "SQL queue message row has invalid types",
        ));
    };
    let id = id
        .try_into()
        .map_err(|_| StorageError::internal("SQL queue message ID has invalid length"))?;
    let state = QueueMessageState::decode(
        QueueIncarnation::try_from(incarnation.as_slice())?,
        MessageId::from_bytes(id),
        &bytes,
    )?;
    let receipt = match receipt {
        SqlValue::Null => None,
        SqlValue::Blob(value) => Some(value),
        _ => {
            return Err(StorageError::internal(
                "SQL queue message receipt has invalid type",
            ));
        }
    };
    if state.delivery.visible_at.timestamp_millis() != due
        || state
            .delivery
            .lease
            .as_ref()
            .map(|lease| lease.id.as_bytes().as_slice())
            != receipt.as_deref()
    {
        return Err(StorageError::internal("SQL queue message identity differs"));
    }
    Ok(state)
}

fn lease_value(state: &QueueMessageState) -> SqlValue {
    state.delivery.lease.map_or(SqlValue::Null, |lease| {
        SqlValue::Blob(lease.id.as_bytes().to_vec())
    })
}

fn count_value(value: SqlValue) -> StorageResult<u64> {
    let SqlValue::Integer(value) = value else {
        return Err(StorageError::internal("SQL queue count has invalid type"));
    };
    u64::try_from(value).map_err(|_| StorageError::internal("SQL queue count is negative"))
}

fn message_group_value(state: &QueueMessageState) -> SqlValue {
    state
        .delivery
        .message_group_id
        .as_ref()
        .map_or(SqlValue::Null, |group| SqlValue::Text(group.to_string()))
}

fn current_received_value(state: &QueueMessageState) -> SqlValue {
    state.delivery.lease.map_or(SqlValue::Null, |lease| {
        SqlValue::Integer(lease.received_at.timestamp_millis())
    })
}

fn index_relation(engine: impl SqlLayout, index: &str) -> String {
    let relation = engine.relation_name("sys_queue_messages");
    if engine.engine() == crate::SqlEngine::Postgres {
        relation.into_owned()
    } else {
        format!("{relation} INDEXED BY {}", engine.relation_name(index))
    }
}

// Each partial index contains exactly one lease class, even during group
// activation.
fn due_ranges(engine: impl SqlLayout) -> [(String, &'static str); 2] {
    ["sys_queue_unleased_due", "sys_queue_leased_due"].map(|index| {
        let relation = index_relation(engine, index);
        let predicate = if index == "sys_queue_unleased_due" {
            "lease_id IS NULL"
        } else {
            "lease_id IS NOT NULL"
        };
        (relation, predicate)
    })
}

pub(crate) fn due_head_statement(
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    after: Option<(TimestampMillis, TimestampMillis)>,
) -> SqlStatement {
    let identity = engine.engine().placeholder(1);
    let mut binds = vec![SqlValue::Blob(incarnation.as_bytes().to_vec())];
    let mut ranges = Vec::new();
    for (leased, (source, predicate)) in due_ranges(engine).into_iter().enumerate() {
        let cutoff = if let Some((fresh, held)) = after {
            let at = if leased == 0 { fresh } else { held };
            binds.push(SqlValue::Integer(at.timestamp_millis()));
            format!(" AND due_at > {}", engine.engine().placeholder(binds.len()))
        } else {
            String::new()
        };
        ranges.push(format!(
            "SELECT due_at, {leased} FROM (SELECT due_at FROM {source} WHERE incarnation =              {identity} AND {predicate}{cutoff} ORDER BY due_at, message_id LIMIT 1) AS head_{leased}"
        ));
    }
    SqlStatement::new(ranges.join(" UNION ALL "), binds)
}

pub(crate) fn count_records_statement(
    engine: impl SqlLayout,
    incarnation: QueueIncarnation,
    captured_at: TimestampMillis,
    scan_limit: queue_provider::QueueCountLimits,
) -> SqlStatement {
    let identity = engine.engine().placeholder(1);
    let now = engine.engine().placeholder(2);
    let ranges = due_ranges(engine);
    let region = |bound: &str, slot| {
        let limit = engine.engine().placeholder(slot);
        let rows = ranges
            .iter()
            .enumerate()
            .map(|(leased, (source, predicate))| {
                format!(
                    "SELECT due_at, {leased} AS leased, created_at, retention_version FROM \
                     {source}              WHERE incarnation = {identity} AND {predicate} AND \
                     due_at {bound} {now}"
                )
            })
            .collect::<Vec<_>>();
        format!("{} LIMIT {limit}", rows.join(" UNION ALL "))
    };
    let sql = format!(
        "SELECT * FROM ({}) AS due_region UNION ALL SELECT * FROM ({}) AS later_region",
        region("<=", 3),
        region(">", 4)
    );
    SqlStatement::new(
        sql,
        vec![
            SqlValue::Blob(incarnation.as_bytes().to_vec()),
            SqlValue::Integer(captured_at.timestamp_millis()),
            SqlValue::Integer(i64::from(scan_limit.due.get())),
            SqlValue::Integer(i64::from(scan_limit.later.get())),
        ],
    )
}
