//! Immutable accepted audiences and guarded publication positions for SQL
//! stores.

use std::num::NonZeroU32;

use pubsub_provider::{
    AcceptedPublication, Audience, AudienceMember, AudiencePage, AudiencePageRequest, DueRow,
    PublishCandidate, PublishCursor, PublishDueRequest, PublishIntent, PublishPage,
    PublishProgress, RetiredAudience, RetiredAudiencePage, TopicIncarnation, UndecodableRow,
};
use storage_types::{
    Exact, MissExpectation, ReadProtection, StorageError, StorageResult, TimestampMillis,
    storage_serde,
};

use crate::{
    SqlAttempt, SqlLayout, SqlStatement, SqlValue,
    constants::{PUBSUB_CATALOG_READ_BYTES, PUBSUB_DELIVERY_READ_BYTES},
    sql_template::sql_template,
};

pub(crate) async fn initialize_pubsub_publications<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<()> {
    let text = engine.engine().text_type();
    let integer = engine.engine().integer_type();
    let blob = engine.engine().blob_type();
    let suffix = engine.engine().table_suffix();
    for (table, columns) in [
        (
            "sys_pubsub_publish_intents",
            format!(
                "message_id {text} PRIMARY KEY, due_at {integer} NOT NULL, incarnation {blob} NOT \
                 NULL, revision {blob} NOT NULL, after_position {blob} NOT NULL, remaining \
                 {integer} NOT NULL, row_blob {blob} NOT NULL"
            ),
        ),
        (
            "sys_pubsub_audience_members",
            format!(
                "incarnation {blob} NOT NULL, start_position {blob} NOT NULL, until_position \
                 {blob}, row_blob {blob} NOT NULL, PRIMARY KEY(incarnation, start_position)"
            ),
        ),
        (
            "sys_pubsub_retired_audiences",
            format!(
                "incarnation {blob} NOT NULL, start_position {blob} NOT NULL, until_position \
                 {blob}, PRIMARY KEY(incarnation, start_position)"
            ),
        ),
    ] {
        native
            .execute(SqlStatement::new(
                format!(
                    "CREATE TABLE IF NOT EXISTS {} ({columns}){suffix}",
                    engine.relation_name(table)
                ),
                vec![],
            ))
            .await?;
    }
    for sql in [
        sql_template!(
            engine,
            "CREATE INDEX IF NOT EXISTS "["sys_pubsub_publish_due"],
            " ON "["sys_pubsub_publish_intents"],
            "(due_at, message_id)"
        ),
        sql_template!(
            engine,
            "CREATE INDEX IF NOT EXISTS "["sys_pubsub_publish_audience"],
            " ON "["sys_pubsub_publish_intents"],
            "(incarnation, revision, message_id)"
        ),
    ] {
        native.execute(SqlStatement::new(sql, vec![])).await?;
    }
    Ok(())
}

// Fixed-width big-endian bytes retain the full u64 range and index order on all
// engines.
pub(crate) fn position(value: u64) -> SqlValue {
    SqlValue::Blob(value.to_be_bytes().to_vec())
}
pub(crate) fn decode_position(value: SqlValue) -> StorageResult<u64> {
    let SqlValue::Blob(bytes) = value else {
        return Err(StorageError::internal(
            "SQL audience position has invalid type",
        ));
    };
    let bytes = bytes
        .try_into()
        .map_err(|_| StorageError::internal("SQL audience position has invalid width"))?;
    Ok(u64::from_be_bytes(bytes))
}
fn incarnation(value: TopicIncarnation) -> SqlValue {
    SqlValue::Blob(value.as_bytes().to_vec())
}

pub(crate) fn publication_statements(
    engine: impl SqlLayout,
    publication: AcceptedPublication<'_>,
) -> StorageResult<Vec<SqlStatement>> {
    Ok(vec![SqlStatement::new(
        sql_template!(engine,
        "INSERT INTO "["sys_pubsub_publish_intents"],
        " (message_id, due_at, incarnation, revision, after_position, remaining, row_blob) VALUES ("{1}, ", "{2}, ", "{3}, ", "{4}, ", "{5}, ", "{6}, ", "{7}, ") ON CONFLICT DO NOTHING"),
        vec![
            SqlValue::Text(publication.acceptance.message_id.to_string()),
            SqlValue::Integer(publication.acceptance.accepted_at.timestamp_millis()),
            incarnation(publication.audience.incarnation),
            position(publication.audience.revision),
            position(0),
            SqlValue::Integer(i64::from(publication.confirmed)),
            SqlValue::Blob(storage_serde::to_bytes(&publication)?),
        ],
    )])
}

pub(crate) async fn read_due_publish_chunks<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    request: &PublishDueRequest,
) -> StorageResult<PublishPage> {
    let page = native.query(SqlStatement::new(sql_template!(engine,
        "SELECT message_id, due_at, incarnation, revision, after_position, remaining, row_blob FROM "["sys_pubsub_publish_intents"],
        " WHERE due_at <= "{1}, " ORDER BY due_at, message_id LIMIT "{2}),
        vec![SqlValue::Integer(request.now.timestamp_millis()), SqlValue::Integer(i64::from(request.limit.get()))]),
        ReadProtection::Snapshot, PUBSUB_DELIVERY_READ_BYTES).await?;
    let rows = page
        .rows
        .into_iter()
        .map(decode_publish_row)
        .collect::<StorageResult<Vec<_>>>()?;
    Ok(PublishPage {
        more: page.more || rows.len() == request.limit.get() as usize,
        rows,
    })
}

fn decode_publish_row(row: crate::SqlRow) -> StorageResult<DueRow<PublishCandidate>> {
    let [id, due, inc, revision, after, remaining, blob] =
        row.into_columns(|| StorageError::internal("SQL publish row has invalid width"))?;
    let (SqlValue::Text(key), SqlValue::Integer(due_at)) = (id, due) else {
        return Err(StorageError::internal("SQL publish key has invalid types"));
    };
    let decode = || -> StorageResult<PublishCandidate> {
        let (SqlValue::Blob(inc), SqlValue::Integer(remaining), SqlValue::Blob(bytes)) =
            (inc, remaining, blob)
        else {
            return Err(StorageError::internal("SQL publish row has invalid types"));
        };
        let intent: PublishIntent = storage_serde::from_bytes(&bytes)?;
        let audience = Audience {
            incarnation: TopicIncarnation::try_from(inc.as_slice())?,
            revision: decode_position(revision)?,
        };
        let cursor = PublishCursor {
            after: decode_position(after)?,
            remaining: u32::try_from(remaining)
                .map_err(|_| StorageError::internal("SQL publish count has invalid value"))?,
        };
        if intent.acceptance.message_id.as_str() != key || intent.audience != audience {
            return Err(StorageError::internal("SQL publish identity differs"));
        }
        Ok(PublishCandidate {
            intent,
            cursor,
            due_at: TimestampMillis::from_timestamp(due_at),
        })
    };
    Ok(match decode() {
        Ok(row) => DueRow::Decoded(row),
        Err(_) => DueRow::Undecodable(UndecodableRow {
            key,
            due_at: TimestampMillis::from_timestamp(due_at),
            reason: "publish intent or cursor does not decode",
            is_decodable: false,
        }),
    })
}

/// Move the due time of one undecodable intent (review D4). The due read took
/// no lock, so read the row again under one: another node may have repaired
/// or finished it.
pub(crate) async fn move_publish_due<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    row: &UndecodableRow,
    until: TimestampMillis,
) -> StorageResult<()> {
    let id = || SqlValue::Text(row.key.clone());
    let page = native
        .query(
            SqlStatement::new(
                sql_template!(engine,
                    "SELECT message_id, due_at, incarnation, revision, after_position, remaining, row_blob FROM "["sys_pubsub_publish_intents"],
                    " WHERE message_id = "{1}),
                vec![id()],
            ),
            ReadProtection::Conflict,
            PUBSUB_DELIVERY_READ_BYTES,
        )
        .await?;
    let Some(current) = page.rows.into_iter().next() else {
        return Ok(());
    };
    let (due_at, is_decodable) = match decode_publish_row(current)? {
        DueRow::Decoded(current) => (current.due_at, true),
        DueRow::Undecodable(current) => (current.due_at, false),
    };
    if due_at != row.due_at || is_decodable != row.is_decodable {
        return Ok(());
    }
    let sql = sql_template!(engine,
        "UPDATE " ["sys_pubsub_publish_intents"], " SET due_at = " {1},
        " WHERE message_id = " {2},
    );
    expect_insert(
        native
            .execute(SqlStatement::new(
                sql,
                vec![SqlValue::Integer(until.timestamp_millis()), id()],
            ))
            .await?,
    )
}

/// The least due time of an intent, without a lock: the head of the due
/// index (an unleased intent is due at its acceptance, review D2).
pub(crate) async fn read_next_publish_due<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
) -> StorageResult<Option<TimestampMillis>> {
    let page = native
        .query(
            SqlStatement::new(
                sql_template!(
                    engine,
                    "SELECT due_at FROM "["sys_pubsub_publish_intents"],
                    " ORDER BY due_at, message_id LIMIT 1",
                ),
                vec![],
            ),
            ReadProtection::Snapshot,
            PUBSUB_CATALOG_READ_BYTES,
        )
        .await?;
    page.rows
        .into_iter()
        .next()
        .map(|row| match row.into_values().as_slice() {
            [SqlValue::Integer(due)] => Ok(TimestampMillis::from_timestamp(*due)),
            _ => Err(StorageError::internal("SQL publish due has invalid type")),
        })
        .transpose()
}

/// The conditional write consumes exactly the observed cursor; a competing
/// worker aborts this attempt.
pub(crate) async fn finish_publish_chunks<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    progress: Vec<PublishProgress>,
) -> StorageResult<()> {
    let advance = sql_template!(engine,
        "UPDATE "["sys_pubsub_publish_intents"], " SET after_position = "{7}, ", remaining = "{8},
        " WHERE message_id = "{1}, " AND due_at = "{2}, " AND incarnation = "{3}, " AND revision = "{4}, " AND after_position = "{5}, " AND remaining = "{6});
    let finish = sql_template!(engine,
        "DELETE FROM "["sys_pubsub_publish_intents"], " WHERE message_id = "{1}, " AND due_at = "{2}, " AND incarnation = "{3}, " AND revision = "{4}, " AND after_position = "{5}, " AND remaining = "{6});
    let statements = progress
        .into_iter()
        .map(|row| {
            let mut binds = vec![
                SqlValue::Text(row.message_id.to_string()),
                SqlValue::Integer(row.due_at.timestamp_millis()),
                incarnation(row.audience.incarnation),
                position(row.audience.revision),
                position(row.cursor.after),
                SqlValue::Integer(i64::from(row.cursor.remaining)),
            ];
            let sql = if let Some(next) = row.next {
                binds.extend([
                    position(next.after),
                    SqlValue::Integer(i64::from(next.remaining)),
                ]);
                advance.clone()
            } else {
                finish.clone()
            };
            SqlStatement::new(sql, binds)
        })
        .collect();
    for changed in native.execute_batch_exact(statements).await? {
        expect_insert(changed)?;
    }
    Ok(())
}

pub(crate) fn expect_insert(changed: u64) -> StorageResult<()> {
    if changed == 1 {
        Ok(())
    } else {
        Err(StorageError::write_miss(
            "pubsub_publish_identity",
            MissExpectation::Absent,
        ))
    }
}

pub(crate) async fn store_audience_members<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    topic: TopicIncarnation,
    members: Vec<AudienceMember>,
) -> StorageResult<()> {
    let store = sql_template!(engine,
        "INSERT INTO "["sys_pubsub_audience_members"],
        " (incarnation, start_position, until_position, row_blob) VALUES ("{1}, ", "{2}, ", "{3}, ", "{4},
        ") ON CONFLICT (incarnation, start_position) DO UPDATE SET until_position = excluded.until_position, row_blob = excluded.row_blob");
    let retire = retirement_statement(engine);
    let mut statements = Vec::with_capacity(members.len() * 2);
    for member in members {
        let until = member.until.map(position).unwrap_or(SqlValue::Null);
        statements.push(SqlStatement::new(
            store.clone(),
            vec![
                incarnation(topic),
                position(member.start),
                until,
                SqlValue::Blob(storage_serde::to_bytes(&member)?),
            ],
        ));
        if let Some(end) = member.until {
            statements.push(SqlStatement::new(
                retire.clone(),
                vec![incarnation(topic), position(member.start), position(end)],
            ));
        }
    }
    for changed in native.execute_batch_exact(statements).await? {
        expect_insert(changed)?;
    }
    Ok(())
}

fn retirement_statement(engine: impl SqlLayout) -> std::borrow::Cow<'static, str> {
    sql_template!(engine,
        "INSERT INTO "["sys_pubsub_retired_audiences"],
        " (incarnation, start_position, until_position) VALUES ("{1}, ", "{2}, ", "{3},
        ") ON CONFLICT (incarnation, start_position) DO UPDATE SET until_position = excluded.until_position")
}

pub(crate) async fn store_deleted_audience<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    topic: TopicIncarnation,
) -> StorageResult<()> {
    expect_insert(
        native
            .execute(SqlStatement::new(
                retirement_statement(engine),
                vec![incarnation(topic), position(0), SqlValue::Null],
            ))
            .await?,
    )
}

pub(crate) async fn read_publication_members<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    requests: &[AudiencePageRequest],
) -> StorageResult<Exact<Option<AudiencePage>>> {
    let sql = sql_template!(engine,
        "SELECT start_position, until_position, row_blob FROM "["sys_pubsub_audience_members"],
        " WHERE incarnation = "{1}, " AND start_position > "{2}, " AND start_position <= "{3},
        " ORDER BY start_position LIMIT "{4});
    let statements = requests
        .iter()
        .map(|request| {
            (
                SqlStatement::new(
                    sql.clone(),
                    vec![
                        incarnation(request.audience.incarnation),
                        position(request.after),
                        position(request.audience.revision),
                        SqlValue::Integer(i64::from(request.limit.get()) + 1),
                    ],
                ),
                ReadProtection::Snapshot,
            )
        })
        .collect();
    native
        .query_batch_protected_exact(statements, PUBSUB_DELIVERY_READ_BYTES)
        .await?
        .try_zip_map(requests, |request, page| {
            let decode = || -> StorageResult<AudiencePage> {
                let more = page.more || page.rows.len() > request.limit.get() as usize;
                let rows = page
                    .rows
                    .into_iter()
                    .take(request.limit.get() as usize)
                    .map(|row| {
                        let [start, until, blob] = row.into_columns(|| {
                            StorageError::internal("SQL audience row has invalid width")
                        })?;
                        let start = decode_position(start)?;
                        let until = match until {
                            SqlValue::Null => None,
                            value => Some(decode_position(value)?),
                        };
                        let SqlValue::Blob(bytes) = blob else {
                            return Err(StorageError::internal(
                                "SQL audience row has invalid type",
                            ));
                        };
                        let member: AudienceMember = storage_serde::from_bytes(&bytes)?;
                        if member.start != start || member.until != until {
                            return Err(StorageError::internal(
                                "SQL audience row identity differs",
                            ));
                        }
                        Ok(member)
                    })
                    .collect::<StorageResult<Vec<_>>>()?;
                Ok(AudiencePage { rows, more })
            };
            Ok(decode().ok())
        })
}

pub(crate) async fn read_retired_audiences<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    after: Option<Audience>,
    limit: NonZeroU32,
) -> StorageResult<RetiredAudiencePage> {
    let sql = sql_template!(engine,
        "SELECT r.incarnation, r.start_position, CASE WHEN EXISTS (SELECT 1 FROM "["sys_pubsub_publish_intents"],
        " i WHERE i.incarnation = r.incarnation AND i.revision >= r.start_position",
        " AND (r.until_position IS NULL OR i.revision < r.until_position)) THEN 1 ELSE 0 END FROM "["sys_pubsub_retired_audiences"],
        " r WHERE (r.incarnation, r.start_position) > ("{1}, ", "{2},
        ") ORDER BY r.incarnation, r.start_position LIMIT "{3});
    let (after_incarnation, after_revision) = after
        .map(|key| (incarnation(key.incarnation), position(key.revision)))
        .unwrap_or((SqlValue::Blob(vec![]), position(0)));
    let page = native
        .query(
            SqlStatement::new(
                sql,
                vec![
                    after_incarnation,
                    after_revision,
                    SqlValue::Integer(i64::from(limit.get()) + 1),
                ],
            ),
            ReadProtection::Snapshot,
            PUBSUB_CATALOG_READ_BYTES,
        )
        .await?;
    let more = page.more || page.rows.len() > limit.get() as usize;
    let rows = page
        .rows
        .into_iter()
        .take(limit.get() as usize)
        .map(|row| {
            let [inc, start, referenced] = row.into_columns(|| {
                StorageError::internal("SQL retired audience row has invalid width")
            })?;
            let (SqlValue::Blob(inc), SqlValue::Integer(referenced)) = (inc, referenced) else {
                return Err(StorageError::internal(
                    "SQL retired audience row has invalid types",
                ));
            };
            Ok(RetiredAudience {
                key: Audience {
                    incarnation: TopicIncarnation::try_from(inc.as_slice())?,
                    revision: decode_position(start)?,
                },
                referenced: referenced != 0,
            })
        })
        .collect::<StorageResult<Vec<_>>>()?;
    Ok(RetiredAudiencePage { rows, more })
}

pub(crate) async fn delete_audience_members<A: SqlAttempt>(
    native: &mut A,
    engine: impl SqlLayout,
    keys: Vec<Audience>,
) -> StorageResult<()> {
    let members = sql_template!(engine,
        "DELETE FROM "["sys_pubsub_audience_members"], " WHERE incarnation = "{1}, " AND (start_position = "{2}, " OR "{2}, " = "{3}, ")");
    let retirements = sql_template!(engine,
        "DELETE FROM "["sys_pubsub_retired_audiences"], " WHERE incarnation = "{1}, " AND (start_position = "{2}, " OR "{2}, " = "{3}, ")");
    let mut statements = Vec::with_capacity(keys.len() * 2);
    for key in keys {
        let binds = || {
            vec![
                incarnation(key.incarnation),
                position(key.revision),
                position(0),
            ]
        };
        statements.push(SqlStatement::new(members.clone(), binds()));
        statements.push(SqlStatement::new(retirements.clone(), binds()));
    }
    native.execute_batch_exact(statements).await?;
    Ok(())
}
