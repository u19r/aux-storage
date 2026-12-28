//! Accepted audience versions and publication positions for both KV drivers.

use std::num::NonZeroU32;

use pubsub_provider::{
    AcceptedPublication, Audience, AudienceMember, AudiencePage, AudiencePageRequest, DueRow,
    PublishCandidate, PublishCursor, PublishDueRequest, PublishIntent, PublishPage,
    PublishProgress, RetiredAudience, RetiredAudiencePage, TopicIncarnation, UndecodableRow,
};
use storage_types::{
    Exact, ReadProtection, StorageError, StorageResult, TimestampMillis, storage_serde,
};

pub(crate) use crate::pubsub_publication_key_layout::intent_key;
pub use crate::pubsub_publication_key_layout::{due_key, member_key, reference_key};
use crate::{
    KvAttempt, KvMutation, KvRange,
    constants::{
        CATALOG_BYTES, PUBSUB_AUDIENCE_MEMBER_PREFIX, PUBSUB_AUDIENCE_RETIRED_PREFIX,
        PUBSUB_PUBLISH_DUE_PREFIX, PUBSUB_PUBLISH_INTENT_PREFIX, PUBSUB_PUBLISH_REFERENCE_PREFIX,
    },
    pubsub_publication_key_layout::{
        audience_key, decode_audience_key, decode_due_time, due_time_prefix,
    },
    range::prefix_upper_bound,
};

pub(crate) fn stage_publication<A: KvAttempt>(
    native: &mut A,
    publication: AcceptedPublication<'_>,
) -> StorageResult<()> {
    let message_id = &publication.acceptance.message_id;
    let mutations = vec![
        KvMutation::PutUnchunked {
            key: due_key(message_id, publication.acceptance.accepted_at),
            value: storage_serde::to_bytes(&publication.cursor())?,
        },
        KvMutation::insert(
            intent_key(message_id),
            storage_serde::to_bytes(&publication)?,
        ),
        KvMutation::PutUnchunked {
            key: reference_key(publication.audience, message_id),
            value: Vec::new(),
        },
    ];
    native.stage(mutations)
}

/// Read the due window and immutable messages at the
/// same version. Only consumed positions need a read conflict at commit.
pub(crate) async fn read_due_publish_chunks<A: KvAttempt>(
    native: &mut A,
    request: &PublishDueRequest,
) -> StorageResult<PublishPage> {
    let due_prefix = due_time_prefix(request.now.timestamp_millis());
    let end = prefix_upper_bound(&due_prefix)
        .ok_or_else(|| StorageError::internal("KV publish due bound is invalid"))?;
    let page = native
        .scan(
            KvRange::forward(
                PUBSUB_PUBLISH_DUE_PREFIX.to_vec(),
                end,
                request.window,
                CATALOG_BYTES,
            ),
            ReadProtection::Snapshot,
        )
        .await?;
    let mut rows = Vec::new();
    let mut chosen = Vec::new();
    let mut keys = Vec::new();
    for entry in &page.entries[request.slot.positions(page.entries.len())] {
        let suffix = entry
            .key
            .strip_prefix(PUBSUB_PUBLISH_DUE_PREFIX)
            .ok_or_else(|| StorageError::internal("KV publish due key has another prefix"))?;
        let id = suffix
            .get(8..)
            .and_then(|id| std::str::from_utf8(id).ok())
            .ok_or_else(|| StorageError::internal("KV publish message ID is invalid"))?
            .to_owned();
        let due_at = decode_due_time(&entry.key, PUBSUB_PUBLISH_DUE_PREFIX)?;
        let Ok(cursor) = storage_serde::from_bytes::<PublishCursor>(&entry.value) else {
            rows.push(DueRow::Undecodable(UndecodableRow {
                key: id,
                due_at,
                reason: "publish due locator does not decode",
                is_decodable: false,
            }));
            continue;
        };
        keys.push([PUBSUB_PUBLISH_INTENT_PREFIX, id.as_bytes()].concat());
        chosen.push((id, due_at, cursor));
    }
    let values = native
        .get_batch_exact(keys, ReadProtection::Snapshot)
        .await?;
    let mut values = values.into_iter();
    for (id, due_at, cursor) in chosen {
        let bytes = values.next().flatten();
        let undecodable = |reason| {
            DueRow::Undecodable(UndecodableRow {
                key: id.clone(),
                due_at,
                reason,
                is_decodable: false,
            })
        };
        let Some(bytes) = bytes else {
            rows.push(undecodable("publish intent is missing"));
            continue;
        };
        let intent = match storage_serde::from_bytes::<PublishIntent>(&bytes) {
            Ok(intent) if intent.acceptance.message_id.as_str() == id => intent,
            _ => {
                rows.push(undecodable("publish intent does not decode"));
                continue;
            }
        };
        rows.push(DueRow::Decoded(PublishCandidate {
            intent,
            cursor,
            due_at,
        }));
    }
    Ok(PublishPage {
        more: page.more || rows.len() < page.entries.len(),
        rows,
    })
}

/// Move the due entry of one undecodable intent (review D4).
pub(crate) async fn move_publish_due<A: KvAttempt>(
    native: &mut A,
    row: &UndecodableRow,
    until: TimestampMillis,
) -> StorageResult<()> {
    let id = row.key.as_bytes();
    let previous_key = [due_time_prefix(row.due_at.timestamp_millis()), id.to_vec()].concat();
    let Some(value) = native.get(&previous_key, ReadProtection::Conflict).await? else {
        return Ok(());
    };
    native.stage(vec![
        KvMutation::Delete { key: previous_key },
        KvMutation::Put {
            key: [due_time_prefix(until.timestamp_millis()), id.to_vec()].concat(),
            value,
        },
    ])
}

/// The least due time of an intent, read at `Snapshot` with a limit of one.
pub(crate) async fn read_next_publish_due<A: KvAttempt>(
    native: &mut A,
) -> StorageResult<Option<TimestampMillis>> {
    let end = prefix_upper_bound(PUBSUB_PUBLISH_DUE_PREFIX)
        .ok_or_else(|| StorageError::internal("KV publish due bound is invalid"))?;
    let page = native
        .scan(
            KvRange::forward(
                PUBSUB_PUBLISH_DUE_PREFIX.to_vec(),
                end,
                NonZeroU32::MIN,
                CATALOG_BYTES,
            ),
            ReadProtection::Snapshot,
        )
        .await?;
    page.entries
        .first()
        .map(|entry| decode_due_time(&entry.key, PUBSUB_PUBLISH_DUE_PREFIX))
        .transpose()
}

/// The due key is the only mutable position. The snapshot scan alone
/// cannot detect concurrent progress, so protect exactly the consumed keys.
pub(crate) async fn finish_publish_chunks<A: KvAttempt>(
    native: &mut A,
    progress: Vec<PublishProgress>,
) -> StorageResult<()> {
    let keys = progress
        .iter()
        .map(|row| due_key(&row.message_id, row.due_at))
        .collect::<Vec<_>>();
    native.native_protect_reads(&keys, &[])?;
    let mut changes = Vec::with_capacity(progress.len() * 3);
    for (row, key) in progress.into_iter().zip(keys) {
        if let Some(cursor) = row.next {
            changes.push(KvMutation::PutUnchunked {
                key,
                value: storage_serde::to_bytes(&cursor)?,
            });
        } else {
            changes.push(KvMutation::DeleteUnchunked { key });
            changes.push(KvMutation::Delete {
                key: intent_key(&row.message_id),
            });
            changes.push(KvMutation::DeleteUnchunked {
                key: reference_key(row.audience, &row.message_id),
            });
        }
    }
    native.stage(changes)
}

pub(crate) async fn store_audience_members<A: KvAttempt>(
    native: &mut A,
    incarnation: TopicIncarnation,
    members: Vec<AudienceMember>,
) -> StorageResult<()> {
    let mut changes = Vec::with_capacity(members.len() * 2);
    for member in members {
        let audience = Audience {
            incarnation,
            revision: member.start,
        };
        changes.push(KvMutation::Put {
            key: member_key(audience),
            value: storage_serde::to_bytes(&member)?,
        });
        if let Some(until) = member.until {
            changes.push(KvMutation::PutUnchunked {
                key: audience_key(PUBSUB_AUDIENCE_RETIRED_PREFIX, audience),
                value: storage_serde::to_bytes(&Some(until))?,
            });
        }
    }
    native.stage(changes)
}

pub(crate) async fn read_publication_members<A: KvAttempt>(
    native: &mut A,
    requests: &[AudiencePageRequest],
) -> StorageResult<Exact<Option<AudiencePage>>> {
    let ranges = requests
        .iter()
        .map(|request| {
            let mut begin = member_key(Audience {
                incarnation: request.audience.incarnation,
                revision: request.after.min(request.audience.revision),
            });
            begin.push(0);
            let mut end = member_key(request.audience);
            end.push(0);
            KvRange::forward(begin, end, request.limit, CATALOG_BYTES)
        })
        .collect();
    native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?
        .try_zip_map(requests, |request, page| {
            let mut rows = Vec::with_capacity(page.entries.len());
            for entry in page.entries {
                let Ok(member) = storage_serde::from_bytes::<AudienceMember>(&entry.value) else {
                    return Ok(None);
                };
                let key = Audience {
                    incarnation: request.audience.incarnation,
                    revision: member.start,
                };
                if entry.key != member_key(key) {
                    return Ok(None);
                }
                rows.push(member);
            }
            Ok(Some(AudiencePage {
                rows,
                more: page.more,
            }))
        })
}

pub(crate) fn retire_incarnation(incarnation: TopicIncarnation) -> StorageResult<KvMutation> {
    Ok(KvMutation::PutUnchunked {
        key: audience_key(
            PUBSUB_AUDIENCE_RETIRED_PREFIX,
            Audience {
                incarnation,
                revision: 0,
            },
        ),
        value: storage_serde::to_bytes(&None::<u64>)?,
    })
}

pub(crate) async fn read_retired_audiences<A: KvAttempt>(
    native: &mut A,
    after: Option<Audience>,
    limit: NonZeroU32,
) -> StorageResult<RetiredAudiencePage> {
    let begin = after
        .map(|audience| {
            let mut key = audience_key(PUBSUB_AUDIENCE_RETIRED_PREFIX, audience);
            key.push(0);
            key
        })
        .unwrap_or_else(|| PUBSUB_AUDIENCE_RETIRED_PREFIX.to_vec());
    let end = prefix_upper_bound(PUBSUB_AUDIENCE_RETIRED_PREFIX)
        .ok_or_else(|| StorageError::internal("KV retired audience prefix has no upper bound"))?;
    let page = native
        .scan(
            KvRange::forward(begin, end, limit, CATALOG_BYTES),
            ReadProtection::Snapshot,
        )
        .await?;
    let mut keys = Vec::with_capacity(page.entries.len());
    let mut ranges = Vec::with_capacity(page.entries.len());
    for entry in page.entries {
        let key = decode_audience_key(PUBSUB_AUDIENCE_RETIRED_PREFIX, &entry.key)?;
        let until = storage_serde::from_bytes::<Option<u64>>(&entry.value)?;
        if (key.revision == 0) != until.is_none()
            || until.is_some_and(|until| until <= key.revision)
        {
            return Err(StorageError::internal(
                "KV retired audience interval is invalid",
            ));
        }
        let prefix = [PUBSUB_PUBLISH_REFERENCE_PREFIX, key.incarnation.as_bytes()].concat();
        let begin = [prefix.as_slice(), &key.revision.to_be_bytes()].concat();
        let end = match until {
            Some(until) => [prefix.as_slice(), &until.to_be_bytes()].concat(),
            None => prefix_upper_bound(&prefix).ok_or_else(|| {
                StorageError::internal("KV publication reference prefix has no upper bound")
            })?,
        };
        ranges.push(KvRange::forward(begin, end, NonZeroU32::MIN, CATALOG_BYTES));
        keys.push(key);
    }
    let references = native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?;
    let rows = references
        .zip(keys)
        .map(|(key, page)| RetiredAudience {
            key,
            referenced: !page.entries.is_empty(),
        })
        .collect();
    Ok(RetiredAudiencePage {
        rows,
        more: page.more,
    })
}

pub(crate) async fn delete_audience_members<A: KvAttempt>(
    native: &mut A,
    keys: Vec<Audience>,
) -> StorageResult<()> {
    let mut changes = Vec::new();
    for key in keys {
        if key.revision == 0 {
            let prefix = [PUBSUB_AUDIENCE_MEMBER_PREFIX, key.incarnation.as_bytes()].concat();
            let chunks = crate::table_key_layout::chunk_prefix(&prefix, prefix.len() + 8)?;
            changes.push(KvMutation::clear_prefix(prefix)?);
            changes.push(KvMutation::clear_prefix(chunks)?);
            changes.push(KvMutation::clear_prefix(
                [PUBSUB_AUDIENCE_RETIRED_PREFIX, key.incarnation.as_bytes()].concat(),
            )?);
        } else {
            changes.push(KvMutation::Delete {
                key: member_key(key),
            });
            changes.push(KvMutation::DeleteUnchunked {
                key: audience_key(PUBSUB_AUDIENCE_RETIRED_PREFIX, key),
            });
        }
    }
    native.stage(changes)
}
