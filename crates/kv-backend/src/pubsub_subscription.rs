//! One subscription key layout for RocksDB and FoundationDB.

use std::num::NonZeroU32;

use pubsub_provider::{
    PendingSubscription, PendingSubscriptionCursor, PendingSubscriptionPage, SubscriptionArn,
    SubscriptionIdentity, SubscriptionPage, SubscriptionPageRequest, SubscriptionRecord, TopicArn,
    TopicIncarnation, TopicRecord, digest_bytes,
};
use storage_types::{
    MissExpectation, ReadProtection, StorageError, StorageResult, TimestampMillis, storage_serde,
};

use crate::{
    KvAttempt, KvMutation,
    constants::{
        PUBSUB_SUBSCRIPTION_IDENTITY_PREFIX, PUBSUB_SUBSCRIPTION_PREFIX,
        PUBSUB_SUBSCRIPTION_TOKEN_PREFIX,
    },
    range::{prefix_upper_bound, scan_catalog_page},
};

pub(crate) async fn read_subscription<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    arn: &SubscriptionArn,
) -> StorageResult<Option<SubscriptionRecord>> {
    native
        .get(&subscription_key(arn), protection)
        .await?
        .map(|bytes| decode_record(&bytes, arn))
        .transpose()
}

pub(crate) async fn read_subscriptions<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    arns: &[SubscriptionArn],
) -> StorageResult<storage_types::Exact<Option<SubscriptionRecord>>> {
    let values = native
        .get_batch_exact(arns.iter().map(subscription_key).collect(), protection)
        .await?
        .into_vec();
    let rows = values
        .into_iter()
        .zip(arns)
        .map(|(value, arn)| value.map(|bytes| decode_record(&bytes, arn)).transpose())
        .collect::<StorageResult<Vec<_>>>()?;
    storage_types::Exact::try_new(arns.len(), rows)
}

pub(crate) async fn find_subscription_by_identity<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    identity: SubscriptionIdentity<'_>,
) -> StorageResult<Option<SubscriptionRecord>> {
    let Some(arn) = native.get(&identity_key(&identity), protection).await? else {
        return Ok(None);
    };
    let arn = decode_arn(&arn)?;
    let record = read_index_target(native, protection, &arn).await?;
    if record.persisted_fields().identity != identity {
        return Err(StorageError::internal(
            "KV subscription identity index differs",
        ));
    }
    Ok(Some(record))
}

pub(crate) async fn write_subscription<A: KvAttempt>(
    native: &mut A,
    record: SubscriptionRecord,
    expected: Option<SubscriptionRecord>,
) -> StorageResult<()> {
    let fields = record.persisted_fields();
    let arn = fields.arn;
    if expected
        .as_ref()
        .is_some_and(|previous| previous.topic_incarnation != fields.identity.topic_incarnation)
    {
        return Err(StorageError::internal(
            "KV subscription changed its topic incarnation",
        ));
    }
    let mut mutations = Vec::new();
    let previous_token = expected
        .as_ref()
        .and_then(|row| row.persisted_fields().token);
    if let Some(previous) = &expected {
        if let Some(token) = previous_token.filter(|token| Some(*token) != fields.token) {
            mutations.push(KvMutation::DeleteUnchunked {
                key: token_key(previous.topic_incarnation, token),
            });
        }
    } else {
        mutations.push(KvMutation::PutUnchunked {
            key: identity_key(&fields.identity),
            value: arn.as_str().as_bytes().to_vec(),
        });
    }
    if let Some(token) = fields.token.filter(|token| Some(*token) != previous_token) {
        let key = token_key(fields.identity.topic_incarnation, token);
        if native.get(&key, ReadProtection::Conflict).await?.is_some() {
            return Err(conflict());
        }
        mutations.push(KvMutation::PutUnchunked {
            key,
            value: token_value(fields.created_at, arn),
        });
    }
    let key = subscription_key(arn);
    let prefix = topic_prefix(fields.topic);
    if key
        .strip_prefix(prefix.as_slice())
        .is_none_or(|suffix| suffix.len() != UUID_BYTES)
    {
        return Err(StorageError::internal(
            "KV subscription ARN differs from topic key layout",
        ));
    }
    mutations.push(KvMutation::Put {
        key,
        value: storage_serde::to_bytes(&record)?,
    });
    native.stage(mutations)
}

pub(crate) async fn delete_subscription<A: KvAttempt>(
    native: &mut A,
    record: SubscriptionRecord,
) -> StorageResult<()> {
    let fields = record.persisted_fields();
    let arn = fields.arn;
    let mut changes = vec![
        KvMutation::Delete {
            key: subscription_key(arn),
        },
        KvMutation::DeleteUnchunked {
            key: identity_key(&fields.identity),
        },
    ];
    if let Some(token) = fields.token {
        changes.push(KvMutation::DeleteUnchunked {
            key: token_key(fields.identity.topic_incarnation, token),
        });
    }
    native.stage(changes)
}

// SubscriptionArn::compose appends a colon and a hyphenated UUID. All keys
// below one topic therefore have the same length in the global chunk space.
const UUID_BYTES: usize = 36;

fn topic_prefix(arn: &TopicArn) -> Vec<u8> {
    [PUBSUB_SUBSCRIPTION_PREFIX, arn.as_str().as_bytes(), b":"].concat()
}

pub(crate) fn delete_topic_subscriptions(topic: &TopicRecord) -> StorageResult<Vec<KvMutation>> {
    let (arn, id) = topic.identity();
    let prefix = topic_prefix(arn);
    let chunks = crate::table_key_layout::chunk_prefix(&prefix, prefix.len() + UUID_BYTES)?;
    [
        prefix,
        chunks,
        [PUBSUB_SUBSCRIPTION_IDENTITY_PREFIX, id.as_bytes()].concat(),
        [PUBSUB_SUBSCRIPTION_TOKEN_PREFIX, id.as_bytes()].concat(),
    ]
    .into_iter()
    .map(KvMutation::clear_prefix)
    .collect()
}

pub(crate) async fn read_subscription_page<A: KvAttempt>(
    native: &mut A,
    request: SubscriptionPageRequest<'_>,
) -> StorageResult<SubscriptionPage> {
    let page = scan_members(
        native,
        request.topic.map(|(arn, _)| arn),
        request.after,
        request.limit,
    )
    .await?;
    if let Some((_, incarnation)) = request.topic {
        check_members(&page, incarnation)?;
    }
    Ok(page)
}

fn check_members(page: &SubscriptionPage, incarnation: TopicIncarnation) -> StorageResult<()> {
    if page
        .rows
        .iter()
        .any(|row| row.topic_incarnation != incarnation)
    {
        return Err(StorageError::internal(
            "KV subscription topic incarnation differs",
        ));
    }
    Ok(())
}

async fn scan_members<A: KvAttempt>(
    native: &A,
    topic: Option<&TopicArn>,
    after: Option<&SubscriptionArn>,
    limit: NonZeroU32,
) -> StorageResult<SubscriptionPage> {
    let mut begin = topic
        .map(topic_prefix)
        .unwrap_or_else(|| PUBSUB_SUBSCRIPTION_PREFIX.to_vec());
    let end = prefix_upper_bound(&begin)
        .ok_or_else(|| StorageError::internal("KV subscription prefix has no upper bound"))?;
    if let Some(after) = after {
        let mut key = subscription_key(after);
        key.push(0);
        if key >= end {
            return Ok(SubscriptionPage {
                rows: Vec::new(),
                more: false,
            });
        }
        begin = begin.max(key);
    }
    let limit = limit
        .checked_add(1)
        .ok_or_else(|| StorageError::internal("KV subscription page limit overflowed"))?;
    let page = scan_catalog_page(native, begin, end, limit).await?;
    let rows = page
        .entries
        .into_iter()
        .map(|entry| {
            let suffix = entry
                .key
                .strip_prefix(PUBSUB_SUBSCRIPTION_PREFIX)
                .ok_or_else(|| StorageError::internal("KV subscription row has another prefix"))?;
            decode_record(&entry.value, &decode_arn(suffix)?)
        })
        .collect::<StorageResult<_>>()?;
    Ok(SubscriptionPage {
        rows,
        more: page.more,
    })
}

/// Pending subscriptions after `after` in token-index key order (topic
/// incarnation, then token digest), read at `Snapshot`.
pub(crate) async fn read_pending_subscription_page<A: KvAttempt>(
    native: &mut A,
    after: Option<&PendingSubscriptionCursor>,
    limit: NonZeroU32,
) -> StorageResult<PendingSubscriptionPage> {
    let prefix = PUBSUB_SUBSCRIPTION_TOKEN_PREFIX;
    let mut begin = prefix.to_vec();
    if let Some(after) = after {
        begin.extend_from_slice(&after.0);
        begin.push(0);
    }
    let end = prefix_upper_bound(prefix)
        .ok_or_else(|| StorageError::internal("KV token prefix has no upper bound"))?;
    let scan_limit = limit
        .get()
        .checked_add(1)
        .and_then(NonZeroU32::new)
        .ok_or_else(|| StorageError::internal("KV pending subscription limit overflowed"))?;
    let page = scan_catalog_page(native, begin, end, scan_limit).await?;
    let more = page.more || page.entries.len() > limit.get() as usize;
    let rows =
        page.entries
            .iter()
            .take(limit.get() as usize)
            .map(|entry| {
                let suffix = entry.key.strip_prefix(prefix).ok_or_else(|| {
                    StorageError::internal("KV token index row has another prefix")
                })?;
                let (created_at, subscription_arn) = decode_token_value(&entry.value)?;
                Ok(PendingSubscription {
                    cursor: PendingSubscriptionCursor(suffix.to_vec()),
                    subscription_arn,
                    created_at,
                })
            })
            .collect::<StorageResult<Vec<_>>>()?;
    Ok(PendingSubscriptionPage { rows, more })
}

async fn read_index_target<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    arn: &SubscriptionArn,
) -> StorageResult<SubscriptionRecord> {
    read_subscription(native, protection, arn)
        .await?
        .ok_or_else(|| StorageError::internal("KV subscription index is dangling"))
}

pub(crate) fn subscription_key(arn: &SubscriptionArn) -> Vec<u8> {
    [PUBSUB_SUBSCRIPTION_PREFIX, arn.as_str().as_bytes()].concat()
}

fn identity_key(identity: &SubscriptionIdentity<'_>) -> Vec<u8> {
    [
        PUBSUB_SUBSCRIPTION_IDENTITY_PREFIX,
        identity.topic_incarnation.as_bytes(),
        identity.protocol.as_str().as_bytes(),
        b"/",
        &identity.endpoint_digest(),
    ]
    .concat()
}

fn token_key(incarnation: TopicIncarnation, token: &str) -> Vec<u8> {
    [
        PUBSUB_SUBSCRIPTION_TOKEN_PREFIX,
        incarnation.as_bytes(),
        &digest_bytes(token.as_bytes()),
    ]
    .concat()
}

/// The token-index value: the creation time of the subscription (big-endian
/// milliseconds), then its ARN. The stale sweep reads the time from the index
/// alone.
pub(crate) fn token_value(created_at: TimestampMillis, arn: &SubscriptionArn) -> Vec<u8> {
    [
        &created_at.timestamp_millis().to_be_bytes()[..],
        arn.as_str().as_bytes(),
    ]
    .concat()
}

pub(crate) fn decode_token_value(
    bytes: &[u8],
) -> StorageResult<(TimestampMillis, SubscriptionArn)> {
    let (created_at, arn) = bytes
        .split_first_chunk::<8>()
        .ok_or_else(|| StorageError::internal("KV subscription token value is too short"))?;
    Ok((
        TimestampMillis::from_timestamp(i64::from_be_bytes(*created_at)),
        decode_arn(arn)?,
    ))
}

fn decode_arn(bytes: &[u8]) -> StorageResult<SubscriptionArn> {
    let value = std::str::from_utf8(bytes)
        .map_err(|_| StorageError::internal("KV subscription ARN is not UTF-8"))?;
    SubscriptionArn::new(value.to_owned())
        .map_err(|_| StorageError::internal("KV subscription ARN is invalid"))
}

fn decode_record(bytes: &[u8], arn: &SubscriptionArn) -> StorageResult<SubscriptionRecord> {
    let record: SubscriptionRecord = storage_serde::from_bytes(bytes)?;
    if &record.subscription.subscription_arn != arn {
        return Err(StorageError::internal(
            "KV subscription key differs from row",
        ));
    }
    Ok(record)
}

fn conflict() -> StorageError {
    StorageError::write_miss("pubsub_subscription_token", MissExpectation::Absent)
}
