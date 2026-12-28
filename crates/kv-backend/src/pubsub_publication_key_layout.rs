//! Ordered audience revisions and outstanding publication references.

use pubsub_provider::{Audience, PubsubMessageId, TopicIncarnation};
use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::constants::{
    PUBSUB_AUDIENCE_MEMBER_PREFIX, PUBSUB_PUBLISH_DUE_PREFIX, PUBSUB_PUBLISH_INTENT_PREFIX,
    PUBSUB_PUBLISH_REFERENCE_PREFIX,
};

pub(crate) fn intent_key(id: &PubsubMessageId) -> Vec<u8> {
    [PUBSUB_PUBLISH_INTENT_PREFIX, id.as_str().as_bytes()].concat()
}

pub fn due_key(id: &PubsubMessageId, at: TimestampMillis) -> Vec<u8> {
    let mut key = due_time_prefix(at.timestamp_millis());
    key.extend_from_slice(id.as_str().as_bytes());
    key
}

pub(crate) fn due_time_prefix(due: i64) -> Vec<u8> {
    let ordered = (due as u64) ^ (1_u64 << 63);
    [PUBSUB_PUBLISH_DUE_PREFIX, &ordered.to_be_bytes()].concat()
}

pub fn member_key(audience: Audience) -> Vec<u8> {
    audience_key(PUBSUB_AUDIENCE_MEMBER_PREFIX, audience)
}

pub fn reference_key(audience: Audience, id: &PubsubMessageId) -> Vec<u8> {
    [
        audience_key(PUBSUB_PUBLISH_REFERENCE_PREFIX, audience),
        id.as_str().as_bytes().to_vec(),
    ]
    .concat()
}

pub(crate) fn audience_key(prefix: &[u8], audience: Audience) -> Vec<u8> {
    [
        prefix,
        audience.incarnation.as_bytes(),
        &audience.revision.to_be_bytes(),
    ]
    .concat()
}

pub(crate) fn decode_audience_key(prefix: &[u8], key: &[u8]) -> StorageResult<Audience> {
    let suffix = key
        .strip_prefix(prefix)
        .filter(|suffix| suffix.len() == 24)
        .ok_or_else(|| StorageError::internal("KV audience key is invalid"))?;
    let incarnation = TopicIncarnation::try_from(&suffix[..16])?;
    let revision = u64::from_be_bytes(
        suffix[16..]
            .try_into()
            .map_err(|_| StorageError::internal("KV audience revision is invalid"))?,
    );
    Ok(Audience {
        incarnation,
        revision,
    })
}

/// The time of a due key: 8 bytes after the prefix, sign bit flipped.
pub(crate) fn decode_due_time(key: &[u8], prefix: &[u8]) -> StorageResult<TimestampMillis> {
    let bytes: [u8; 8] = key
        .strip_prefix(prefix)
        .and_then(|suffix| suffix.get(..8))
        .and_then(|time| time.try_into().ok())
        .ok_or_else(|| StorageError::internal("KV due key is short"))?;
    let ordered = u64::from_be_bytes(bytes) ^ (1_u64 << 63);
    Ok(TimestampMillis::from_timestamp(ordered as i64))
}
