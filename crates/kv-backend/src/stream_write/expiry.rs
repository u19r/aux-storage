//! The stream comes first so deleting a stream clears all of its markers.
//! Within a stream the first future expiry ends the scan for that stream.

use std::num::{NonZeroU32, NonZeroUsize};

use storage_types::{StorageError, StorageResult, StreamItemId, StreamName, TimestampMillis};
use stream_provider::{USER_STREAM_CLEANUP_LIMIT, UserStreamCleanupPage, UserStreamCleanupRequest};

use super::key_layout::{item_key, payload_prefix, read_segment, stream_prefix};
use crate::{
    KvAttempt, KvMutation, KvRange, ReadProtection,
    constants::{STREAM_EXPIRY_PREFIX, STREAM_ORDER_PREFIX, STREAM_READ_BYTES},
    range::prefix_upper_bound,
};

pub(super) enum Placement {
    Single,
    Inline,
    External(u8),
}

impl Placement {
    pub(super) fn marker(
        self,
        stream: &StreamName,
        due: TimestampMillis,
    ) -> StorageResult<(Vec<u8>, Vec<u8>)> {
        let mut key = stream_prefix(STREAM_EXPIRY_PREFIX, stream)?;
        key.extend_from_slice(&crate::range::ordered_timestamp(due));
        let value = match self {
            Self::Single => vec![0],
            Self::Inline => vec![1],
            Self::External(bucket) => vec![2, bucket],
        };
        Ok((key, value))
    }
}

pub(crate) async fn cleanup_user_streams<A: KvAttempt>(
    attempt: &mut A,
    request: &UserStreamCleanupRequest,
) -> StorageResult<UserStreamCleanupPage> {
    let mut range = KvRange::try_for_prefix(
        STREAM_EXPIRY_PREFIX.to_vec(),
        NonZeroU32::MIN.saturating_add(USER_STREAM_CLEANUP_LIMIT - 1),
        STREAM_READ_BYTES,
    )?;
    if let Some(after) = &request.after {
        range.begin = prefix_upper_bound(&stream_prefix(STREAM_EXPIRY_PREFIX, after)?)
            .ok_or_else(|| StorageError::internal("invalid stream cleanup cursor"))?;
    }
    // Markers are immutable. A concurrent delete of the same incarnation
    // makes these clears redundant, and later appends use different keys.
    let page = attempt
        .scan_unchunked(
            range,
            ReadProtection::Snapshot,
            NonZeroUsize::MIN.saturating_add(1),
        )
        .await?;
    let cutoff = crate::range::ordered_timestamp(request.now);
    let mut changes = Vec::new();
    let mut next = if page.more {
        UserStreamCleanupPage::Continue(request.after.clone())
    } else {
        UserStreamCleanupPage::Complete
    };
    for entry in page.entries {
        let invalid = || StorageError::internal("invalid stream expiry marker");
        let (stream, suffix) = read_segment(
            entry
                .key
                .strip_prefix(STREAM_EXPIRY_PREFIX)
                .ok_or_else(invalid)?,
        )?;
        let stream = StreamName::new(stream);
        let (due, id) = suffix.split_first_chunk::<8>().ok_or_else(invalid)?;
        if due > &cutoff {
            next = UserStreamCleanupPage::Continue(Some(stream));
            break;
        }
        let id = StreamItemId::try_from(id).map_err(|_| invalid())?;
        match entry.value.as_slice() {
            [0] if stream.table_history_id()?.is_none() => {
                changes.push(KvMutation::Delete {
                    key: item_key(&stream, id)?,
                });
            }
            [1] | [2, _] => {
                let mut index = stream_prefix(STREAM_ORDER_PREFIX, &stream)?;
                index.extend_from_slice(id.as_bytes());
                changes.push(KvMutation::DeleteUnchunked { key: index });
                if let [2, bucket] = entry.value.as_slice() {
                    let mut key = payload_prefix(&stream, *bucket)?;
                    key.extend_from_slice(id.as_bytes());
                    changes.push(KvMutation::Delete { key });
                }
            }
            _ => return Err(invalid()),
        }
        changes.push(KvMutation::DeleteUnchunked { key: entry.key });
    }
    if !changes.is_empty() {
        attempt.stage(changes)?;
    }
    Ok(next)
}
