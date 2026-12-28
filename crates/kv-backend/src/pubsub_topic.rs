//! One topic key layout for RocksDB and FoundationDB.

use std::num::NonZeroU32;

use pubsub_provider::{TopicArn, TopicIncarnation, TopicPage, TopicRecord};
use storage_types::{ReadProtection, StorageError, StorageResult, storage_serde};

use crate::{
    KvAttempt, KvEntry, KvMutation,
    constants::PUBSUB_TOPIC_PREFIX,
    range::{prefix_upper_bound, scan_catalog_page},
};

pub(crate) async fn read_topics<A: KvAttempt>(
    native: &A,
    protection: ReadProtection,
    arns: Vec<TopicArn>,
) -> StorageResult<storage_types::Exact<Option<TopicRecord>>> {
    let values = native
        .get_batch_exact(arns.iter().map(topic_key).collect(), protection)
        .await?;
    values.try_zip_map(arns, |arn, value| {
        value
            .map(|bytes| decode_record(&bytes, arn.as_str().as_bytes()))
            .transpose()
    })
}

pub(crate) async fn read_publish_topic<A: KvAttempt>(
    native: &A,
    arn: &TopicArn,
    messages: &[pubsub_provider::PublishAcceptanceInput],
) -> StorageResult<Option<TopicRecord>> {
    let mut keys = Vec::with_capacity(messages.len() + 1);
    keys.push(topic_key(arn));
    keys.extend(
        messages
            .iter()
            .map(|input| crate::pubsub_publication::intent_key(&input.message_id)),
    );
    let mut rows = native
        .get_batch_exact(keys, ReadProtection::Conflict)
        .await?
        .into_iter();
    let Some(bytes) = rows.next().flatten() else {
        return Ok(None);
    };
    let topic = decode_record(&bytes, arn.as_str().as_bytes())?;
    if topic.confirmed > 0 && rows.any(|row| row.is_some()) {
        return Err(StorageError::write_miss(
            "pubsub_publish_intent",
            storage_types::MissExpectation::Absent,
        ));
    }
    Ok(Some(topic))
}

pub(crate) async fn write_topic<A: KvAttempt>(
    native: &mut A,
    record: TopicRecord,
    _expected: Option<TopicIncarnation>,
) -> StorageResult<()> {
    // The shared decision made a conflict-protected read of this key.
    native.stage(vec![KvMutation::Put {
        key: topic_key(&record.topic.topic_arn),
        value: storage_serde::to_bytes(&record)?,
    }])
}

pub(crate) async fn delete_topic<A: KvAttempt>(
    native: &mut A,
    record: TopicRecord,
) -> StorageResult<()> {
    let mut changes = crate::pubsub_subscription::delete_topic_subscriptions(&record)?;
    changes.push(crate::pubsub_publication::retire_incarnation(
        record.incarnation,
    )?);
    changes.push(KvMutation::Delete {
        key: topic_key(&record.topic.topic_arn),
    });
    native.stage(changes)
}

pub(crate) async fn read_topic_page<A: KvAttempt>(
    native: &mut A,
    after: Option<&TopicArn>,
    limit: NonZeroU32,
) -> StorageResult<TopicPage> {
    let begin = after
        .map(|arn| {
            let mut key = topic_key(arn);
            key.push(0);
            key
        })
        .unwrap_or_else(|| PUBSUB_TOPIC_PREFIX.to_vec());
    let end = prefix_upper_bound(PUBSUB_TOPIC_PREFIX)
        .ok_or_else(|| StorageError::internal("KV topic prefix has no upper bound"))?;
    let scan_limit = NonZeroU32::new(limit.get() + 1)
        .ok_or_else(|| StorageError::internal("KV topic page limit overflowed"))?;
    let page = scan_catalog_page(native, begin, end, scan_limit).await?;
    Ok(TopicPage {
        rows: page
            .entries
            .into_iter()
            .map(decode_entry)
            .collect::<StorageResult<Vec<_>>>()?,
        more: page.more,
    })
}

fn topic_key(arn: &TopicArn) -> Vec<u8> {
    [PUBSUB_TOPIC_PREFIX, arn.as_str().as_bytes()].concat()
}

fn decode_entry(entry: KvEntry) -> StorageResult<TopicRecord> {
    let arn = entry
        .key
        .strip_prefix(PUBSUB_TOPIC_PREFIX)
        .ok_or_else(|| StorageError::internal("KV topic row has another prefix"))?;
    decode_record(&entry.value, arn)
}

fn decode_record(bytes: &[u8], arn: &[u8]) -> StorageResult<TopicRecord> {
    let record: TopicRecord = storage_serde::from_bytes(bytes)?;
    if record.topic.topic_arn.as_str().as_bytes() != arn {
        return Err(StorageError::internal("KV topic key differs from row"));
    }
    Ok(record)
}
