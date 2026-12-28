//! Complete bounded durable snapshots for the simulator's publish oracle.

use fdb_chaos_model::{PublishDeliveryAudit, PublishIntentAudit};
use kv_backend::{
    KvAttempt, KvRange, ReadProtection,
    pubsub_publication::{due_key, member_key, reference_key},
};
use pubsub_provider::{
    Audience, AudienceMember, DeliveryPayload, DeliveryRecordId, PublishCursor, PublishIntent,
};
use storage_types::{StorageError, StorageResult, storage_serde};

pub(crate) async fn read_pubsub_snapshot(
    driver: kv_backend::foundationdb::FoundationDbBackend,
) -> Result<(Vec<PublishIntentAudit>, Vec<DeliveryPayload>), String> {
    crate::common::read_audit(&driver, |attempt| Box::pin(read_snapshot_rows(attempt)))
        .await
        .map_err(|error| crate::common::storage_error_detail(&error))
}

async fn read_snapshot_rows(
    attempt: &impl KvAttempt,
) -> StorageResult<(Vec<PublishIntentAudit>, Vec<DeliveryPayload>)> {
    let ranges = [
        kv_backend::PUBSUB_PUBLISH_INTENT_PREFIX,
        kv_backend::PUBSUB_DELIVERY_PAYLOAD_PREFIX,
        kv_backend::PUBSUB_AUDIENCE_MEMBER_PREFIX,
        kv_backend::PUBSUB_PUBLISH_REFERENCE_PREFIX,
        kv_backend::PUBSUB_PUBLISH_DUE_PREFIX,
    ]
    .into_iter()
    .map(|prefix| {
        KvRange::try_for_prefix(
            prefix.to_vec(),
            std::num::NonZeroU32::new(1024).expect("nonzero audit rows"),
            std::num::NonZeroUsize::new(16 * 1024 * 1024).expect("nonzero audit bytes"),
        )
    })
    .collect::<StorageResult<Vec<_>>>()?;
    let pages = attempt.scan_batch(ranges, ReadProtection::Snapshot).await?;
    if pages.iter().any(|page| page.more) {
        return Err(StorageError::internal(
            "pubsub audit exceeded complete-scan bound",
        ));
    }
    let [intents, deliveries, settings, references, positions]: [_; 5] = pages
        .try_into()
        .map_err(|_| StorageError::internal("pubsub audit page count differs"))?;
    if intents.entries.len() != references.entries.len()
        || intents.entries.len() != positions.entries.len()
    {
        return Err(StorageError::internal(
            "publish intent, reference and cursor counts differ",
        ));
    }
    let members = settings
        .entries
        .into_iter()
        .map(|row| {
            let member = storage_serde::from_bytes::<AudienceMember>(&row.value)?;
            if member.start == 0
                || member.until.is_some_and(|until| until <= member.start)
                || member.subscription.confirmation
                    != pubsub_provider::SubscriptionConfirmation::Confirmed
            {
                return Err(StorageError::internal(
                    "accepted audience member has invalid interval or confirmation",
                ));
            }
            Ok((row.key, member))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let mut candidates = Vec::new();
    for entry in intents.entries {
        let intent = decode_intent(entry)?;
        let id = &intent.acceptance.message_id;
        let due = due_key(id, intent.acceptance.accepted_at);
        let reference = reference_key(intent.audience, id);
        let position = positions
            .entries
            .iter()
            .find(|row| row.key == due)
            .ok_or_else(|| StorageError::internal("missing publish cursor"))?;
        let cursor = storage_serde::from_bytes::<PublishCursor>(&position.value)?;
        if cursor.after != 0
            && !members.iter().any(|(key, member)| {
                member.start == cursor.after
                    && *key
                        == member_key(Audience {
                            revision: cursor.after,
                            ..intent.audience
                        })
            })
        {
            return Err(StorageError::internal(
                "publish cursor does not name an audience member",
            ));
        }
        if cursor.after > intent.audience.revision
            || cursor.remaining == 0
            || cursor.remaining > intent.confirmed
            || !references.entries.iter().any(|row| row.key == reference)
        {
            return Err(StorageError::internal(
                "publish cursor or audience reference differs",
            ));
        }
        let accepted_members = members
            .iter()
            .filter(|(key, member)| {
                *key == member_key(Audience {
                    revision: member.start,
                    ..intent.audience
                }) && member.start <= intent.audience.revision
                    && member
                        .until
                        .is_none_or(|end| end > intent.audience.revision)
            })
            .map(|(_, member)| member)
            .collect::<Vec<_>>();
        let subscription_arns = accepted_members
            .iter()
            .map(|member| member.subscription.subscription_arn.to_string())
            .collect::<Vec<_>>();
        let pending_subscription_arns = accepted_members
            .iter()
            .filter(|member| member.start > cursor.after)
            .map(|member| member.subscription.subscription_arn.to_string())
            .collect::<Vec<_>>();
        if pending_subscription_arns.len() != cursor.remaining as usize {
            return Err(StorageError::internal(
                "publish cursor remaining count differs from accepted audience",
            ));
        }
        if subscription_arns.len() != intent.confirmed as usize {
            return Err(StorageError::internal("incomplete accepted audience"));
        }
        candidates.push(PublishIntentAudit {
            message_id: id.to_string(),
            message_body: intent.acceptance.request.message,
            subscription_arns,
            pending_subscription_arns,
            cursor_after: cursor.after,
        });
    }
    let records = deliveries
        .entries
        .into_iter()
        .map(decode_delivery)
        .collect::<StorageResult<Vec<_>>>()?;
    Ok((candidates, records))
}

fn decode_intent(entry: kv_backend::KvEntry) -> StorageResult<PublishIntent> {
    let intent: PublishIntent = storage_serde::from_bytes(&entry.value)?;
    if entry
        .key
        .strip_prefix(kv_backend::PUBSUB_PUBLISH_INTENT_PREFIX)
        != Some(intent.acceptance.message_id.as_str().as_bytes())
    {
        return Err(StorageError::internal(
            "publish audit identity differs from key",
        ));
    }
    Ok(intent)
}

/// The payloads: written once by the chunk commit (W3S R1).
fn decode_delivery(entry: kv_backend::KvEntry) -> StorageResult<DeliveryPayload> {
    let id = entry
        .key
        .strip_prefix(kv_backend::PUBSUB_DELIVERY_PAYLOAD_PREFIX)
        .and_then(|id| std::str::from_utf8(id).ok())
        .ok_or_else(|| StorageError::internal("delivery audit key is invalid"))?;
    DeliveryPayload::decode(&entry.value, &DeliveryRecordId(id.to_owned()))
}

pub(crate) fn delivery_audits(records: &[DeliveryPayload]) -> Vec<PublishDeliveryAudit> {
    records
        .iter()
        .map(|record| PublishDeliveryAudit {
            record_id: record.id.0.clone(),
            message_id: record.message_id.to_string(),
            subscription_arn: record
                .subscription
                .as_ref()
                .map(|subscription| subscription.subscription_arn.to_string())
                .unwrap_or_default(),
            message_body: record.message_body.clone(),
            // Terminal records are removed by settlement.
            terminal: false,
        })
        .collect()
}

/// After the deleted topic's publications finish, cleanup must leave only the
/// replacement subscription belonging to the recreated topic.
pub(crate) async fn check_audience_member_count(
    driver: kv_backend::foundationdb::FoundationDbBackend,
    expected: usize,
) -> Result<(), String> {
    crate::common::read_audit(&driver, move |attempt| {
        Box::pin(async move {
            let range = KvRange::try_for_prefix(
                kv_backend::PUBSUB_AUDIENCE_MEMBER_PREFIX.to_vec(),
                std::num::NonZeroU32::new(1024).expect("nonzero audience audit rows"),
                std::num::NonZeroUsize::new(16 * 1024 * 1024)
                    .expect("nonzero audience audit bytes"),
            )?;
            let page = attempt.scan(range, ReadProtection::Snapshot).await?;
            if page.more || page.entries.len() != expected {
                return Err(StorageError::internal(&format!(
                    "audience cleanup retained {} members, expected {expected}; more={}",
                    page.entries.len(),
                    page.more,
                )));
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| crate::common::storage_error_detail(&error))
}
