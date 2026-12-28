//! Keep topic counts and accepted delivery settings with the same catalog
//! change.

use storage_types::{StorageError, StorageResult};

use crate::{
    AudienceMember, PubsubAttempt, PubsubError, PubsubResult, PubsubValidationKind,
    SubscriptionConfirmation, SubscriptionRecord, TopicRecord, pubsub_port::read_topic,
};

const MAX_TOPIC_FILTER_POLICIES: u32 = 200;

// AWS defines an empty JSON object as removal; it must not consume a quota
// slot.
pub(crate) fn empty_filter_policy(raw: &str) -> bool {
    raw.bytes()
        .filter(|byte| !matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
        .eq(b"{}".iter().copied())
}

pub(crate) fn has_filter_policy(subscription: &crate::Subscription) -> bool {
    subscription.filter_policy.is_some()
}

pub(crate) fn add_filter_policy(topic: &mut TopicRecord) -> PubsubResult<()> {
    if topic.filter_count >= MAX_TOPIC_FILTER_POLICIES {
        return Err(PubsubError::validation(
            PubsubValidationKind::FilterPolicyLimitExceeded,
        ));
    }
    topic.filter_count += 1;
    Ok(())
}

fn remove_filter_policy(topic: &mut TopicRecord) -> StorageResult<()> {
    topic.filter_count = topic.filter_count.checked_sub(1).ok_or_else(|| {
        StorageError::internal("topic filter count does not contain the removed subscription")
    })?;
    Ok(())
}

pub(crate) fn change_filter_policy(
    topic: &mut TopicRecord,
    previous: &SubscriptionRecord,
    current: &SubscriptionRecord,
) -> StorageResult<PubsubResult<()>> {
    match (
        has_filter_policy(&previous.subscription),
        has_filter_policy(&current.subscription),
    ) {
        (false, true) => Ok(add_filter_policy(topic)),
        (true, false) => {
            remove_filter_policy(topic)?;
            Ok(Ok(()))
        }
        _ => Ok(Ok(())),
    }
}

impl SubscriptionRecord {
    fn member(&self, until: Option<u64>) -> AudienceMember {
        let mut subscription = self.subscription.clone();
        subscription.confirmation = SubscriptionConfirmation::Confirmed;
        AudienceMember {
            start: self.active_from,
            until,
            subscription,
        }
    }

    fn count<'a>(&self, topic: &'a mut TopicRecord) -> &'a mut u32 {
        if self.subscription.confirmation.pending_confirmation() {
            &mut topic.pending
        } else {
            &mut topic.confirmed
        }
    }
}

/// The topic is protected by the caller. Only changing a confirmed member
/// advances the revision that future publishers will see.
pub(crate) async fn update_membership<A: PubsubAttempt>(
    attempt: &mut A,
    mut topic: TopicRecord,
    previous: Option<&SubscriptionRecord>,
    current: Option<&mut SubscriptionRecord>,
) -> StorageResult<()> {
    let mut versions = Vec::with_capacity(2);
    let retiring = previous.filter(|row| row.active_from != 0);
    let activating = current
        .as_ref()
        .is_some_and(|row| !row.subscription.confirmation.pending_confirmation());
    if retiring.is_some() || activating {
        topic.revision = topic
            .revision
            .checked_add(1)
            .ok_or_else(|| StorageError::internal("topic revision overflowed"))?;
        if let Some(row) = retiring {
            versions.push(row.member(Some(topic.revision)));
        }
    }
    if let Some(row) = previous {
        let count = row.count(&mut topic);
        *count = count
            .checked_sub(1)
            .ok_or_else(|| StorageError::internal("topic subscription count underflowed"))?;
    }
    if let Some(row) = current {
        let count = row.count(&mut topic);
        *count = count
            .checked_add(1)
            .ok_or_else(|| StorageError::internal("topic subscription count overflowed"))?;
        if activating {
            row.active_from = topic.revision;
            versions.push(row.member(None));
        }
    }
    let incarnation = topic.incarnation;
    attempt.write_topic(topic, Some(incarnation)).await?;
    if !versions.is_empty() {
        attempt
            .store_audience_members(incarnation, versions)
            .await?;
    }
    Ok(())
}

pub(crate) async fn delete_subscription_record<A: PubsubAttempt>(
    attempt: &mut A,
    record: SubscriptionRecord,
    now: storage_types::TimestampMillis,
) -> StorageResult<()> {
    if let Some(mut topic) = read_topic(attempt, &record.subscription.topic_arn).await?
        && topic.incarnation == record.topic_incarnation
    {
        if has_filter_policy(&record.subscription) {
            remove_filter_policy(&mut topic)?;
        }
        if record.active_from != 0 {
            topic.deleted_subscriptions.record_deletion(now)?;
        }
        update_membership(attempt, topic, Some(&record), None).await?;
    }
    attempt.delete_subscription(record).await
}
