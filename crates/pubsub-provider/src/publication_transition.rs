//! A publish keeps its topic revision even as subscriptions change.
//! Read and parse one page per distinct position in the current attempt.

use std::{collections::HashMap, num::NonZeroU32};

use storage_types::{StorageError, StorageResult};

use crate::{
    AudiencePage, AudiencePageRequest, DueRow, FilterPolicy, HttpDeliveryPolicy, NewDelivery,
    PublishCandidate, PublishCursor, PublishProgress, PubsubAttempt, Subscription,
    SubscriptionConfirmation, SubscriptionProtocol,
    constants::{LOCAL_BATCH_MAX_BODY_BYTES, PUBSUB_SNAPSHOT_CHUNK_SIZE},
};

struct PageMember {
    start: u64,
    subscription: Subscription,
    policy: Option<FilterPolicy>,
}

pub(crate) struct DeliveryPage {
    after: u64,
    more: bool,
    members: Vec<PageMember>,
}

pub(crate) struct PreparedPublication {
    pub records: Vec<NewDelivery>,
    pub position: PublishProgress,
    pub filtered: usize,
    /// For each record, its member's position and the members up to it.
    members: Vec<(u64, u32)>,
}

impl PreparedPublication {
    /// End this chunk after its first `records` records, at least one. The
    /// next chunk reads the members after the last of them.
    pub(crate) fn end_after(&mut self, records: usize) -> StorageResult<()> {
        let (after, consumed) = records
            .checked_sub(1)
            .and_then(|last| self.members.get(last))
            .copied()
            .ok_or_else(|| StorageError::internal("publication chunk has no record to end at"))?;
        let remaining = self.position.cursor.remaining.saturating_sub(consumed);
        self.filtered = consumed as usize - records;
        self.position.next = (remaining > 0).then_some(PublishCursor { after, remaining });
        Ok(())
    }
}

impl PublishCandidate {
    fn page_request(&self) -> Option<AudiencePageRequest> {
        let remaining = self.cursor.remaining;
        let audience = self.intent.audience;
        if remaining == 0
            || remaining > self.intent.confirmed
            || u64::from(remaining) > audience.revision.saturating_sub(self.cursor.after)
        {
            return None;
        }
        // Bound bytes duplicated into delivery bodies in one transaction.
        let limit = (LOCAL_BATCH_MAX_BODY_BYTES / self.intent.acceptance.payload_bytes.max(1))
            .clamp(1, PUBSUB_SNAPSHOT_CHUNK_SIZE);
        Some(AudiencePageRequest {
            audience,
            after: self.cursor.after,
            limit: NonZeroU32::new(limit as u32)?,
        })
    }

    pub(crate) fn prepare(
        &self,
        pages: &HashMap<AudiencePageRequest, DeliveryPage>,
    ) -> Option<PreparedPublication> {
        let page = pages.get(&self.page_request()?)?;
        let remaining = self
            .cursor
            .remaining
            .checked_sub(page.members.len() as u32)?;
        if remaining > 0 && !page.more {
            return None;
        }
        let intent = &self.intent;
        let mut selected = Vec::with_capacity(page.members.len());
        let mut members = Vec::with_capacity(page.members.len());
        for (index, member) in page.members.iter().enumerate() {
            let PageMember {
                start,
                subscription,
                policy,
            } = member;
            if subscription.topic_arn != intent.acceptance.request.topic_arn {
                return None;
            }
            if policy
                .as_ref()
                .is_some_and(|p| !subscription.accepts(p, &intent.acceptance.request))
            {
                continue;
            }
            let mut subscription = subscription.clone();
            if subscription.protocol != SubscriptionProtocol::Queue {
                subscription.effective_http_policy = Some(
                    HttpDeliveryPolicy::effective(
                        intent.http_delivery_policy.as_ref(),
                        subscription.delivery_policy.take().as_deref(),
                    )
                    .ok()?,
                );
            }
            selected.push(subscription);
            members.push((*start, index as u32 + 1));
        }
        Some(PreparedPublication {
            members,
            filtered: page.members.len() - selected.len(),
            records: intent.deliveries(selected).ok()?,
            position: PublishProgress {
                message_id: intent.acceptance.message_id.clone(),
                due_at: self.due_at,
                audience: intent.audience,
                cursor: self.cursor,
                next: (remaining > 0).then_some(PublishCursor {
                    after: page.after,
                    remaining,
                }),
            },
        })
    }
}

pub(crate) async fn read_audience_pages<A: PubsubAttempt>(
    attempt: &mut A,
    rows: &[DueRow<PublishCandidate>],
) -> StorageResult<HashMap<AudiencePageRequest, DeliveryPage>> {
    let mut requests = Vec::new();
    for row in rows {
        if let DueRow::Decoded(candidate) = row
            && let Some(request) = candidate.page_request()
            && !requests.contains(&request)
        {
            requests.push(request);
        }
    }
    if requests.is_empty() {
        return Ok(HashMap::new());
    }
    let pages = attempt.read_publication_members(&requests).await?;
    // Missing or damaged pages defer only the publications that reference them.
    Ok(pages
        .zip(requests)
        .filter_map(|(request, page)| Some((request, prepare_page(request, page?)?)))
        .collect())
}

fn prepare_page(request: AudiencePageRequest, page: AudiencePage) -> Option<DeliveryPage> {
    if page.rows.is_empty() || page.rows.len() > request.limit.get() as usize {
        return None;
    }
    let mut after = request.after;
    let mut members = Vec::with_capacity(page.rows.len());
    for member in page.rows {
        if member.start <= after
            || member.start > request.audience.revision
            || member.until.is_some_and(|until| until <= member.start)
        {
            return None;
        }
        after = member.start;
        if member
            .until
            .is_some_and(|until| until <= request.audience.revision)
        {
            continue;
        }
        let mut subscription = member.subscription;
        if subscription.confirmation != SubscriptionConfirmation::Confirmed {
            return None;
        }
        let policy = subscription
            .filter_policy
            .take()
            .as_deref()
            .map(FilterPolicy::from_stored)
            .transpose()
            .ok()?;
        members.push(PageMember {
            start: after,
            subscription,
            policy,
        });
    }
    Some(DeliveryPage {
        after,
        more: page.more,
        members,
    })
}
