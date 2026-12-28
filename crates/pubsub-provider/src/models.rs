use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use storage_types::TimestampMillis;

use crate::{Audience, PublishAcceptanceInput, PublishCursor, TopicHttpDeliveryPolicy};

/// The one claim batch size of publish chunks and deliveries (review D12):
/// a larger request is an error, not a silent cap.
pub const CLAIM_BATCH_LIMIT: u32 = 32;

pub type AcceptedPublication<'a> = PublishIntent<&'a PublishAcceptanceInput>;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct PublishIntent<T = PublishAcceptanceInput> {
    pub acceptance: T,
    pub audience: Audience,
    pub confirmed: u32,
    pub http_delivery_policy: Option<TopicHttpDeliveryPolicy>,
}

impl<T> PublishIntent<T> {
    pub fn cursor(&self) -> PublishCursor {
        PublishCursor {
            after: 0,
            remaining: self.confirmed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishChunkClaimRequest {
    pub limit: PublishChunkClaimLimit,
    pub now: TimestampMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32", into = "u32")]
pub struct PublishChunkClaimLimit(NonZeroU32);

impl TryFrom<usize> for PublishChunkClaimLimit {
    type Error = crate::PubsubError;

    fn try_from(limit: usize) -> crate::PubsubResult<Self> {
        let limit = u32::try_from(limit).map_err(|_| {
            crate::PubsubError::storage("publish chunk claim limit exceeds its maximum")
        })?;
        Self::try_from(limit)
    }
}

impl TryFrom<u32> for PublishChunkClaimLimit {
    type Error = crate::PubsubError;

    fn try_from(limit: u32) -> crate::PubsubResult<Self> {
        let limit = NonZeroU32::new(limit).ok_or_else(|| {
            crate::PubsubError::storage("publish chunk claim limit must be positive")
        })?;
        if limit.get() > CLAIM_BATCH_LIMIT {
            return Err(crate::PubsubError::storage(
                "publish chunk claim limit exceeds its maximum",
            ));
        }
        Ok(Self(limit))
    }
}

impl PublishChunkClaimLimit {
    #[must_use]
    pub const fn get(self) -> NonZeroU32 {
        self.0
    }
}

impl From<PublishChunkClaimLimit> for u32 {
    fn from(limit: PublishChunkClaimLimit) -> Self {
        limit.0.get()
    }
}

impl From<PublishChunkClaimLimit> for usize {
    fn from(limit: PublishChunkClaimLimit) -> Self {
        limit.0.get() as Self
    }
}

impl From<PublishChunkClaimLimit> for i64 {
    fn from(limit: PublishChunkClaimLimit) -> Self {
        Self::from(limit.0.get())
    }
}
