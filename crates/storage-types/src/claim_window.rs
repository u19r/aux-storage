//! The slot rule of a claim over a snapshot window of due entries, shared by
//! the SQS claim and the SNS delivery and publish-chunk claims (W2 D3,
//! W3 design 7.1).

use std::num::NonZeroU32;

/// One claim attempt's choice of entries in an observed window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimSlot {
    /// Entries one claim takes at most.
    pub limit: NonZeroU32,
    /// The caller's random value, so tests are deterministic.
    pub rotation: u32,
}

impl ClaimSlot {
    /// Equal observations select either identical or disjoint full batches.
    /// Fewer than two full batches always start at the head.
    #[must_use]
    pub fn positions(&self, observed: usize) -> std::ops::Range<usize> {
        let limit = self.limit.get() as usize;
        let slots = (observed / limit).max(1);
        let start = (self.rotation as usize % slots) * limit;
        start..(start + limit).min(observed)
    }
}
