//! PERF-FDB-1: the catalog-version read that rides in an attempt's next data
//! wave, and the gate that keeps pipelined data undecoded until that
//! observation matches the candidates' version. Data waves take `&self`.

use std::sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering},
};

use storage_types::CatalogVersion;

#[derive(Default)]
pub(super) struct CatalogVersionPipeline {
    requested: AtomicBool,
    expected: Option<CatalogVersion>,
    // Only the wave that takes the request can publish a result. The attempt
    // has exclusive access again before consuming it or starting a new wave.
    observed: OnceLock<Option<CatalogVersion>>,
}

impl CatalogVersionPipeline {
    pub(super) fn request(&mut self, expected: CatalogVersion) {
        self.expected = Some(expected);
        let _ = self.observed.take();
        *self.requested.get_mut() = true;
    }

    /// The wave that calls this carries the read; at most one wave does.
    pub(super) fn take_request(&self) -> bool {
        self.requested.swap(false, Ordering::SeqCst)
    }

    pub(super) fn record(&self, observation: Option<CatalogVersion>) {
        let result = self.observed.set(observation);
        debug_assert!(result.is_ok());
    }

    /// Ends the gate: after this the attempt decodes normally.
    pub(super) fn take_observed(&mut self) -> Option<Option<CatalogVersion>> {
        self.expected = None;
        self.observed.take()
    }

    /// A data wave observed a version other than the expected one, and
    /// shared code has not taken it yet: pipelined data must not be decoded.
    pub(super) fn moved(&self) -> bool {
        matches!(
            (self.expected, self.observed.get()),
            (Some(expected), Some(observation)) if *observation != Some(expected)
        )
    }

    /// A catalog change in the attempt ends any pending or recorded read.
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }
}
