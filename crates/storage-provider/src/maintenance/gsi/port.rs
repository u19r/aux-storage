//! Physical GSI pages and conditional writes inside the caller's attempt.

use storage_backfill::{GsiBuildTarget, GsiPageLimit};
use storage_types::BoundTableInfo;

use crate::{CatalogAttempt, TtlPolicyAttempt, maintenance::MaintenancePort};

pub struct GsiScanSource<'a> {
    pub table: &'a BoundTableInfo,
    pub target: &'a GsiBuildTarget,
    pub after: Option<&'a Vec<u8>>,
    pub limit: GsiPageLimit,
}

// Keep the physical GSI port signatures and their native forwarding together.
#[doc(hidden)]
#[macro_export]
macro_rules! gsi_attempt_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            fn scan_gsi_candidates(&mut self, after: Option<&::storage_backfill::GsiBuildTarget>)
                -> [Option<::storage_backfill::GsiBuild<Vec<u8>>>; 2]
                => guarded gsi::scan_build_candidates(native, after);

            fn load_gsi_candidate(&mut self, build: &::storage_backfill::GsiBuild<Vec<u8>>)
                -> Option<::storage_backfill::GsiBuild<Vec<u8>>>
                => guarded gsi::read_candidate_binding(native, build);

            fn load_gsi_scan_source_page(&mut self, source: $crate::maintenance::GsiScanSource<'_>)
                -> ::storage_backfill::GsiScanSourcePage<Vec<u8>>
                => guarded gsi::read_scan_source_page(catalog, source);

            /// Store the transition and its checked progress in one native write wave.
            fn store_gsi_transition(
                &mut self,
                table: &::storage_types::BoundTableInfo,
                transition: $crate::maintenance::GsiTransition<'_, Vec<u8>>,
                progress: $crate::maintenance::ProgressWrite,
            ) -> () => guarded gsi::apply_gsi_transition(catalog, table, transition, progress);
        }
    };
}

pub trait GsiPort:
    CatalogAttempt + crate::TableUpdateTransaction + TtlPolicyAttempt + MaintenancePort
{
    const NATIVE_TTL_INDEX: bool = false;
    gsi_attempt_methods!([infrastructure_provider::declare_native_attempt_methods]());
}
