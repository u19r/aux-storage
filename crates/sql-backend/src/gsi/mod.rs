//! GSI build records, binding readiness, and the TTL index build. User GSIs
//! use ordered projected rows; TTL retains its native metadata index.

mod catalog;
mod discovery;
mod read;
mod scan;
#[cfg(test)]
mod scan_tests;
mod sql_statements;
mod transaction;
mod transition;

pub(crate) use catalog::{initialize_gsi, register_gsi_builds};
pub(crate) use discovery::{read_candidate_binding, scan_build_candidates};
pub(crate) use scan::read_scan_source_page;
pub(crate) use sql_statements::index_state_statement;
pub(crate) use transition::apply_gsi_transition;
