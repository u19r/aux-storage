//! SQL statements for the GSI lowerer.

mod fill;
mod read;
mod schema;
mod write;

pub(crate) use fill::index_state_statement;
pub(super) use fill::ttl_metadata_statement;
pub(super) use read::{candidate_binding_statement, candidate_statement, scan_source_statement};
pub(super) use schema::gsi_schema;
pub(super) use write::{
    activate_ttl_statement, insert_build_statement, transition_state_statement,
};

#[cfg(test)]
mod write_tests;
