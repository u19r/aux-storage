//! Complete ordered SQL keys. Postgres uses bounded radix edges; SQLite and
//! Turso use their native overflow-capable B-trees.
mod key_layout;
#[cfg(test)]
mod key_layout_tests;
mod models;
mod postgres_write_sql;
mod projection;
mod query;
mod read;
mod reclaim;
mod sql_statements;
mod write;
#[cfg(test)]
mod write_tests;
pub(crate) use key_layout::{index_key, prefix_upper_bound};
pub(crate) use models::{OrderedPage, OrderedScope, OrderedWrite};
pub(crate) use projection::projection_writes;
pub(crate) use query::projection_range_statement;
pub(crate) use read::decode_page;
#[cfg(all(test, feature = "postgres"))]
pub(crate) use read::read_page;
pub(crate) use reclaim::delete_page;
pub(crate) use sql_statements::{
    OrderedRange, PrimaryPage, initialize_statements, partition_probe_statement,
    primary_page_statement, range_statement,
};
pub(crate) use write::{write_rows, write_statements};
