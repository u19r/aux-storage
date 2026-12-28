//! Shared provider fixtures and native call counters for both contract suites.
//! Select a backend with just conformance. The default is in-memory SQLite.

#![cfg(any(
    feature = "sqlite",
    feature = "turso",
    feature = "rocksdb",
    feature = "postgres",
    feature = "foundationdb"
))]

pub mod commit_test_support;
pub mod native_census_test_support;
pub mod test_support;
pub mod transaction_test_support;
