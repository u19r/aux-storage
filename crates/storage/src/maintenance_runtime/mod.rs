mod catalog;
mod runtime;

pub(crate) use runtime::{MaintenanceDriver, MaintenanceRuntime, SeededMaintenanceRuntime};

#[cfg(all(
    test,
    any(
        feature = "sqlite",
        feature = "turso",
        feature = "rocksdb",
        all(feature = "postgres", feature = "test-support"),
        feature = "foundationdb"
    )
))]
mod catalog_tests;

#[cfg(all(test, feature = "sqlite"))]
mod retention_tests;

#[cfg(all(test, feature = "sqlite"))]
mod stream_initialization_tests;
