mod construction;
mod models;
mod native_store;
#[cfg(feature = "remote")]
pub use construction::connect_remote_scheduled_job_store;
pub(crate) use construction::{
    open_store, resolve_rocksdb_destination_path, resolve_sqlite_destination_path,
    resolve_turso_destination_path,
};
pub use models::InitializedStore;
#[cfg(feature = "remote")]
pub use models::RemoteScheduledJobStoreConfig;
pub(crate) use models::{MaintenanceRepositories, StoreKind};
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
pub(crate) mod models_test_support;
pub(crate) use native_store::NativeStore;

#[cfg(test)]
mod construction_tests;

#[cfg(all(test, feature = "rocksdb"))]
mod maintenance_tests;
