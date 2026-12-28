use std::{future::Future, panic::AssertUnwindSafe};

use futures::FutureExt as _;
use kv_backend::foundationdb::FoundationDbBackend;
use storage_provider::{FoundationDbSettings, StorageBackend, StorageConfig};
use storage_types::{StorageError, StorageResult};

use crate::{DatabaseManager, DatabaseManagerRuntimeOptions};

/// Parent-owned native test namespace. Child processes receive its
/// configuration; they never own deletion. The parent awaits every child before
/// scope cleanup.
pub struct FoundationDbTestScope {
    backend: FoundationDbBackend,
    settings: FoundationDbSettings,
}

impl FoundationDbTestScope {
    pub async fn try_new(cluster_file: String) -> StorageResult<Self> {
        let prefix = format!("tests/auxfn/{}", uuid::Uuid::new_v4());
        let backend =
            FoundationDbBackend::initialize(kv_backend::foundationdb::FoundationDbOptions {
                cluster_file: Some(&cluster_file),
                subspace_prefix: Some(prefix.as_bytes()),
                attempt_deadlines: storage_types::AttemptDeadlines::default(),
                ..Default::default()
            })
            .await?;
        Ok(Self {
            backend,
            settings: Self::native_settings(FoundationDbSettings {
                cluster_file: Some(cluster_file),
                subspace_prefix: Some(prefix),
                ..FoundationDbSettings::default()
            }),
        })
    }

    pub fn settings(&self) -> &FoundationDbSettings {
        &self.settings
    }

    /// Open a parent or child connection with the same writer-lifetime policy.
    /// Passing inherited settings grants no namespace deletion authority.
    pub async fn open_database(settings: FoundationDbSettings) -> StorageResult<DatabaseManager> {
        DatabaseManager::new_with_config_and_runtime_options(
            Self::config(settings),
            Self::runtime_options(),
        )
        .await
    }

    fn config(settings: FoundationDbSettings) -> StorageConfig {
        StorageConfig {
            initial_stream_lineages: None,
            backend_type: StorageBackend::FoundationDb,
            connection_string: None,
            file_path: None,
            sqlite: None,
            postgres: None,
            turso: None,
            rocksdb: None,
            foundationdb: Some(Self::native_settings(settings)),
            remote: None,
        }
    }

    fn runtime_options() -> DatabaseManagerRuntimeOptions {
        DatabaseManagerRuntimeOptions::builder()
            .enable_database_jobs(false)
            .build()
    }

    fn native_settings(mut settings: FoundationDbSettings) -> FoundationDbSettings {
        settings.cache_read_version_ms = 0;
        settings
    }

    /// Run the complete test body, including database construction, then clear
    /// the namespace. Panic unwinding drops body-owned writers before deletion.
    /// Cancellation and process termination require a surviving parent owner.
    pub async fn run<F>(&self, body: F) -> StorageResult<()>
    where F: Future<Output = ()> {
        let result = AssertUnwindSafe(body).catch_unwind().await;
        let cleanup = self.cleanup().await;
        match result {
            Ok(()) => cleanup,
            Err(panic) => {
                if let Err(error) = cleanup {
                    eprintln!("FoundationDB test namespace cleanup failed: {error}");
                }
                std::panic::resume_unwind(panic)
            }
        }
    }

    /// Idempotent deletion remains callable after an ambiguous commit result.
    pub async fn cleanup(&self) -> StorageResult<()> {
        self.backend.delete_namespace_keys().await?;
        if self.backend.namespace_has_keys().await? {
            return Err(StorageError::internal(
                "FoundationDB test namespace retains keys",
            ));
        }
        Ok(())
    }
}

#[cfg(feature = "foundationdb-counters")]
mod counters {
    use std::sync::{Arc, Mutex};

    use kv_backend::{KvAccess, KvAccessKind, KvFaultCall, KvFaultProbe, KvNativeEvent, KvStore};

    use super::{
        DatabaseManager, FoundationDbBackend, FoundationDbTestScope, StorageError, StorageResult,
    };

    /// Aggregate native work across attempts. No keys or item contents are
    /// retained.
    #[derive(Debug, Default, PartialEq, Eq)]
    pub struct FoundationDbReads {
        pub waves: usize,
        pub point_keys: usize,
        pub primary_points: usize,
        pub mapped_ranges: usize,
        pub mapped_children: usize,
        pub parent_key_bytes: usize,
        pub parent_value_bytes: usize,
        pub child_key_bytes: usize,
        pub child_value_bytes: usize,
        pub tuple_bytes: usize,
        pub returned_bytes: usize,
    }

    #[derive(Default)]
    pub struct FoundationDbReadCounters(Mutex<FoundationDbReads>);

    impl FoundationDbReadCounters {
        #[must_use]
        pub fn take(&self) -> FoundationDbReads {
            std::mem::take(
                &mut *self
                    .0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        }
    }

    impl KvFaultProbe for FoundationDbReadCounters {
        fn fail(&self, _: KvFaultCall) -> Option<StorageError> {
            None
        }

        fn observe(&self, event: KvNativeEvent) {
            let mut counts = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match event {
                KvNativeEvent::Wave { .. } => counts.waves += 1,
                KvNativeEvent::KeysRead { requested, .. } => counts.point_keys += requested,
                KvNativeEvent::MappedRangeRead {
                    children,
                    parent_key_bytes,
                    parent_value_bytes,
                    child_key_bytes,
                    child_value_bytes,
                    tuple_bytes,
                } => {
                    counts.mapped_ranges += 1;
                    counts.mapped_children += children;
                    counts.parent_key_bytes += parent_key_bytes;
                    counts.parent_value_bytes += parent_value_bytes;
                    counts.child_key_bytes += child_key_bytes;
                    counts.child_value_bytes += child_value_bytes;
                    counts.tuple_bytes += tuple_bytes;
                }
                KvNativeEvent::ReturnedData { bytes, .. } => counts.returned_bytes += bytes,
                _ => {}
            }
        }

        fn observe_access(&self, access: KvAccess<'_>) {
            if matches!(access.kind, KvAccessKind::Read)
                && kv_backend::key_family(access.key) == "item"
            {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .primary_points += 1;
            }
        }
    }

    impl FoundationDbTestScope {
        pub async fn open_counted_database(
            &self,
        ) -> StorageResult<(DatabaseManager, Arc<FoundationDbReadCounters>)> {
            let counts = Arc::new(FoundationDbReadCounters::default());
            let backend =
                FoundationDbBackend::initialize(kv_backend::foundationdb::FoundationDbOptions {
                    cluster_file: self.settings.cluster_file.as_deref(),
                    subspace_prefix: self.settings.subspace_prefix.as_deref().map(str::as_bytes),
                    ..Default::default()
                })
                .await?
                .with_fault_probe(counts.clone());
            let store =
                KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
                    .await?;
            let db = DatabaseManager::from_initialized_store(
                Self::config(self.settings.clone()),
                crate::InitializedStore::initialize_native(Arc::new(store)),
                Self::runtime_options(),
            )
            .await?;
            Ok((db, counts))
        }
    }
}

#[cfg(feature = "foundationdb-counters")]
pub use counters::{FoundationDbReadCounters, FoundationDbReads};
