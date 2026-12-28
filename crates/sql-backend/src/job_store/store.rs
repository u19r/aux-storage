//! One scheduled-job implementation over the three native SQL drivers.

use std::{num::NonZeroUsize, sync::Arc};

use bg_job_store::{
    ScheduledJobStore, ScheduledJobStoreConfig, backend::create_scheduled_job_store,
};
use bytes::Bytes;
use scheduled_bg_jobs::store::{StoreCapabilities, StoreKey};
use storage_common::point_results::PointPlacement;
use storage_provider::RawOrderedJobStoreError;
use storage_types::{StorageError, StorageResult};

use super::{commit, limits, range, sql_statements};
use crate::{
    ReadProtection, SqlAttempt, SqlBackend, SqlEngine, SqlStore, SqlValue,
    constants::SCHEDULED_JOB_POINT_READ_BYTES as POINT_READ_BYTES,
};

#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
pub(crate) async fn initialize<A: SqlAttempt>(
    attempt: &mut A,
    engine: SqlEngine,
) -> StorageResult<()> {
    for statement in sql_statements::schema(engine)? {
        attempt.execute(statement).await?;
    }
    Ok(())
}

pub(crate) struct SqlRawOrderedJobStore<B> {
    pub(super) backend: Arc<B>,
    pub(super) capabilities: StoreCapabilities,
    pub(super) admission:
        std::sync::OnceLock<Arc<dyn storage_common::native_admission::NativeAdmission>>,
    pub(super) engine: SqlEngine,
}

impl<B: SqlBackend + 'static> bg_job_store::ScheduledJobStoreSource for SqlStore<B> {
    fn scheduled_job_store(
        &self,
        config: ScheduledJobStoreConfig,
    ) -> StorageResult<ScheduledJobStore> {
        let raw = SqlRawOrderedJobStore {
            backend: Arc::clone(&self.backend),
            capabilities: limits::capabilities(self.backend.engine(), config)?,
            engine: self.backend.engine(),
            admission: std::sync::OnceLock::new(),
        };
        Ok(create_scheduled_job_store(Arc::new(raw)))
    }
}

storage_provider::implement_native_job_store!(
    SqlRawOrderedJobStore,
    SqlBackend,
    range::read,
    [engine],
    attempt => commit::SqlJobCommit { attempt, engine }
);

impl<B: SqlBackend + 'static> SqlRawOrderedJobStore<B> {
    async fn load_one(&self, key: StoreKey) -> Result<Option<Bytes>, RawOrderedJobStoreError> {
        Ok(self.load_points(&[key]).await?.into_iter().next().flatten())
    }

    async fn load_points(
        &self,
        keys: &[StoreKey],
    ) -> Result<Vec<Option<Bytes>>, RawOrderedJobStoreError> {
        let max_bytes = POINT_READ_BYTES
            .get()
            .checked_mul(keys.len())
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| {
                RawOrderedJobStoreError::Backend(StorageError::internal(
                    "scheduled job batch byte limit overflowed",
                ))
            })?;
        let statement = sql_statements::points(self.engine, keys.iter())?;
        let page = self
            .read(move |attempt| {
                Box::pin(async move {
                    attempt
                        .query(statement, ReadProtection::Snapshot, max_bytes)
                        .await
                })
            })
            .await?;
        decode_many(page, keys, |key| key, |value: &Bytes| Ok(value.clone()))
    }
}

pub(crate) fn decode_many<Key, Value: From<Vec<u8>>>(
    page: crate::SqlQueryPage,
    keys: &[Key],
    key_of: impl Fn(&Key) -> &StoreKey,
    copy: impl Fn(&Value) -> StorageResult<Value>,
) -> Result<Vec<Option<Value>>, RawOrderedJobStoreError> {
    if page.more || page.rows.len() > keys.len() {
        return Err(RawOrderedJobStoreError::Corrupt(
            "scheduled job batch bounds",
        ));
    }
    let mut values = storage_types::try_vec_with_capacity(keys.len())
        .map_err(storage_types::StorageError::from)?;
    values.resize_with(keys.len(), || None);
    for row in page.rows {
        let columns: [SqlValue; 2] =
            row.into_columns(|| RawOrderedJobStoreError::Corrupt("scheduled job batch row"))?;
        let [SqlValue::Blob(key), SqlValue::Blob(value)] = columns else {
            return Err(RawOrderedJobStoreError::Corrupt("scheduled job batch row"));
        };
        PointPlacement::new(keys, &mut values, |requested: &Key, _: &Value| {
            key_of(requested).as_bytes() == key
        })
        .place(Value::from(value), &copy)
        .map_err(|error| {
            if matches!(
                error.attempt_kind(),
                Some(
                    storage_types::AttemptKind::Capacity
                        | storage_types::AttemptKind::TransactionBytes
                )
            ) {
                RawOrderedJobStoreError::Backend(error)
            } else {
                RawOrderedJobStoreError::Corrupt("scheduled job batch association")
            }
        })?;
    }
    Ok(values)
}
