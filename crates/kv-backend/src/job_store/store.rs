//! One scheduled-job implementation over either native KV driver.

use std::sync::Arc;

use bg_job_store::{
    ScheduledJobStore, ScheduledJobStoreConfig, backend::create_scheduled_job_store,
};
use bytes::Bytes;
use scheduled_bg_jobs::store::{StoreCapabilities, StoreKey};
use storage_provider::RawOrderedJobStoreError;
use storage_types::StorageResult;

use super::{commit, limits, range};
use crate::{
    KvAttempt, KvBackend, KvStore, ReadProtection, constants::JOB_DATA_PREFIX as DATA_PREFIX,
};

pub(crate) fn data_key(key: &[u8]) -> StorageResult<Vec<u8>> {
    let count = DATA_PREFIX
        .len()
        .checked_add(key.len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut physical = storage_types::try_vec_with_capacity(count)?;
    physical.extend_from_slice(DATA_PREFIX);
    physical.extend_from_slice(key);
    Ok(physical)
}

pub(crate) fn data_keys<'a>(
    keys: impl ExactSizeIterator<Item = &'a [u8]>,
) -> StorageResult<Vec<Vec<u8>>> {
    let mut physical = storage_types::try_vec_with_capacity(keys.len())?;
    for key in keys {
        physical.push(data_key(key)?);
    }
    Ok(physical)
}

pub(crate) struct KvRawOrderedJobStore<B> {
    pub(super) backend: Arc<B>,
    pub(super) capabilities: StoreCapabilities,
    pub(super) admission:
        std::sync::OnceLock<Arc<dyn storage_common::native_admission::NativeAdmission>>,
}

impl<B: KvBackend + 'static> bg_job_store::ScheduledJobStoreSource for KvStore<B> {
    fn scheduled_job_store(
        &self,
        config: ScheduledJobStoreConfig,
    ) -> StorageResult<ScheduledJobStore> {
        let capabilities = limits::capabilities(self.backend.as_ref(), config)?;
        let raw = KvRawOrderedJobStore {
            backend: Arc::clone(&self.backend),
            capabilities,
            admission: std::sync::OnceLock::new(),
        };
        Ok(create_scheduled_job_store(Arc::new(raw)))
    }
}

storage_provider::implement_native_job_store!(
    KvRawOrderedJobStore,
    KvBackend,
    range::read,
    [],
    attempt => commit::KvJobCommit { attempt }
);

impl<B: KvBackend + 'static> KvRawOrderedJobStore<B> {
    async fn load_one(&self, key: StoreKey) -> Result<Option<Bytes>, RawOrderedJobStoreError> {
        let value = self
            .read(move |attempt| {
                Box::pin(async move {
                    attempt
                        .get_admitted(
                            &data_key(key.as_bytes())?,
                            ReadProtection::Snapshot,
                            limits::point_allowance(1)?,
                        )
                        .await
                })
            })
            .await?;
        Ok(value.map(Bytes::from))
    }

    async fn load_points(
        &self,
        keys: &[StoreKey],
    ) -> Result<Vec<Option<Bytes>>, RawOrderedJobStoreError> {
        let physical = data_keys(keys.iter().map(StoreKey::as_bytes))?;
        let allowance = limits::point_allowance(keys.len())?;
        let values = self
            .read(move |attempt| {
                Box::pin(async move {
                    attempt
                        .get_batch_admitted(physical, ReadProtection::Snapshot, allowance)
                        .await
                })
            })
            .await?;
        let mut output = storage_types::try_vec_with_capacity(values.len())
            .map_err(storage_types::StorageError::from)?;
        output.extend(values.into_iter().map(|value| value.map(Bytes::from)));
        Ok(output)
    }
}
