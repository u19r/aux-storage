//! One KV token key in the caller's protected transaction.

use storage_provider::{DynamoTransactWriteAttempt, ReceiptSlot, maintenance::TransactReceiptRow};
use storage_types::{StorageError, StorageResult};

use crate::{
    KvAttempt, KvMutation, KvRange, ReadProtection, catalog::KvCatalogAttempt,
    constants::TRANSACT_RECEIPT_PREFIX,
};

/// The receipt read of one TransactWriteItems observation.
#[derive(Default)]
pub(crate) enum ReceiptRead {
    #[default]
    None,
    /// The next item wave reads this physical key under conflict protection.
    Requested(Vec<u8>),
    Observed(Option<Vec<u8>>),
}

impl ReceiptRead {
    pub(crate) fn take_key(&mut self) -> Option<Vec<u8>> {
        match std::mem::take(self) {
            Self::Requested(key) => Some(key),
            other => {
                *self = other;
                None
            }
        }
    }

    pub(crate) fn install(&mut self, receipt: Option<Vec<u8>>) -> StorageResult<()> {
        let maximum = storage_provider::TRANSACT_RECEIPT_WRITE_BYTES;
        crate::KvValueAllowance::new(maximum, maximum)
            .require_value_bytes(receipt.as_ref().map_or(0, Vec::len))?;
        *self = Self::Observed(receipt);
        Ok(())
    }
}

impl<A: KvAttempt> DynamoTransactWriteAttempt for KvCatalogAttempt<'_, A> {
    async fn read_write_observations(
        &mut self,
        mut batch: storage_provider::WriteObservationBatch<'_>,
    ) -> StorageResult<storage_provider::WriteObservationBatchResult> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let Some(slot) = batch.receipt_key.take() else {
                return storage_provider::read_write_observations_default(catalog, batch).await;
            };
            catalog.receipt_read = ReceiptRead::Requested(physical_receipt_key(slot)?);
            let result = storage_provider::read_write_observations_default(catalog, batch).await;
            let receipt = std::mem::take(&mut catalog.receipt_read);
            let mut result = result?;
            result.receipt = Some(match receipt {
                ReceiptRead::Observed(receipt) => receipt,
                // Unconfirmed tables end the observation before any item wave.
                ReceiptRead::Requested(_) | ReceiptRead::None => {
                    catalog.read_transact_receipt(slot).await?
                }
            });
            Ok(result)
        })
    }

    async fn read_scheduled_jobs(
        &mut self,
        keys: &[scheduled_bg_jobs::store::StoreKey],
    ) -> StorageResult<Vec<Option<Vec<u8>>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let physical = crate::job_store::data_keys(
                keys.iter()
                    .map(scheduled_bg_jobs::store::StoreKey::as_bytes),
            )?;
            catalog
                .attempt
                .get_batch_admitted(
                    physical,
                    ReadProtection::Conflict,
                    crate::job_store::point_allowance(keys.len())?,
                )
                .await
        })
    }

    async fn read_transact_receipt(
        &mut self,
        slot: ReceiptSlot<'_>,
    ) -> StorageResult<Option<Vec<u8>>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let key = physical_receipt_key(slot)?;
            let protection = catalog.protection;
            let maximum = storage_provider::TRANSACT_RECEIPT_WRITE_BYTES;
            catalog
                .attempt
                .get_admitted(
                    &key,
                    protection,
                    crate::KvValueAllowance::new(maximum, maximum),
                )
                .await
        })
    }

    fn stage_transact_receipt(
        &mut self,
        slot: ReceiptSlot<'_>,
        receipt: Vec<u8>,
    ) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, sync {
            let mut changes = storage_types::try_vec_with_capacity(1)?;
            changes.push(match slot {
                ReceiptSlot::Request(token) => KvMutation::PutUnchunked {
                    key: receipt_key(token)?,
                    value: receipt,
                },
                ReceiptSlot::JobEffect(key) => KvMutation::PutUnchunked {
                    key: crate::job_store::data_key(key.as_bytes())?,
                    value: receipt,
                },
            });
            catalog.attempt.stage(changes)
        })
    }
}

fn physical_receipt_key(slot: ReceiptSlot<'_>) -> StorageResult<Vec<u8>> {
    match slot {
        ReceiptSlot::Request(token) => receipt_key(token),
        ReceiptSlot::JobEffect(key) => crate::job_store::data_key(key.as_bytes()),
    }
}

fn receipt_key(token: &str) -> StorageResult<Vec<u8>> {
    let count = TRANSACT_RECEIPT_PREFIX
        .len()
        .checked_add(token.len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut key = storage_types::try_vec_with_capacity(count)?;
    key.extend_from_slice(TRANSACT_RECEIPT_PREFIX);
    key.extend_from_slice(token.as_bytes());
    Ok(key)
}

/// Ordered receipt page after `after`. Receipts live under one prefix, so the
/// range starts just past the last token already scanned. The scan is a
/// snapshot, so new receipts do not conflict with the sweep; `delete_receipts`
/// reads each deleted key again under conflict.
pub(crate) async fn scan_receipts<A: KvAttempt>(
    attempt: &A,
    after: Option<&str>,
    limit: std::num::NonZeroU32,
) -> StorageResult<Vec<TransactReceiptRow>> {
    let mut begin = match after {
        Some(token) => receipt_key(token)?,
        None => TRANSACT_RECEIPT_PREFIX.to_vec(),
    };
    if after.is_some() {
        begin.push(0);
    }
    let mut end = TRANSACT_RECEIPT_PREFIX.to_vec();
    if let Some(last) = end.last_mut() {
        *last += 1;
    }
    let range = KvRange::forward(
        begin,
        end,
        limit,
        storage_provider::TRANSACT_RECEIPT_PAGE_BYTES,
    );
    // Receipts are never chunked: each is at most TRANSACT_RECEIPT_WRITE_BYTES.
    let maximum = std::num::NonZeroUsize::new(storage_provider::TRANSACT_RECEIPT_WRITE_BYTES)
        .ok_or_else(|| StorageError::internal("KV transact receipt bound is zero"))?;
    let page = attempt
        .scan_unchunked(range, ReadProtection::Snapshot, maximum)
        .await?;
    page.entries
        .into_iter()
        .map(|entry| {
            let token = entry
                .key
                .strip_prefix(TRANSACT_RECEIPT_PREFIX)
                .and_then(|token| std::str::from_utf8(token).ok())
                .ok_or_else(|| StorageError::internal("KV transact receipt key is invalid"))?
                .to_owned();
            Ok(TransactReceiptRow {
                token,
                receipt: entry.value,
            })
        })
        .collect()
}

/// Re-read each key under conflict protection and delete only receipts whose
/// bytes still equal the scanned bytes.
pub(crate) async fn delete_receipts<A: KvAttempt>(
    attempt: &mut A,
    receipts: &[TransactReceiptRow],
) -> StorageResult<()> {
    let keys = receipts
        .iter()
        .map(|row| receipt_key(&row.token))
        .collect::<StorageResult<Vec<_>>>()?;
    let current = attempt
        .get_batch(keys.clone(), ReadProtection::Conflict)
        .await?;
    let changes = keys
        .into_iter()
        .zip(current)
        .zip(receipts)
        .filter(|((_, stored), row)| stored.as_deref() == Some(row.receipt.as_slice()))
        .map(|((key, _), _)| KvMutation::DeleteUnchunked { key })
        .collect::<Vec<_>>();
    if changes.is_empty() {
        return Ok(());
    }
    attempt.stage(changes)
}
