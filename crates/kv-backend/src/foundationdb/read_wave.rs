//! Point and forward range requests on a single native transaction.

use futures::{StreamExt as _, stream::FuturesUnordered};
use storage_types::StorageResult;

use super::{FoundationDbAttempt, error::map_operation_error, input_preparation::PreparedRange};
use crate::{
    KvAccessKind, KvWaveKind, NativeRead, NativeReadResult, RangeConflict, ReadProtection,
    constants::{FOUNDATIONDB_NATIVE_VALUE_BYTES, FOUNDATIONDB_PIPELINE_REQUESTS},
    fault_injection::{KvWaveScope, observe_reads},
    native_read::{ReadRequest, prepare_reads},
};

impl FoundationDbAttempt {
    pub(super) async fn read_wave(
        &self,
        requests: &[NativeRead],
    ) -> StorageResult<Vec<NativeReadResult>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let reads = self.prepare_wave(requests)?;
        let catalog = self.catalog_pipeline.take_request();
        let probe = self.fault_probe.as_deref();
        let wave = KvWaveScope::start(
            probe,
            KvWaveKind::ReadWave,
            reads.len() + usize::from(catalog),
        )
        .await?;
        let _permit = self.acquire_read().await?;
        let (result, version) = futures::future::join(self.dispatch(reads, catalog), async {
            if catalog {
                Some(self.read_metadata_version().await)
            } else {
                None
            }
        })
        .await;
        if let Some(version) = version {
            self.catalog_pipeline.record(version?);
        }
        let (values, rounds) = result?;
        KvWaveScope::finish(wave, rounds.saturating_sub(1));
        for (request, value) in requests.iter().zip(&values) {
            self.protect_range(request, value)?;
        }
        Ok(values)
    }

    async fn dispatch(
        &self,
        reads: Vec<ReadRequest>,
        catalog: bool,
    ) -> StorageResult<(Vec<NativeReadResult>, usize)> {
        let mut results = storage_types::try_vec_with_capacity(reads.len())?;
        results.resize_with(reads.len(), || None);
        let mut pending = reads.into_iter().enumerate();
        let mut active = FuturesUnordered::new();
        let issue = |(index, request), prior_pages| async move {
            let (value, pages) = self.read_one(request).await?;
            Ok::<_, storage_types::StorageError>((index, value, prior_pages + pages))
        };
        let capacity = FOUNDATIONDB_PIPELINE_REQUESTS - usize::from(catalog);
        for request in pending.by_ref().take(capacity) {
            active.push(issue(request, 0));
        }
        // Each replacement depends on the completed request and every page
        // of its predecessors. Independent slots do not add round trips.
        let mut rounds = usize::from(catalog);
        while let Some(result) = active.next().await {
            let (index, value, depth) = result?;
            results[index] = Some(value);
            rounds = rounds.max(depth);
            if let Some(next) = pending.next() {
                active.push(issue(next, depth));
            }
        }
        let values = results
            .into_iter()
            .map(|value| {
                value.ok_or_else(|| {
                    storage_types::StorageError::internal("missing read wave result")
                })
            })
            .collect::<StorageResult<Vec<_>>>()?;
        Ok((values, rounds))
    }

    fn prepare_wave(&self, requests: &[NativeRead]) -> StorageResult<Vec<ReadRequest>> {
        let mut reads = prepare_reads(requests, self.mode, &self.settlement)?;
        let probe = self.fault_probe.as_deref();
        for read in &mut reads {
            match read {
                ReadRequest::Point { key, protection } => {
                    self.input_limits.point(key)?;
                    observe_reads(
                        probe,
                        KvAccessKind::Read,
                        [key.as_slice()],
                        *protection != ReadProtection::Snapshot,
                    );
                    *key = self.input_limits.prefix_key(std::mem::take(key))?;
                }
                ReadRequest::Range(range) => {
                    self.input_limits.range(&range.begin, &range.end)?;
                    observe_reads(
                        probe,
                        KvAccessKind::ReadRange,
                        [range.begin.as_slice()],
                        false,
                    );
                    range.begin = self
                        .input_limits
                        .prefix_key(std::mem::take(&mut range.begin))?;
                    range.end = self
                        .input_limits
                        .prefix_key(std::mem::take(&mut range.end))?;
                }
            }
        }
        Ok(reads)
    }

    async fn read_one(&self, read: ReadRequest) -> StorageResult<(NativeReadResult, usize)> {
        self.settlement.require_open()?;
        let (value, pages) = match read {
            ReadRequest::Point { key, protection } => {
                let raw = self
                    .transaction
                    .get(&key, protection == ReadProtection::Snapshot)
                    .await
                    .map_err(map_operation_error)?;
                let mut allowance = crate::KvValueAllowance::new(
                    FOUNDATIONDB_NATIVE_VALUE_BYTES,
                    FOUNDATIONDB_NATIVE_VALUE_BYTES,
                );
                let value = self.copy_point(&key, raw.as_deref(), &mut allowance)?;
                (NativeReadResult::Point(value), 1)
            }
            ReadRequest::Range(range) => {
                // Explicit conflict ranges below must not include read-ahead
                // rows.
                let (page, count) = self.scan_prepared_range(PreparedRange(range), true).await?;
                (NativeReadResult::Range(page), count)
            }
        };
        value.observe(self.fault_probe.as_deref(), &self.settlement)?;
        Ok((value, pages))
    }

    fn protect_range(&self, request: &NativeRead, result: &NativeReadResult) -> StorageResult<()> {
        let NativeReadResult::Range(page) = result else {
            return Ok(());
        };
        let (bounds, last) = match request {
            NativeRead::Range {
                range, protection, ..
            } if *protection != ReadProtection::Snapshot => (range, None),
            NativeRead::RangeToFirst {
                range,
                conflict: RangeConflict::UpToReturned,
                ..
            } => (range, page.entries.last()),
            _ => return Ok(()),
        };
        if bounds.start >= bounds.end {
            return Ok(());
        }
        let (start, mut end) = self
            .input_limits
            .prepare_bounds(&bounds.start, last.map_or(&bounds.end, |entry| &entry.key))?;
        if last.is_some() {
            end.push(0);
        }
        observe_reads(
            self.fault_probe.as_deref(),
            KvAccessKind::ProtectRange,
            [bounds.start.as_slice()],
            true,
        );
        self.transaction
            .add_conflict_range(&start, &end, foundationdb::options::ConflictRangeType::Read)
            .map_err(map_operation_error)
    }
}
