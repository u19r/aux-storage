//! A physical read inventory. Results keep request order and contain raw value
//! heads.

use std::{
    num::{NonZeroU32, NonZeroUsize},
    ops::Range,
};

use storage_types::{NativeAttemptSettlement, StorageResult};

use crate::{
    AttemptMode, KvFaultProbe, KvRange, KvRangePage, ReadProtection,
    backend::copy_native_key,
    constants::PAGE_READ_BYTES,
    fault_injection::{observe_keys_read, observe_ranges_read},
    work_admission::NativeReadWork,
};

#[derive(Clone, Copy)]
pub enum RangeConflict {
    /// Protect through the last returned key, or the entire empty interval.
    UpToReturned,
}

pub enum NativeRead {
    Point {
        key: Vec<u8>,
        protection: ReadProtection,
    },
    Range {
        range: Range<Vec<u8>>,
        limit: NonZeroU32,
        byte_limit: NonZeroUsize,
        protection: ReadProtection,
    },
    RangeToFirst {
        range: Range<Vec<u8>>,
        limit: NonZeroU32,
        conflict: RangeConflict,
    },
}

pub enum NativeReadResult {
    Point(Option<Vec<u8>>),
    Range(KvRangePage),
}

impl NativeReadResult {
    pub(crate) fn observe(
        &self,
        probe: Option<&dyn KvFaultProbe>,
        settlement: &NativeAttemptSettlement,
    ) -> StorageResult<()> {
        let work = NativeReadWork::from(settlement);
        match self {
            Self::Point(value) => {
                let values = std::slice::from_ref(value);
                work.charge_values(values)?;
                observe_keys_read(probe, values);
            }
            Self::Range(page) => {
                let pages = std::slice::from_ref(page);
                work.charge_pages(pages)?;
                observe_ranges_read(probe, pages);
            }
        }
        Ok(())
    }
}

pub(crate) enum ReadRequest {
    Point {
        key: Vec<u8>,
        // Local writers already exclude conflicting updates.
        #[cfg(feature = "foundationdb")]
        protection: ReadProtection,
    },
    Range(KvRange),
}

pub(crate) fn prepare_reads(
    requests: &[NativeRead],
    mode: AttemptMode,
    settlement: &NativeAttemptSettlement,
) -> StorageResult<Vec<ReadRequest>> {
    let mut reads = storage_types::try_vec_with_capacity(requests.len())?;
    for request in requests {
        let (bounds, limit, bytes, protection) = match request {
            NativeRead::Point { key, protection } => {
                protection.validate(mode)?;
                NativeReadWork::from(settlement).charge_keys(std::slice::from_ref(key))?;
                reads.push(ReadRequest::Point {
                    key: copy_native_key(key)?,
                    #[cfg(feature = "foundationdb")]
                    protection: *protection,
                });
                continue;
            }
            NativeRead::Range {
                range,
                limit,
                byte_limit,
                protection,
            } => (range, *limit, *byte_limit, *protection),
            NativeRead::RangeToFirst { range, limit, .. } => {
                (range, *limit, PAGE_READ_BYTES, ReadProtection::Conflict)
            }
        };
        protection.validate(mode)?;
        let range = KvRange::forward(
            copy_native_key(&bounds.start)?,
            copy_native_key(&bounds.end)?,
            limit,
            bytes,
        );
        range.charge_work(settlement)?;
        reads.push(ReadRequest::Range(range));
    }
    Ok(reads)
}
