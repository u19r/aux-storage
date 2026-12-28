//! Own complete native addresses before issuing any request from an inventory.
use storage_types::{StorageError, StorageResult};

use super::input_limits::NativeInputLimits;
use crate::{KvRange, constants::KV_VERSIONSTAMP_PLACEHOLDER};

pub(super) struct PreparedRange(pub(super) KvRange);

/// Each address in the batch is the common namespace followed by one
/// logical key. Their lengths already delimit the packed native addresses.
pub(super) struct PreparedPoints<'a> {
    keys: &'a [Vec<u8>],
    prefix_bytes: usize,
    bytes: Vec<u8>,
}

impl PreparedPoints<'_> {
    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        let mut remaining = self.bytes.as_slice();
        self.keys.iter().map(move |key| {
            let (address, rest) = remaining.split_at(self.prefix_bytes + key.len());
            remaining = rest;
            address
        })
    }
}

impl NativeInputLimits {
    pub(super) fn prepare_points<'a>(
        &self,
        keys: &'a [Vec<u8>],
    ) -> StorageResult<PreparedPoints<'a>> {
        let prefix_bytes = self.prefix.len();
        let mut total = 0usize;
        for key in keys {
            self.point(key)?;
            total = total
                .checked_add(prefix_bytes + key.len())
                .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        }
        let mut bytes = storage_types::try_vec_with_capacity(total)?;
        for key in keys {
            bytes.extend_from_slice(&self.prefix);
            bytes.extend_from_slice(key);
        }
        Ok(PreparedPoints {
            keys,
            prefix_bytes,
            bytes,
        })
    }

    pub(super) fn prepare_bounds(
        &self,
        begin: &[u8],
        end: &[u8],
    ) -> StorageResult<(Vec<u8>, Vec<u8>)> {
        self.range(begin, end)?;
        Ok((self.copy_key(begin)?, self.copy_key(end)?))
    }

    pub(super) fn prepare_range(&self, mut range: KvRange) -> StorageResult<PreparedRange> {
        self.range(&range.begin, &range.end)?;
        range.begin = self.prefix_key(range.begin)?;
        range.end = self.prefix_key(range.end)?;
        Ok(PreparedRange(range))
    }

    pub(super) fn prepare_ranges(&self, ranges: Vec<KvRange>) -> StorageResult<Vec<PreparedRange>> {
        ranges
            .into_iter()
            .map(|range| self.prepare_range(range))
            .collect()
    }

    pub(super) fn prefix_key(&self, mut key: Vec<u8>) -> StorageResult<Vec<u8>> {
        let logical_bytes = key.len();
        let bytes = self
            .prefix
            .len()
            .checked_add(logical_bytes)
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        key.try_reserve_exact(self.prefix.len())
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        key.resize(bytes, 0);
        key.copy_within(..logical_bytes, self.prefix.len());
        key[..self.prefix.len()].copy_from_slice(&self.prefix);
        Ok(key)
    }

    pub(super) fn logical_key<'a>(&self, physical: &'a [u8]) -> StorageResult<&'a [u8]> {
        physical
            .strip_prefix(self.prefix.as_ref())
            .ok_or_else(|| StorageError::internal("FoundationDB key escaped its subspace"))
    }

    fn copy_key(&self, key: &[u8]) -> StorageResult<Vec<u8>> {
        let bytes = self
            .prefix
            .len()
            .checked_add(key.len())
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        let mut physical = storage_types::try_vec_with_capacity(bytes)?;
        physical.extend_from_slice(&self.prefix);
        physical.extend_from_slice(key);
        Ok(physical)
    }

    pub(super) fn prepare_stamped_key(
        &self,
        change: crate::KvVersionstampedMutation,
    ) -> StorageResult<(Vec<u8>, Vec<u8>)> {
        self.versionstamped_key(&change)?;
        let offset = self
            .prefix
            .len()
            .checked_add(change.prefix.len())
            .and_then(|bytes| u32::try_from(bytes).ok())
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        let bytes = self
            .prefix
            .len()
            .checked_add(Self::versionstamped_key_bytes(&change)?)
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        let mut key = change.prefix;
        key.try_reserve_exact(bytes - key.len())
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        key = self.prefix_key(key)?;
        key.extend_from_slice(&KV_VERSIONSTAMP_PLACEHOLDER);
        key.extend_from_slice(&change.user_bytes);
        key.extend_from_slice(&change.suffix);
        key.extend_from_slice(&offset.to_le_bytes());
        Ok((key, change.value))
    }
}
