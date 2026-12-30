//! KV key layouts for GSI build records and materialized projections.

use sha2::{Digest as _, Sha256};
use storage_types::{BoundTableInfo, IndexName, ItemKey, StorageError, StorageResult};

use crate::{
    constants::GSI_RUNNABLE_FAMILY,
    table_key_layout::{TABLE_KEY_PREFIX_BYTES, TableSubFamily, table_key},
};

pub(super) fn entry_key(table_id: u32, index_id: u16, suffix: &[u8]) -> StorageResult<Vec<u8>> {
    table_key(
        table_id,
        TableSubFamily::GsiEntry,
        &[&index_id.to_be_bytes(), suffix],
    )
}

/// All entries of one index incarnation.
pub(crate) fn index_entry_prefix(table_id: u32, index_id: u16) -> StorageResult<Vec<u8>> {
    entry_key(table_id, index_id, &[])
}

type PartitionDigest = [u8; 32];

fn hash_partition(parts: &[&[u8]]) -> PartitionDigest {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}

pub(super) fn projection_suffix(
    table: &BoundTableInfo,
    key: &storage_backfill::GsiProjectionKey,
) -> StorageResult<Vec<u8>> {
    ordered_projection_suffix(&key.item_key(&table.info)?)
}

pub(crate) fn ordered_projection_key(
    table_id: u32,
    index_id: u16,
    key: &ItemKey,
) -> StorageResult<Vec<u8>> {
    // Native order and public continuation evidence use the same complete key.
    entry_key(table_id, index_id, &ordered_projection_suffix(key)?)
}

type PartitionPrefix =
    [u8; TABLE_KEY_PREFIX_BYTES + size_of::<u16>() + size_of::<PartitionDigest>()];

/// All probes have the same optional sort cutoff. Keep it once in the
/// exclusive end key and store the fixed-size partition prefixes together.
pub(crate) struct ProjectionPartitionProbe {
    pending: Vec<(PartitionPrefix, u64)>,
    end: Vec<u8>,
}

impl ProjectionPartitionProbe {
    pub(crate) fn try_new(
        table_id: u32,
        index_id: u16,
        partitions: &[String],
        upper: Option<&str>,
    ) -> StorageResult<Self> {
        let index = index_entry_prefix(table_id, index_id)?;
        let mut prefix = [0; size_of::<PartitionPrefix>()];
        prefix[..index.len()].copy_from_slice(&index);
        let mut pending = storage_types::try_vec_with_capacity(partitions.len())?;
        for (position, partition) in partitions.iter().enumerate() {
            let (length, bytes) = ItemKey::ordered_string_partition(partition)?;
            prefix[index.len()..].copy_from_slice(&hash_partition(&[&length, bytes]));
            pending.push((prefix, 1_u64 << position));
        }
        // Consume the smallest physical prefix from the back on each seek.
        pending.sort_unstable_by_key(|(prefix, _)| std::cmp::Reverse(*prefix));
        let (last, _) = pending
            .first()
            .ok_or_else(|| StorageError::internal("empty index probe"))?;
        let mut bound = last.to_vec();
        if let Some(value) = upper {
            ItemKey::append_scalar_index_sort(&mut bound, value.as_bytes());
        }
        let end = crate::range::prefix_upper_bound(&bound)
            .ok_or_else(|| StorageError::internal("GSI partition prefix has no upper bound"))?;
        Ok(Self { pending, end })
    }

    pub(crate) fn bounds(&self) -> Option<(&[u8], &[u8])> {
        let (first, _) = self.pending.last()?;
        Some((first, &self.end))
    }

    /// A key in a gap rules out earlier partitions. Only the partition
    /// containing the key can match, and only through the inclusive cutoff.
    pub(crate) fn consume_first_key(&mut self, key: &[u8]) -> StorageResult<u64> {
        let Some((begin, end)) = self.bounds() else {
            return Err(StorageError::internal("index probe has no remaining range"));
        };
        if key < begin || key >= end {
            return Err(StorageError::internal(
                "KV partition probe returned an out-of-range key",
            ));
        }
        // A bounded scalar ends in zero, so its successor stays entirely
        // within the sort suffix. An unbounded prefix has no suffix.
        let cutoff = self
            .end
            .get(size_of::<PartitionPrefix>()..)
            .filter(|s| !s.is_empty());
        let mut mask = 0;
        while let Some((prefix, bit)) = self.pending.last() {
            if prefix.as_slice() > key {
                break;
            }
            if let Some(tail) = key.strip_prefix(prefix.as_slice())
                && cutoff.is_none_or(|limit| tail < limit)
            {
                mask |= *bit;
            }
            self.pending.pop();
        }
        Ok(mask)
    }
}

pub(crate) fn ordered_projection_suffix(key: &ItemKey) -> StorageResult<Vec<u8>> {
    let word = compact_partition(key, key.sorted_storage_suffix()?)?;
    if word.len() > crate::constants::GSI_PROJECTION_SUFFIX_MAX_BYTES {
        return Err(StorageError::internal(
            "GSI ordered suffix exceeds its layout",
        ));
    }
    Ok(word)
}

pub(crate) fn ordered_projection_prefix(key: &ItemKey) -> StorageResult<Vec<u8>> {
    compact_partition(key, key.sorted_storage_prefix()?)
}

fn compact_partition(key: &ItemKey, encoded: Vec<u8>) -> StorageResult<Vec<u8>> {
    if key.index_id().is_none() {
        return Err(StorageError::internal("GSI physical key has no index"));
    }
    let partition = key.sorted_partition_suffix()?;
    let tail = encoded
        .strip_prefix(partition.as_slice())
        .ok_or_else(|| StorageError::internal("GSI partition encoding differs from full key"))?;
    let count = size_of::<PartitionDigest>()
        .checked_add(tail.len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut suffix = storage_types::try_vec_with_capacity(count)?;
    suffix.extend_from_slice(&hash_partition(&[&partition]));
    suffix.extend_from_slice(tail);
    Ok(suffix)
}

pub(crate) fn gsi_name_lock_key(table_id: u32, index: &IndexName) -> StorageResult<Vec<u8>> {
    table_key(
        table_id,
        TableSubFamily::GsiNameLock,
        &[index.as_ref().as_bytes()],
    )
}

/// A GSI incarnation is the table ID followed by its stable index ID.
pub(crate) fn index_incarnation(table_id: u32, index_id: u16) -> [u8; 6] {
    let mut bytes = [0; 6];
    bytes[..4].copy_from_slice(&table_id.to_be_bytes());
    bytes[4..].copy_from_slice(&index_id.to_be_bytes());
    bytes
}

pub(super) fn gsi_build_key(table_id: u32, index_id: u16) -> StorageResult<Vec<u8>> {
    table_key(
        table_id,
        TableSubFamily::GsiBuild,
        &[&index_id.to_be_bytes()],
    )
}

pub(crate) fn gsi_runnable_key(table_id: u32, index_id: u16) -> Vec<u8> {
    let mut key = Vec::with_capacity(7);
    key.push(GSI_RUNNABLE_FAMILY);
    key.extend_from_slice(&index_incarnation(table_id, index_id));
    key
}
