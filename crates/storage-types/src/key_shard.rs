//! The one spread of a logical key over a fixed number of partition-key
//! buckets, for keys whose write rate would exceed one partition.
//!
//! A bucket is FNV-1a (64-bit) of the key's UTF-8 bytes modulo the bucket
//! count. Bucket numbers are persisted inside keys, so the hash, the modulo
//! and the label text never change for a given count.
//!
//! A newest-first list over sharded keys queries every bucket with the same
//! exclusive bound on the sort key, then keeps the newest `limit` rows of the
//! merged result ([`merge_newest_first`]). The next page's bound is the last
//! sort key returned. Sort keys must be unique across buckets (for example a
//! time key followed by the row id), so rows with equal timestamps keep a
//! total order.

use std::num::NonZeroU16;

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// FNV-1a 64-bit hash of `bytes`.
#[must_use]
pub const fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    let mut index = 0;
    while index < bytes.len() {
        hash ^= bytes[index] as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
        index += 1;
    }
    hash
}

/// The bucket of `key` among `count` buckets, in `0..count`.
#[must_use]
pub fn bucket(key: &str, count: NonZeroU16) -> u16 {
    let remainder = fnv1a64(key.as_bytes()) % u64::from(count.get());
    // The remainder is below `count`, which is a u16.
    u16::try_from(remainder).unwrap_or(u16::MAX)
}

/// Key text for `bucket`: at least two decimal digits, so buckets below 100
/// sort numerically.
#[must_use]
pub fn label(bucket: u16) -> String {
    format!("{bucket:02}")
}

/// Merge per-bucket pages, each already ordered newest first by `sort_key`,
/// and keep the newest `limit` rows. Rows with equal sort keys keep bucket
/// order.
#[must_use]
pub fn merge_newest_first<T>(
    bucket_pages: Vec<Vec<T>>,
    limit: usize,
    sort_key: impl Fn(&T) -> &str,
) -> Vec<T> {
    let mut rows = bucket_pages.into_iter().flatten().collect::<Vec<_>>();
    rows.sort_by(|left, right| sort_key(right).cmp(sort_key(left)));
    rows.truncate(limit);
    rows
}
