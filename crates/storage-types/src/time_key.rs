//! The one key encoding for an instant inside a sort or partition key.
//!
//! Keys embed unix milliseconds as 20 decimal digits after flipping the sign
//! bit, so lexicographic order equals chronological order for every `i64`,
//! including instants before the epoch. The descending form orders newest
//! first.

use crate::TimestampMillis;

const SIGN_BIT: u64 = 1 << 63;
const WIDTH: usize = 20;

/// Ascending (oldest first) key text for `time`.
#[must_use]
pub fn sort_key(time: TimestampMillis) -> String {
    format!("{:0WIDTH$}", ordered_bits(time))
}

/// Descending (newest first) key text for `time`.
#[must_use]
pub fn descending_sort_key(time: TimestampMillis) -> String {
    format!("{:0WIDTH$}", !ordered_bits(time))
}

/// Reads key text written by [`sort_key`].
#[must_use]
pub fn parse_sort_key(key: &str) -> Option<TimestampMillis> {
    parse_digits(key).map(from_ordered_bits)
}

/// Reads key text written by [`descending_sort_key`].
#[must_use]
pub fn parse_descending_sort_key(key: &str) -> Option<TimestampMillis> {
    parse_digits(key).map(|bits| from_ordered_bits(!bits))
}

fn ordered_bits(time: TimestampMillis) -> u64 {
    time.timestamp_millis().cast_unsigned() ^ SIGN_BIT
}

fn from_ordered_bits(bits: u64) -> TimestampMillis {
    TimestampMillis::from_timestamp((bits ^ SIGN_BIT).cast_signed())
}

fn parse_digits(key: &str) -> Option<u64> {
    if key.len() != WIDTH || !key.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    key.parse::<u64>().ok()
}
