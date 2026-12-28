use std::num::NonZeroU16;

use crate::key_shard::{bucket, fnv1a64, label, merge_newest_first};

fn count(value: u16) -> NonZeroU16 {
    NonZeroU16::new(value).expect("non-zero test count")
}

#[test]
fn given_published_vectors_when_hashed_then_values_are_fnv1a64() {
    assert_eq!(fnv1a64(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a64(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a64(b"foobar"), 0x8594_4171_f739_67e8);
}

#[test]
fn given_keys_when_bucketed_then_golden_buckets_never_change() {
    let cases = [
        ("", 5, 5),
        ("a", 12, 4),
        ("example.com", 6, 6),
        ("tenant-42", 2, 2),
        ("user_123", 9, 1),
    ];
    for (key, of_sixteen, of_eight) in cases {
        assert_eq!(bucket(key, count(16)), of_sixteen, "{key}");
        assert_eq!(bucket(key, count(8)), of_eight, "{key}");
    }
    assert_eq!(bucket("anything", count(1)), 0);
}

#[test]
fn given_buckets_when_labelled_then_text_sorts_numerically() {
    assert_eq!(label(0), "00");
    assert_eq!(label(7), "07");
    assert_eq!(label(15), "15");
    assert!(label(9) < label(10));
}

#[test]
fn given_shard_pages_with_equal_timestamps_when_merged_then_pages_walk_every_row_once() {
    // Sort keys are a time component then the row id, newest first per shard.
    let shards = [
        vec!["0005#c", "0005#a", "0003#f"],
        vec!["0005#b", "0004#e", "0001#h"],
        vec!["0004#d", "0002#g"],
    ];
    let page = |after: Option<&str>| {
        let pages = shards
            .iter()
            .map(|shard| {
                shard
                    .iter()
                    .copied()
                    .filter(|sort_key| after.is_none_or(|after| *sort_key < after))
                    .take(3)
                    .collect::<Vec<_>>()
            })
            .collect();
        merge_newest_first(pages, 3, |sort_key: &&str| sort_key)
    };

    let first = page(None);
    assert_eq!(first, ["0005#c", "0005#b", "0005#a"]);
    let second = page(first.last().copied());
    assert_eq!(second, ["0004#e", "0004#d", "0003#f"]);
    let third = page(second.last().copied());
    assert_eq!(third, ["0002#g", "0001#h"]);
}
