use bytes::Bytes;
use execution_provider::{
    constants::CLAIM_JOURNAL_BYTES,
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, RoutingKey},
    execution_port::{ExecutionPart, ExecutionWrite},
    namespace::NamespaceId,
};

use super::journal::{GROUP_BYTES, GROUP_LIMIT, pack, read};
use crate::{
    KvMutation,
    range::{KvEntry, KvRangePage},
};

fn put(id: u8, position: u32, size: usize) -> ExecutionWrite {
    let address = ExecutionAddress {
        namespace: NamespaceId(3),
        id: ExecutionId {
            routing: RoutingKey(4),
            uuid: [id; 16],
        },
    };
    ExecutionWrite::Put(
        address.key(ExecutionPart::Journal(position)),
        Bytes::from(vec![position as u8; size]),
    )
}

fn group() -> KvEntry {
    let mut rest = vec![put(1, 2, 10), put(1, 3, 20)].into_iter();
    let Some(KvMutation::PutUnchunked { key, value }) = pack(&put(1, 1, 8), &mut rest).unwrap()
    else {
        panic!("expected packed group")
    };
    assert!(rest.next().is_none());
    KvEntry::new(key, value)
}

#[test]
fn groups_stop_at_gaps_other_owners_and_physical_limits() {
    for next in [put(1, 3, 5), put(2, 2, 5), put(1, 2, GROUP_BYTES)] {
        let mut rest = vec![next].into_iter();
        assert!(pack(&put(1, 1, 5), &mut rest).unwrap().is_none());
        assert_eq!(rest.len(), 1);
    }
    let mut rest = (2..=GROUP_LIMIT + 1)
        .map(|i| put(1, i, 2))
        .collect::<Vec<_>>()
        .into_iter();
    let Some(KvMutation::PutUnchunked { key, value }) = pack(&put(1, 1, 2), &mut rest).unwrap()
    else {
        panic!("expected group")
    };
    assert_eq!(rest.len(), 1);
    let page = KvRangePage {
        entries: vec![KvEntry::new(key, value)],
        more: true,
    };
    let values = read(page, 1, GROUP_LIMIT, true).unwrap();
    assert_eq!(values.len(), GROUP_LIMIT as usize);
    assert_eq!(values.last().unwrap().as_ref(), &[GROUP_LIMIT as u8; 2]);
}

#[test]
fn corrupt_group_or_missing_position_fails_the_read() {
    for offset in [2, 4, 5] {
        let mut entry = group();
        entry.value[offset] = 255;
        assert!(
            read(
                KvRangePage {
                    entries: vec![entry],
                    more: false
                },
                1,
                3,
                false
            )
            .is_err()
        );
    }
    let mut entry = group();
    entry.value.push(0);
    assert!(
        read(
            KvRangePage {
                entries: vec![entry],
                more: false
            },
            1,
            3,
            false
        )
        .is_err()
    );
    assert!(
        read(
            KvRangePage {
                entries: vec![group()],
                more: false
            },
            0,
            4,
            true
        )
        .is_err()
    );
}

#[test]
fn a_page_can_end_inside_a_group_and_resume_at_the_next_logical_entry() {
    let large = vec![8; CLAIM_JOURNAL_BYTES - 10];
    let mut key = group().key;
    key[31..].copy_from_slice(&0u32.to_be_bytes());
    let mut entries = super::chunking::split_value(key, &large)
        .unwrap()
        .into_iter()
        .map(|part| {
            let KvMutation::PutUnchunked { key, value } = part else {
                unreachable!()
            };
            KvEntry::new(key, value)
        })
        .collect::<Vec<_>>();
    entries.push(group());
    let values = read(
        KvRangePage {
            entries,
            more: false,
        },
        0,
        4,
        true,
    )
    .unwrap();
    assert_eq!(values.len(), 2);
    assert_eq!(values[0].as_ref(), large.as_slice());
    assert_eq!(values[1].as_ref(), &[1; 8]);
    let next = read(
        KvRangePage {
            entries: vec![group()],
            more: false,
        },
        2,
        2,
        true,
    )
    .unwrap();
    assert_eq!(next, [Bytes::from(vec![2; 10]), Bytes::from(vec![3; 20])]);
}

#[test]
fn group_frame_lengths_are_checked_before_partial_reads() {
    let mut rest = vec![put(1, 2, 400), put(1, 3, 400)].into_iter();
    let Some(KvMutation::PutUnchunked { key, value }) = pack(&put(1, 1, 400), &mut rest).unwrap()
    else {
        panic!("expected group")
    };
    assert_eq!(value.len(), 4 + 3 * (2 + 400));
    let page = |data| KvRangePage {
        entries: vec![KvEntry::new(key.clone(), data)],
        more: false,
    };
    assert_eq!(
        read(page(value.clone()), 2, 1, false).unwrap(),
        [Bytes::from(vec![2; 400])]
    );
    for len in [0u16, 1, 1207, u16::MAX] {
        let mut damaged = value.clone();
        damaged[4..6].copy_from_slice(&len.to_be_bytes());
        assert!(read(page(damaged), 1, 3, false).is_err());
    }
    assert!(read(page(value[..5].to_vec()), 1, 3, false).is_err());
}
