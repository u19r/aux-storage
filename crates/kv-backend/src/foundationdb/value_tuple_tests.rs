use foundationdb_tuple::{Bytes, Element, pack_into, unpack};

use super::value_tuple::{decode_head, encode_head};
use crate::table_key_layout::TableSubFamily;

#[test]
fn indexed_heads_skip_escaped_slots_and_reject_malformed_values() {
    let key = [
        crate::table_key_layout::TABLE_ROOT,
        0,
        0,
        0,
        1,
        TableSubFamily::Item as u8,
        1,
    ];
    let mut slots = vec![Element::Nil; storage_types::MAX_INDEXERS_CAPACITY as usize];
    for slot in [0, 1, slots.len() - 1] {
        slots[slot] = Element::Bytes(Bytes::from(&b"\0\x04U#\0x"[..]));
    }
    let mut value = foundationdb_tuple::pack(&slots);
    assert!(decode_head(&key, &value).is_err());
    pack_into(&(Bytes::from(&b"head\0"[..]),), &mut value);
    assert_eq!(decode_head(&key, &value).unwrap().as_ref(), b"head\0");
    value[0] = 2;
    assert!(decode_head(&key, &value).is_err());
}

#[test]
fn unrelated_values_keep_their_allocation() {
    let value = vec![1, 2, 3];
    let pointer = value.as_ptr();
    let encoded = encode_head(b"other", value).unwrap();
    assert_eq!(pointer, encoded.as_ptr());
}

#[test]
fn chunk_heads_have_all_mapper_slots_and_round_trip() {
    let mut key = vec![
        crate::table_key_layout::TABLE_ROOT,
        0,
        0,
        0,
        1,
        TableSubFamily::Item as u8,
    ];
    key.extend_from_slice(b"child");
    let mut head = Vec::new();
    head.extend_from_slice(&70000_u32.to_be_bytes());
    head.extend_from_slice(&2_u16.to_be_bytes());
    head.push(crate::constants::KV_VALUE_CHUNKED_TAG);
    let encoded = encode_head(&key, head.clone()).unwrap();
    let elements: Vec<Element<'_>> = unpack(&encoded).unwrap();
    assert_eq!(elements.len(), 33);
    assert!(
        elements[..32]
            .iter()
            .all(|slot| matches!(slot, Element::Nil))
    );
    assert_eq!(decode_head(&key, &encoded).unwrap().as_ref(), head);
}

#[test]
fn given_mapped_values_when_decoded_then_only_zero_escapes_need_ownership() {
    let key = crate::table_key_layout::table_prefix(7, TableSubFamily::GsiEntry);
    for head in [
        b"".as_slice(),
        b"payload",
        b"\0\0\xffa\0",
        b"\xff\xff",
        b"\0\xff\xff\0\0",
    ] {
        let mut value = vec![0; storage_types::MAX_INDEXERS_CAPACITY as usize];
        pack_into(&(Bytes::from(head),), &mut value);
        let decoded = decode_head(&key, &value).unwrap();
        assert_eq!(decoded.as_ref(), head);
        assert_eq!(
            matches!(decoded, std::borrow::Cow::Owned(_)),
            head.contains(&0)
        );
    }
}

#[test]
fn given_short_tuple_payloads_when_decoded_then_they_match_the_native_bytes_parser() {
    let key = crate::table_key_layout::table_prefix(9, TableSubFamily::Item);
    let slots = storage_types::MAX_INDEXERS_CAPACITY as usize;
    let mut value = vec![0; slots];
    // Enumerate byte strings containing markers, terminators, escapes and data.
    for len in 0..=6 {
        for mut pattern in 0..4_usize.pow(len) {
            value.truncate(slots);
            for _ in 0..len {
                value.push([0, 1, 0xff, b'x'][pattern % 4]);
                pattern /= 4;
            }
            let expected = unpack::<(Bytes<'_>,)>(&value[slots..]).ok();
            let actual = decode_head(&key, &value).ok();
            assert_eq!(
                actual,
                expected.map(|(bytes,)| bytes.0),
                "{:?}",
                &value[slots..]
            );
        }
    }
}
