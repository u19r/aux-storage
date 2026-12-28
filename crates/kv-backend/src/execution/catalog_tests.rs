use execution_provider::{
    constants::VALUE_CHUNK_BYTES, execution_id::EndpointId, execution_port::ExecutionKey,
    namespace::NamespaceId,
};

use super::{
    chunking::{join_values, split_value},
    key_layout::{EXECUTION_ROOT, catalog_prefix, record_key},
};
use crate::KvMutation;

fn rows(value: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    split_value(vec![EXECUTION_ROOT, 1], value)
        .unwrap()
        .into_iter()
        .map(|write| match write {
            KvMutation::PutUnchunked { key, value } => (key, value),
            _ => panic!("chunk codec must produce raw puts"),
        })
        .collect()
}

#[test]
fn catalog_chunks_round_trip_empty_boundary_and_large_values() {
    for length in [
        0,
        1,
        VALUE_CHUNK_BYTES,
        VALUE_CHUNK_BYTES + 1,
        3 * VALUE_CHUNK_BYTES,
    ] {
        let value = vec![71; length];
        assert_eq!(
            join_values(rows(&value)).unwrap(),
            vec![bytes::Bytes::from(value)]
        );
    }
}

#[test]
fn missing_or_reordered_chunks_are_rejected() {
    let value = vec![12; 3 * VALUE_CHUNK_BYTES];
    let mut missing = rows(&value);
    missing.remove(1);
    assert!(join_values(missing).is_err());
    let mut reversed = rows(&value);
    reversed.swap(1, 2);
    assert!(join_values(reversed).is_err());
    assert!(join_values(vec![(vec![1], vec![0, 0])]).is_err());
}

#[test]
fn execution_catalog_keys_use_the_reserved_root_and_fixed_endpoint_shape() {
    let namespace = NamespaceId(9);
    let key = record_key(&ExecutionKey::Endpoint(namespace, EndpointId([7; 16]))).unwrap();
    assert_eq!(key.len(), 23);
    assert!(key.starts_with(&catalog_prefix(namespace, b'e')));
    assert_eq!(key[0], EXECUTION_ROOT);
    assert_ne!(
        catalog_prefix(namespace, b'e'),
        catalog_prefix(namespace, b's')
    );
    assert_ne!(
        catalog_prefix(namespace, b'e'),
        catalog_prefix(NamespaceId(10), b'e')
    );
    assert!(
        record_key(&ExecutionKey::Allocator)
            .unwrap()
            .starts_with(b"\x7fe/")
    );
}

#[test]
fn execution_root_does_not_overlap_existing_physical_families() {
    use crate::constants::*;
    let roots = [
        crate::table_key_layout::TABLE_ROOT,
        LOOKUP_FAMILY,
        TABLE_STREAM_FAMILY,
        KV_CHUNK_KEY_FAMILY[0],
        TABLE_RECLAIM_PREFIX[0],
        TABLE_ID_ALLOCATOR_KEY[0],
        QUEUE_NAME_PREFIX[0],
        PUBSUB_TOPIC_PREFIX[0],
        MESSAGE_PREFIX[0],
    ];
    assert!(roots.into_iter().all(|root| root != EXECUTION_ROOT));
}
