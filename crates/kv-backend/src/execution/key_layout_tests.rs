use execution_provider::{
    execution_id::{ExecutionId, PendingId, RoutingKey},
    execution_port::{ExecutionKey, ExecutionPart},
    namespace::NamespaceId,
};

use super::key_layout::*;

#[test]
fn invocation_and_timer_embed_the_same_stamp() {
    let namespace = NamespaceId(7);
    let routing = RoutingKey(0x1200_0000_0000_0001);
    let pending = PendingId::Versionstamped(routing);
    let invocation = ExecutionKey::Invocation(namespace, pending, ExecutionPart::Record);
    let timer = ExecutionKey::Timer {
        namespace,
        id: pending,
        due_ms: 42,
        kind: 3,
        index: 9,
        generation: 4,
    };
    for key in [invocation, timer] {
        let bytes = record_key(&key).unwrap();
        let offset = stamp_offset(&key).unwrap();
        assert_eq!(&bytes[offset..offset + 10], &[255; 10]);
        assert_eq!(&bytes[offset + 10..offset + 16], &[0; 6]);
    }
    let known = PendingId::Known(ExecutionId::versionstamped(routing, [5; 10], 0));
    let key = record_key(&ExecutionKey::Timer {
        namespace,
        id: known,
        due_ms: 42,
        kind: 3,
        index: 9,
        generation: 4,
    })
    .unwrap();
    assert_eq!(&key[7..15], &42u64.to_be_bytes());
    assert_eq!(&key[39..], &[3, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0, 4]);
}

#[test]
fn given_single_chunk_when_joined_then_payload_uses_owned_buffer() {
    let head = vec![0, 1, 7, 8, 9];
    let payload = head.as_ptr().wrapping_add(2);
    let values = super::chunking::join_values(vec![(vec![1], head)]).unwrap();
    assert_eq!(values[0].as_ref(), &[7, 8, 9]);
    assert_eq!(values[0].as_ptr(), payload);
}

#[test]
fn given_pending_heartbeat_when_encoded_then_stamp_uses_global_key() {
    let pending = ExecutionKey::Heartbeat(None);
    assert_eq!(stamp_offset(&pending), Some(4));
    assert_eq!(
        record_key(&pending).unwrap(),
        [b"\x7fe/h".as_slice(), &[255; 10], &[0, 0]].concat()
    );
    let known = ExecutionKey::Heartbeat(Some(execution_provider::execution_id::NodeIncarnation(
        [7; 10],
    )));
    assert_eq!(stamp_offset(&known), None);
    assert_eq!(
        record_key(&known).unwrap(),
        [b"\x7fe/h".as_slice(), &[7; 10], &[0, 0]].concat()
    );
}

#[cfg(feature = "foundationdb")]
#[test]
fn execution_wakes_span_invocation_shards_without_entering_invocation_ranges() {
    use storage_common::wake::WakeSlot;
    use storage_types::WakeFamily;

    let mut keys = std::collections::BTreeSet::new();
    let mut counts = [0; 256];
    for slot in WakeSlot::all(WakeFamily::Execution) {
        let key = wake_key(slot.index());
        assert_eq!(key.len(), 8);
        let shard = usize::from(key[6]);
        counts[shard] += 1;
        if slot.index() < 256 {
            assert_eq!(counts[shard], 1);
        }
        let routing = RoutingKey(u64::from(u16::from_be_bytes([key[6], key[7]])) << 48);
        let id = PendingId::Known(ExecutionId::versionstamped(routing, [0; 10], 0));
        let prefix = invocation_prefix(NamespaceId(1), id);
        assert!(prefix.starts_with(&key));
        assert!(key.len() < prefix.len());
        assert!(keys.insert(key));
    }
    assert_eq!(counts, [16; 256]);
}
