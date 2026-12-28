use queue_provider::{
    MESSAGE_ID_LEN, MessageId, QueueDelivery, QueueIncarnation, QueueMessageBody, QueueMessageState,
};
use storage_types::{TimestampMillis, storage_serde};

use crate::{
    KvEntry, KvRangePage,
    constants::KV_VALUE_INLINE_TAG,
    queue_layout_audit::check_rows,
    queue_message::{body_key, due_keys, due_value},
    queue_message_row::StateRow,
    value_encoding::PreparedValue,
    value_layout::ChunkAddress,
};

fn inline(key: Vec<u8>, mut value: Vec<u8>) -> KvEntry {
    value.push(KV_VALUE_INLINE_TAG);
    KvEntry::new(key, value)
}

fn inventory() -> [KvRangePage; 5] {
    let mut pages = std::array::from_fn(|_| KvRangePage {
        entries: Vec::new(),
        more: false,
    });
    let incarnation = QueueIncarnation::new();
    let message_id = MessageId::from_bytes([7; MESSAGE_ID_LEN]);
    let at = TimestampMillis::from_timestamp;
    let state = QueueMessageState {
        incarnation,
        message_id,
        delivery: QueueDelivery::new("test", None, at(1), at(2), 0),
        inline_body: None,
    };
    let row = StateRow::Scheduled;
    pages[0].entries.push(inline(
        row.key(incarnation, message_id),
        row.encode(&state).unwrap(),
    ));
    let key = body_key(incarnation, message_id);
    let body = QueueMessageBody {
        body: storage_serde::incompressible_body(130_000, 1),
        message_attributes: None,
        trace_header: None,
    };
    let (head, chunks) = PreparedValue::prepare(storage_serde::to_bytes(&body).unwrap(), 100_000)
        .unwrap()
        .encode()
        .unwrap();
    let address = ChunkAddress::prepare(&key).unwrap();
    for (n, chunk) in chunks.into_iter().enumerate() {
        pages[2]
            .entries
            .push(KvEntry::new(address.chunk_key(n).unwrap(), chunk));
    }
    pages[1].entries.push(KvEntry::new(key, head));
    pages[3]
        .entries
        .extend(due_keys(&state).map(|key| inline(key, due_value(&state))));
    pages
}

#[test]
fn given_scheduled_message_when_a_physical_row_is_lost_or_stale_then_audit_fails() {
    let counts = check_rows(inventory()).unwrap();
    assert_eq!(
        (
            counts.scheduled,
            counts.bodies,
            counts.chunks,
            counts.indexes
        ),
        (1, 1, 2, 1)
    );
    for family in 0..4 {
        let mut pages = inventory();
        pages[family].entries.pop().unwrap();
        assert!(check_rows(pages).is_err());
    }
    let mut pages = inventory();
    pages[3].entries[0].value[0] ^= 1;
    assert!(check_rows(pages).is_err());
}

#[test]
fn given_same_id_in_ready_and_scheduled_rows_then_audit_fails() {
    let mut pages = inventory();
    let scheduled = &pages[0].entries[0];
    let mut key = StateRow::Ready.prefix().to_vec();
    key.extend_from_slice(
        scheduled
            .key
            .strip_prefix(StateRow::Scheduled.prefix())
            .unwrap(),
    );
    let mut value = vec![0; 18];
    value.extend_from_slice(b"test");
    pages[0].entries.push(inline(key, value));
    assert!(
        check_rows(pages)
            .unwrap_err()
            .to_string()
            .contains("duplicate queue message state")
    );
}
