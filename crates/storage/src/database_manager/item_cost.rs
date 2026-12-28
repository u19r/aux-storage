//! Measure results from the admitted provider once, before typed decoding.
//! A missing item, a count-only query or an unprocessed key returns no bytes.
use storage_common::{attr_map_payload_bytes, record_read_cost, wire_items_payload_bytes};
use storage_types::{
    BatchGetItemResponse, GetStreamRecordsResponse, ReadSequenceInvocationPayload,
    ReadSequenceResponse, WireItem,
};

pub(super) fn returned_items(operation: &str, kind: &str, items: &[WireItem]) {
    record_read_cost(
        operation,
        kind,
        items.len(),
        wire_items_payload_bytes(items),
    );
}

pub(super) fn batch_get(operation: &str, batch: &BatchGetItemResponse) {
    let Some(tables) = &batch.responses else {
        return;
    };
    let mut count = 0;
    let mut bytes = 0;
    for items in tables.values() {
        count += items.len();
        bytes += wire_items_payload_bytes(items);
    }
    record_read_cost(operation, "get", count, bytes);
}

pub(super) fn stream_records(operation: &str, response: &GetStreamRecordsResponse) {
    let records = response.records();
    let bytes = records
        .iter()
        .filter_map(|record| record.item.as_ref())
        .map(attr_map_payload_bytes)
        .sum();
    record_read_cost(operation, "query", records.len(), bytes);
}

pub(super) fn sequence(response: &ReadSequenceResponse) {
    for invocation in response.nodes.iter().flat_map(|node| &node.invocations) {
        match &invocation.result {
            ReadSequenceInvocationPayload::Get(get) => {
                returned_items("read_sequence", "get", get.item.as_slice());
            }
            ReadSequenceInvocationPayload::BatchGet(batch) => batch_get("read_sequence", batch),
            ReadSequenceInvocationPayload::Query(query) => {
                returned_items(
                    "read_sequence",
                    "query",
                    query.items.as_deref().unwrap_or_default(),
                );
            }
        }
    }
}
