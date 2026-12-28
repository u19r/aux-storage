use alloc_counter::AllocationGuard;
use storage_types::{
    BatchGetItemResponse, ConsumedCapacity, QueryResponse, ReturnConsumedCapacity, ScanResponse,
    TableName, VecMap, WireItem,
};

use crate::item_page_response::{ItemPageResponse, into_json_bytes};

fn page(rows: usize, text: usize) -> Vec<WireItem> {
    (0..rows)
        .map(|row| {
            let text = "x".repeat(text);
            WireItem::dynamo_json(
                format!(r#"{{"pk":{{"S":"{row}"}},"text":{{"S":"{text}\\u0022é"}}}}"#).into_bytes(),
            )
        })
        .collect()
}

fn query(items: Option<Vec<WireItem>>) -> QueryResponse {
    let count = items.as_ref().map_or(3, Vec::len) as u32;
    QueryResponse {
        items,
        count,
        scanned_count: 7,
        last_evaluated_key: Some(serde_json::from_str(r#"{"pk":{"S":"last"}}"#).unwrap()),
        consumed_capacity: ConsumedCapacity::zero(
            Some(ReturnConsumedCapacity::Total),
            &TableName::new("items"),
            None,
        ),
    }
}

fn assert_matches_serde<R: ItemPageResponse + Clone>(response: R) {
    let expected = serde_json::to_value(&response).unwrap();
    let written = into_json_bytes(response).unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&written).unwrap(),
        expected
    );
}

#[test]
fn given_item_pages_when_written_then_the_json_is_what_serde_writes() {
    for rows in [0, 1, 3] {
        assert_matches_serde(query(Some(page(rows, 5))));
        assert_matches_serde(ScanResponse {
            items: Some(page(rows, 5)),
            count: 0,
            scanned_count: 0,
            last_evaluated_key: None,
            consumed_capacity: None,
        });
    }
    assert_matches_serde(query(None));
    let batch = |responses| BatchGetItemResponse {
        responses,
        unprocessed_keys: None,
        consumed_capacity: None,
    };
    assert_matches_serde(batch(None));
    assert_matches_serde(batch(Some(VecMap::from_iter([
        (TableName::new("full"), page(2, 5)),
        (TableName::new("empty"), Vec::new()),
    ]))));
}

#[test]
fn given_larger_pages_when_written_then_allocations_do_not_grow() {
    let allocations = |rows, text| {
        let response = query(Some(page(rows, text)));
        let guard = AllocationGuard::start(module_path!(), "item_page", file!(), line!(), None);
        std::hint::black_box(into_json_bytes(response).unwrap());
        guard.finish().allocation_count
    };
    // Row counts of equal width keep the other members the same length.
    assert_eq!(allocations(100, 10), allocations(900, 1_000));
}
