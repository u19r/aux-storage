use alloc_counter::AllocationGuard;
use async_trait::async_trait;
use storage_types::{
    AttributeValue, BatchGetItemRequest, BatchGetItemResponse, GetItemRequest, GetItemResponse,
    KeyAttributes, QueryRequest, QueryResponse, ReadSequenceNode, ReadSequenceNodeOperation,
    ReadSequenceRequest, StorageResult, TableName, WireItem, decode_read_sequence_token,
    encode_read_sequence_token,
};

use super::executor::read_sequence_with_reader;
use crate::{CachePublication, ReadSequenceStepReader};

struct Reader {
    calls: usize,
}

#[async_trait]
impl ReadSequenceStepReader for Reader {
    async fn get(
        &mut self,
        _request: GetItemRequest,
    ) -> StorageResult<(GetItemResponse, Option<CachePublication>)> {
        self.calls += 1;
        let response = GetItemResponse {
            item: Some(WireItem::DynamoJson {
                data: br#"{"value":{"S":"present"}}"#.to_vec(),
            }),
            consumed_capacity: None,
        };
        Ok((response, None))
    }

    async fn batch_get_once(
        &mut self,
        _request: BatchGetItemRequest,
    ) -> StorageResult<(BatchGetItemResponse, Vec<CachePublication>)> {
        unreachable!()
    }

    async fn query(
        &mut self,
        _request: QueryRequest,
    ) -> StorageResult<(
        QueryResponse,
        Option<Vec<KeyAttributes>>,
        Option<CachePublication>,
    )> {
        unreachable!()
    }
}

fn get(name: &str, key: &str) -> ReadSequenceNode {
    let get = GetItemRequest::new(
        TableName::new("items"),
        [("pk".to_owned(), AttributeValue::S(key.to_owned()))],
    );
    ReadSequenceNode::new(name, ReadSequenceNodeOperation::Get(Box::new(get)))
}

async fn read_bytes(key: &str) -> u64 {
    let request = ReadSequenceRequest::new(vec![get("root", key)]);
    let mut reader = Reader { calls: 0 };
    let guard = AllocationGuard::start(module_path!(), "complete_sequence", file!(), line!(), None);
    let (response, _) = read_sequence_with_reader(&mut reader, request, Default::default())
        .await
        .unwrap();
    let report = guard.finish();
    assert_eq!(reader.calls, 1);
    assert!(!response.partial);
    assert!(response.next_sequence_token.is_none());
    report.allocated_bytes
}

#[tokio::test]
async fn given_a_complete_read_when_the_key_grows_then_only_the_bound_get_needs_its_bytes() {
    let small = read_bytes("a").await;
    let large = read_bytes(&"a".repeat(1024)).await;
    // The reader consumes an owned Get. Neither planning nor continuation
    // handling should copy or serialize the key again on a complete read.
    assert!(large <= small + 1023, "small={small}, large={large}");
}

#[tokio::test]
async fn given_a_continuation_when_resuming_then_both_request_and_graph_must_match() {
    let mut request = ReadSequenceRequest::new(vec![get("first", "a"), get("second", "b")]);
    request.max_total_read_items = Some(1);
    request.outputs = Some(vec!["first".to_owned(), "second".to_owned()]);
    let mut reader = Reader { calls: 0 };
    let (first, _) = read_sequence_with_reader(&mut reader, request.clone(), Default::default())
        .await
        .unwrap();
    assert_eq!(first.nodes.len(), 1);
    assert_eq!(first.nodes[0].name, "first");
    assert!(first.partial);
    let raw = first.next_sequence_token.unwrap();
    let mut token = decode_read_sequence_token(&raw).unwrap();
    request.next_sequence_token = Some(raw);

    let mut changed = request.clone();
    changed.max_total_read_items = Some(2);
    assert!(
        read_sequence_with_reader(&mut reader, changed, Default::default())
            .await
            .is_err()
    );

    // Recompute token integrity so the metadata comparison rejects the token.
    token.metadata_digest.push('x');
    let mut stale = request.clone();
    stale.next_sequence_token = Some(encode_read_sequence_token(&token).unwrap());
    assert!(
        read_sequence_with_reader(&mut reader, stale, Default::default())
            .await
            .is_err()
    );
    assert_eq!(reader.calls, 1);

    let (second, _) = read_sequence_with_reader(&mut reader, request, Default::default())
        .await
        .unwrap();
    assert_eq!(second.nodes.len(), 1);
    assert_eq!(second.nodes[0].name, "second");
    assert!(!second.partial);
    assert!(second.next_sequence_token.is_none());
    assert_eq!(reader.calls, 2);
}
