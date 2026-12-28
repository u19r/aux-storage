use serde_json::json;
use storage_types::{
    StreamRecord, SystemStreamCheckpoint, SystemStreamCheckpointToken, SystemStreamPosition,
    SystemStreamScope, TimestampMillis,
};

use super::{
    SystemStreamIssuedCheckpoint, SystemStreamLineage, SystemStreamPage, SystemStreamPageRequest,
    SystemStreamSplitChild, SystemStreamSplitDisposition, SystemStreamSplitOperationId,
    SystemStreamSplitRequest, SystemStreamSplitResult, SystemStreamTrimContinuation,
    SystemStreamTrimOperationId, SystemStreamTrimPageRequest, SystemStreamTrimPageResult,
};

fn scope() -> SystemStreamScope {
    SystemStreamScope::try_new("serialization", 1).unwrap()
}

#[test]
fn given_a_checked_page_when_serializing_then_wire_fields_and_checkpoint_bytes_are_preserved() {
    let checkpoint = SystemStreamCheckpoint::try_new(
        scope(),
        vec![SystemStreamPosition::try_new("shard", "lineage", "0").unwrap()],
    )
    .unwrap();
    let token =
        SystemStreamCheckpointToken::encode(&checkpoint, TimestampMillis::from_timestamp(0))
            .unwrap();
    let issued = SystemStreamIssuedCheckpoint::new(token.clone(), checkpoint.clone()).unwrap();
    assert_eq!(
        serde_json::to_value(&issued).unwrap(),
        json!({"token": token, "checkpoint": checkpoint.encode_state().unwrap()}),
    );
    let request = SystemStreamPageRequest::try_new(scope(), Some(token.clone()), 1).unwrap();
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        json!({"source_scope": scope(), "checkpoint": token, "limit": 1}),
    );
    let record = StreamRecord {
        cursor: None,
        source_table_name: Some(storage_types::TableName::new("table")),
        keys: Default::default(),
        sequence_number: "1".into(),
        item: None,
        system_position: Some(SystemStreamPosition::try_new("shard", "lineage", "1").unwrap()),
    };
    let page = SystemStreamPage::new(scope(), vec![record], issued, false).unwrap();
    let encoded = serde_json::to_value(&page).unwrap();
    assert_eq!(
        encoded,
        json!({
            "source_scope": scope(), "records": page.records(),
            "issued_checkpoint": page.issued_checkpoint(), "terminal": false,
        }),
    );
    let decoded: SystemStreamPage = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), encoded);
    let mut invalid = encoded;
    invalid["records"][0]["SourceTableName"] = json!(null);
    assert!(serde_json::from_value::<SystemStreamPage>(invalid).is_err());
    let mut invalid = serde_json::to_value(request).unwrap();
    invalid["limit"] = json!(0);
    assert!(serde_json::from_value::<SystemStreamPageRequest>(invalid).is_err());
}

#[test]
fn given_a_trim_continuation_when_serializing_then_bytes_move_through_checked_decoding() {
    let operation = SystemStreamTrimOperationId::new(&scope(), TimestampMillis::from_timestamp(10));
    let continuation =
        SystemStreamTrimContinuation::try_new(operation.clone(), 1, [1, 2, 3]).unwrap();
    let encoded = serde_json::to_value(&continuation).unwrap();
    assert_eq!(
        encoded,
        json!({"operation_id": operation, "sequence": 1, "bytes": [1, 2, 3]})
    );
    assert_eq!(
        serde_json::from_value::<SystemStreamTrimContinuation>(encoded.clone()).unwrap(),
        continuation
    );
    for (field, value) in [("sequence", json!(0)), ("bytes", json!([]))] {
        let mut invalid = encoded.clone();
        invalid[field] = value;
        assert!(serde_json::from_value::<SystemStreamTrimContinuation>(invalid).is_err());
    }
    let request = SystemStreamTrimPageRequest::try_new(
        scope(),
        TimestampMillis::from_timestamp(10),
        2,
        Some(continuation.clone()),
    )
    .unwrap();
    let encoded = serde_json::to_value(&request).unwrap();
    assert_eq!(
        encoded,
        json!({
            "scope": scope(), "cutoff_timestamp": TimestampMillis::from_timestamp(10),
            "page_limit": 2, "continuation": continuation,
        })
    );
    assert_eq!(
        serde_json::from_value::<SystemStreamTrimPageRequest>(encoded).unwrap(),
        request
    );
    let result = SystemStreamTrimPageResult::new_with_scan_progress(
        operation.clone(),
        1,
        2,
        Some(continuation),
    );
    let encoded = serde_json::to_value(&result).unwrap();
    assert_eq!(encoded["operation_id"], json!(operation));
    assert_eq!(
        serde_json::from_value::<SystemStreamTrimPageResult>(encoded.clone()).unwrap(),
        result
    );
    let mut invalid = encoded;
    invalid["scanned_records"] = json!(0);
    assert!(serde_json::from_value::<SystemStreamTrimPageResult>(invalid).is_err());
}

#[test]
fn given_a_split_when_serializing_then_typed_identifiers_keep_the_existing_wire_shape() {
    let parent = SystemStreamLineage::try_new("parent-shard", "parent", None, false).unwrap();
    let children = ["left", "right"].map(|id| {
        SystemStreamSplitChild::try_new(
            SystemStreamLineage::try_new(id, id, Some("parent".into()), false).unwrap(),
            1,
        )
        .unwrap()
    });
    let request = SystemStreamSplitRequest::try_new(
        scope(),
        parent,
        children,
        SystemStreamSplitOperationId::try_new("split").unwrap(),
    )
    .unwrap();
    let encoded = serde_json::to_value(&request).unwrap();
    assert_eq!(encoded["operation_id"], json!("split"));
    assert_eq!(
        encoded["parent"],
        json!({
            "shard_id": "parent-shard", "lineage_id": "parent", "parent_lineage_id": null, "sealed": false,
        })
    );
    assert_eq!(
        encoded["children"][0],
        json!({
            "lineage": {"shard_id": "left", "lineage_id": "left", "parent_lineage_id": "parent", "sealed": false},
            "initial_sequence": 1,
        })
    );
    assert_eq!(
        serde_json::from_value::<SystemStreamSplitRequest>(encoded.clone()).unwrap(),
        request
    );
    let mut invalid = encoded;
    invalid["children"][0]["initial_sequence"] = json!(0);
    assert!(serde_json::from_value::<SystemStreamSplitRequest>(invalid).is_err());
    let sealed = SystemStreamLineage::try_new("parent-shard", "parent", None, true).unwrap();
    let result =
        SystemStreamSplitResult::try_new(&request, sealed, SystemStreamSplitDisposition::Applied)
            .unwrap();
    let encoded = serde_json::to_value(&result).unwrap();
    assert_eq!(
        serde_json::from_value::<SystemStreamSplitResult>(encoded).unwrap(),
        result
    );
}
