use std::sync::Arc;

use storage_types::{
    AttributeDefinition, AttributeValue, GlobalSecondaryIndex, IndexName, KeyAttributeType,
    KeySchemaElement, KeyType, MaxIndexers, Projection, ProjectionType, ScanTableRequest,
    StorageEnum, StorageResult, StoredTableInfo, StreamRetentionDuration, TableName, TableStatus,
    TimestampMillis, WireItem, context::WrappedError as _,
};

use super::{RangeReadPage, RangeReadPlan, RangeReadTarget, RangeReadiness};

fn table() -> Arc<StoredTableInfo> {
    Arc::new(StoredTableInfo {
        table_name: TableName::new("items"),
        table_status: TableStatus::Active,
        created_at: TimestampMillis::now(),
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: KeyAttributeType::S,
        }],
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        max_indexers: MaxIndexers::ZERO,
        global_secondary_indexes: None,
        table_size_bytes: 0,
        item_count: 0,
        stream_specification: None,
        dynamodb_identity: None,
        stream_enabled_at: None,
        table_stream_duration: StreamRetentionDuration::DEFAULT_TABLE_STREAM_DURATION,
        deletion_protection_enabled: false,
    })
}

fn keys_only_gsi_table() -> Arc<StoredTableInfo> {
    let mut table = (*table()).clone();
    table.attribute_definitions.push(AttributeDefinition {
        attribute_name: "gsi_pk".to_string(),
        attribute_type: KeyAttributeType::S,
    });
    table.global_secondary_indexes = Some(vec![GlobalSecondaryIndex {
        index_name: IndexName::new("gsi"),
        key_schema: vec![KeySchemaElement {
            attribute_name: "gsi_pk".to_string(),
            key_type: KeyType::Hash,
        }],
        projection: Projection {
            projection_type: Some(ProjectionType::KeysOnly),
            non_key_attributes: None,
        },
    }]);
    Arc::new(table)
}

#[test]
fn given_empty_source_when_finishing_page_then_progress_is_empty() {
    let result = RangeReadPage::<WireItem>::default().finish().unwrap();
    assert!(result.items.is_empty());
    assert_eq!(result.progress.evaluated_count, 0);
    assert_eq!(result.progress.evaluated_bytes, 0);
    assert!(result.progress.last_evaluated_key.is_none());
}

fn query_plan_with(
    target: RangeReadTarget,
    forward: bool,
    key: &str,
) -> StorageResult<RangeReadPlan> {
    let values = storage_types::AttributeMap::from_iter([(
        ":pk".to_string(),
        AttributeValue::S("a".to_string()),
    )]);
    let key_condition = storage_types::condition::CompiledCondition::compile_key_condition(
        key,
        None,
        Some(&values),
    )
    .map(Arc::new);
    RangeReadPlan::query(target, forward, key_condition)
}

fn query_target(index_name: Option<&str>, limit: u32) -> RangeReadTarget {
    RangeReadTarget {
        table_name: TableName::new("items"),
        index_name: index_name.map(IndexName::new),
        limit: Some(limit),
        start_token: None,
        consistent_read: false,
    }
}

fn query_plan(index_name: Option<&str>, key: &str) -> RangeReadPlan {
    query_plan_with(query_target(index_name, 1), true, key).unwrap()
}

#[test]
fn query_bind_validates_schema_before_native_execution() {
    query_plan(None, "pk = :pk")
        .bind(table(), RangeReadiness::BaseTable)
        .unwrap();
}

#[test]
fn query_bind_rejects_missing_index_before_native_readiness() {
    let error = query_plan(Some("missing"), "pk = :pk")
        .bind(table(), RangeReadiness::GsiPending)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not have the specified index: missing")
    );
}

#[test]
fn gsi_page_requires_native_readiness_evidence() {
    let request = ScanTableRequest {
        table_name: TableName::new("items"),
        index_name: Some(IndexName::new("gsi")),
        limit: Some(1),
        exclusive_start_key: None,
        consistent_read: false,
    };
    let plan = RangeReadPlan::try_from_scan(request).unwrap();
    let bound = plan
        .bind(keys_only_gsi_table(), RangeReadiness::GsiPending)
        .unwrap();
    let error = bound.page(100).unwrap_err();
    assert!(error.to_string().contains("Requested index is not ready"));
    let bound = bound.mark_gsi_published().unwrap();
    bound.page(100).unwrap();
}

#[test]
fn gsi_scan_uses_its_published_projection_without_base_hydration() {
    let request = ScanTableRequest {
        table_name: TableName::new("items"),
        index_name: Some(IndexName::new("gsi")),
        limit: Some(2),
        exclusive_start_key: None,
        consistent_read: false,
    };
    let plan = RangeReadPlan::try_from_scan(request).unwrap();
    let bound = plan
        .bind(keys_only_gsi_table(), RangeReadiness::GsiPublished)
        .unwrap();
    assert_eq!(
        bound.index.unwrap().projection.projection_type,
        Some(ProjectionType::KeysOnly)
    );
}

#[test]
fn bound_page_owns_cursor_limit_and_direction() {
    let plan = query_plan_with(query_target(None, 3), false, "pk = :pk").unwrap();
    let bound = plan.bind(table(), RangeReadiness::BaseTable).unwrap();
    let page = bound.page(100).unwrap();
    assert_eq!(page.budget.max_items, 3);
    assert!(!page.forward);
    assert!(page.start.is_none());
    assert!(page.condition.is_some());
}

#[test]
fn given_invalid_cursor_when_querying_then_key_validation_is_returned() {
    let mut target = query_target(None, 1);
    target.start_token = Some("invalid-token".to_string());
    let plan = query_plan_with(target, true, "pk = :pk").unwrap();
    let bound = plan.bind(table(), RangeReadiness::BaseTable).unwrap();
    let error = bound.page(100).unwrap_err();
    assert!(matches!(error.as_ref(), StorageEnum::KeyValidation(_)));
}

#[test]
fn given_invalid_cursor_when_scanning_then_key_validation_is_returned() {
    let request = ScanTableRequest {
        table_name: TableName::new("items"),
        index_name: None,
        limit: Some(1),
        exclusive_start_key: Some("invalid-token".to_string()),
        consistent_read: false,
    };
    let plan = RangeReadPlan::try_from_scan(request).unwrap();
    let bound = plan.bind(table(), RangeReadiness::BaseTable).unwrap();
    let error = bound.page(100).unwrap_err();
    assert!(matches!(error.as_ref(), StorageEnum::KeyValidation(_)));
}

#[test]
fn query_plan_on_gsi_rejects_consistent_read() {
    let mut target = query_target(Some("gsi"), 1);
    target.consistent_read = true;
    let plan = query_plan_with(target, true, "gsi_pk = :pk").unwrap();
    let missing = plan.bind(table(), RangeReadiness::GsiPending).unwrap_err();
    assert!(
        missing
            .to_string()
            .contains("The table does not have the specified index: gsi")
    );
    let error = plan
        .bind(keys_only_gsi_table(), RangeReadiness::GsiPublished)
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Consistent reads are not supported on global secondary indexes")
    );
}

#[test]
fn page_rejects_a_return_count_above_evaluated_count() {
    let error = RangeReadPage {
        items: vec![WireItem::dynamo_json(Vec::new())],
        progress: super::RangeReadProgress::default(),
        continuation: None,
    }
    .finish()
    .unwrap_err();
    assert!(matches!(
        error.to_enum(),
        StorageEnum::InternalServerError { message } if message.contains("evaluated")
    ));
}

#[test]
fn given_source_page_when_decoding_then_progress_and_cursor_are_preserved() {
    let wire = WireItem::try_from(&std::collections::HashMap::from([(
        "pk".to_string(),
        AttributeValue::S("source".to_string()),
    )]))
    .unwrap();
    let key = wire.item_key(&table(), &None).unwrap().unwrap();
    let bytes = u64::from(wire.logical_size().unwrap());
    let token = key.next_page_token().unwrap();
    let page = RangeReadPage {
        items: vec![wire],
        progress: super::RangeReadProgress {
            evaluated_count: 1,
            evaluated_bytes: bytes,
            last_evaluated_key: Some(key),
        },
        continuation: Some(token.clone()),
    }
    .finish()
    .unwrap();
    let decoded = page.try_map(WireItem::to_attribute_map).unwrap();
    assert_eq!(
        decoded.items[0].get("pk").unwrap().clone(),
        AttributeValue::S("source".to_string())
    );
    assert_eq!(decoded.progress.evaluated_count, 1);
    assert_eq!(decoded.progress.evaluated_bytes, bytes);
    assert_eq!(
        decoded
            .progress
            .last_evaluated_key
            .unwrap()
            .next_page_token()
            .unwrap(),
        token
    );
    assert_eq!(decoded.continuation, Some(token));
}

#[test]
fn given_inconsistent_source_progress_when_finishing_then_page_is_rejected() {
    for (count, bytes, key) in [(0, 1, None), (1, 0, None), (1, 1, None)] {
        let page = RangeReadPage {
            items: vec![(); count as usize],
            progress: super::RangeReadProgress {
                evaluated_count: count,
                evaluated_bytes: bytes,
                last_evaluated_key: key,
            },
            continuation: None,
        };
        assert!(matches!(
            page.finish().unwrap_err().to_enum(),
            StorageEnum::InternalServerError { .. }
        ));
    }
}

#[test]
fn given_query_comparisons_when_binding_bounds_then_endpoints_borrow_values_and_keep_inclusivity() {
    use std::ops::Bound;

    use super::RangeSortBounds;

    let mut table = (*table()).clone();
    table.attribute_definitions.push(AttributeDefinition {
        attribute_name: "sk".into(),
        attribute_type: KeyAttributeType::N,
    });
    table.key_schema.push(KeySchemaElement {
        attribute_name: "sk".into(),
        key_type: KeyType::Range,
    });
    let table = Arc::new(table);
    for (expression, expected) in [
        ("sk < :pk", (None, Some(false))),
        ("sk <= :pk", (None, Some(true))),
        ("sk > :pk", (Some(false), None)),
        ("sk >= :pk", (Some(true), None)),
        ("sk BETWEEN :pk AND :pk", (Some(true), Some(true))),
    ] {
        // Bounds borrow the checked scalar with its DynamoDB type.
        let values = storage_types::AttributeMap::from_iter([
            (":hash".to_string(), AttributeValue::S("partition".into())),
            (":pk".to_string(), AttributeValue::N("7".into())),
        ]);
        let condition = storage_types::condition::CompiledCondition::compile_key_condition(
            &format!("pk = :hash AND {expression}"),
            None,
            Some(&values),
        )
        .map(Arc::new);
        let plan = RangeReadPlan::query(query_target(None, 2), false, condition).unwrap();
        let bound = plan
            .bind(Arc::clone(&table), RangeReadiness::BaseTable)
            .unwrap();
        let page = bound.page(10).unwrap();
        let keys = bound.key_bounds(page.condition).unwrap().unwrap();
        assert_eq!(keys.partition, &AttributeValue::S("partition".into()));
        let (name, RangeSortBounds::Interval { lower, upper }) = keys.sort.unwrap() else {
            panic!("comparison did not produce interval bounds");
        };
        assert_eq!(name, "sk");
        let endpoint = |value| match value {
            Bound::Included(value) => {
                assert_eq!(value, &AttributeValue::N("7".into()));
                Some(true)
            }
            Bound::Excluded(value) => {
                assert_eq!(value, &AttributeValue::N("7".into()));
                Some(false)
            }
            Bound::Unbounded => None,
        };
        assert_eq!((endpoint(lower), endpoint(upper)), expected);
        assert!(!page.forward);
    }
}

#[test]
fn given_a_scan_when_binding_key_bounds_then_no_partition_is_required() {
    let plan = RangeReadPlan::try_from_scan(ScanTableRequest {
        table_name: TableName::new("items"),
        index_name: None,
        limit: Some(2),
        exclusive_start_key: None,
        consistent_read: false,
    })
    .unwrap();
    let bound = plan.bind(table(), RangeReadiness::BaseTable).unwrap();
    let page = bound.page(10).unwrap();
    assert!(bound.key_bounds(page.condition).unwrap().is_none());
}
