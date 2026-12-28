use std::sync::Arc;

use storage_types::{BoundTableInfo, TransactGetItemsRequest};

use super::TransactGetPlan;

fn table(name: &str) -> Arc<BoundTableInfo> {
    let info = serde_json::from_value(serde_json::json!({
        "table_name": name,
        "table_status": "ACTIVE",
        "created_at": 0,
        "attribute_definitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "key_schema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "max_indexers": 0,
        "global_secondary_indexes": null,
        "table_size_bytes": 0,
        "item_count": 0,
        "stream_specification": null
    }))
    .expect("table info");
    Arc::new(BoundTableInfo {
        binding: Default::default(),
        info: Arc::new(info),
        history_id: 1_u32.into(),
    })
}

#[test]
fn given_interleaved_tables_when_binding_then_reads_share_the_original_table_observations() {
    let request: TransactGetItemsRequest = serde_json::from_value(serde_json::json!({
        "TransactItems": [
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "a"}}}},
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "b"}}}},
            {"Get": {"TableName": "users", "Key": {"pk": {"S": "a"}}}},
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "c"}}}},
            {"Get": {"TableName": "users", "Key": {"pk": {"S": "b"}}}}
        ]
    }))
    .expect("request");
    let plan = TransactGetPlan::try_from(request).expect("plan");
    let tokens = table("tokens");
    let users = table("users");
    let prepared = plan
        .bind([Ok(Arc::clone(&tokens)), Ok(Arc::clone(&users))].into_iter())
        .expect("bind");
    let reads = prepared.reads();
    assert_eq!(reads.len(), 5);
    assert!(std::ptr::eq(reads[0].0, tokens.as_ref()));
    assert!(std::ptr::eq(reads[1].0, tokens.as_ref()));
    assert!(std::ptr::eq(reads[2].0, users.as_ref()));
    assert!(std::ptr::eq(reads[3].0, tokens.as_ref()));
    assert!(std::ptr::eq(reads[4].0, users.as_ref()));
    assert!(reads[0].1 != reads[3].1);

    assert!(plan.bind([Ok(Arc::clone(&tokens))].into_iter()).is_err());
    assert!(plan.bind([Ok(users), Ok(tokens)].into_iter()).is_err());
}

fn pair(
    second_table: &str,
    first: serde_json::Value,
    second: serde_json::Value,
) -> TransactGetPlan {
    let request: TransactGetItemsRequest = serde_json::from_value(serde_json::json!({
        "TransactItems": [
            {"Get": {"TableName": "tokens", "Key": first}},
            {"Get": {"TableName": second_table, "Key": second}}
        ]
    }))
    .expect("request");
    TransactGetPlan::try_from(request).expect("plan")
}

#[test]
fn given_one_table_when_planning_binding_and_finishing_then_existing_buffers_suffice() {
    let request: TransactGetItemsRequest = serde_json::from_value(serde_json::json!({
        "TransactItems": [
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "left"}}}},
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "right"}}}}
        ]
    }))
    .expect("request");
    let tokens = table("tokens");
    let item = storage_types::WireItem::DynamoJson {
        data: br#"{"pk":{"S":"right"}}"#.to_vec(),
    };
    let items = storage_types::Exact::try_new(2, vec![None, Some(item)]).unwrap();
    let guard = alloc_counter::AllocationGuard::start(
        module_path!(),
        "transact_get_pair",
        file!(),
        line!(),
        None,
    );
    let plan = TransactGetPlan::try_from(request).expect("plan");
    let prepared = plan.bind([Ok(tokens)].into_iter()).expect("bind");
    let response = prepared.finish(items).expect("response");
    let report = guard.finish();
    assert_eq!(report.allocation_count, 0);
    assert_eq!(plan.table_names().len(), 1);
    assert_eq!(response.responses.len(), 2);
    assert!(response.responses[0].item.is_none());
    assert!(response.responses[1].item.is_some());
}

#[test]
fn given_the_same_key_when_table_names_differ_then_only_an_alias_is_a_duplicate() {
    let tokens = table("tokens");
    let key = serde_json::json!({"pk": {"S": "value"}});
    let aliases = pair(&tokens.info.table_arn(), key.clone(), key.clone());
    let error = aliases
        .bind([Ok(Arc::clone(&tokens))].into_iter())
        .err()
        .expect("the ARN refers to the same table");
    assert!(matches!(
        error.as_ref(),
        storage_types::StorageEnum::Validation { message, .. }
            if message == "Transaction request cannot include multiple operations on one item"
    ));
    let distinct = pair("users", key.clone(), key);
    assert!(
        distinct
            .bind([Ok(tokens), Ok(table("users"))].into_iter())
            .is_ok()
    );
}

#[test]
fn given_two_identical_invalid_keys_when_bound_then_both_schema_errors_precede_duplicates() {
    let key = serde_json::json!({"other": {"S": "value"}});
    let plan = pair("tokens", key.clone(), key);
    let error = plan
        .bind([Ok(table("tokens"))].into_iter())
        .err()
        .expect("schema mismatch");
    let storage_types::StorageEnum::TransactionCanceled { reasons } = error.as_ref() else {
        panic!("expected transaction cancellation");
    };
    assert_eq!(reasons.len(), 2);
    for reason in reasons {
        assert_eq!(
            reason.message.as_deref(),
            Some("The provided key element does not match the schema")
        );
    }
}

#[test]
fn given_equivalent_non_string_keys_when_bound_then_duplicate_detection_is_canonical() {
    for (kind, left, right) in [
        (
            storage_types::KeyAttributeType::N,
            serde_json::json!({"pk": {"N": "1"}}),
            serde_json::json!({"pk": {"N": "1.00"}}),
        ),
        (
            storage_types::KeyAttributeType::B,
            serde_json::json!({"pk": {"B": "YQ=="}}),
            serde_json::json!({"pk": {"B": "YQ"}}),
        ),
    ] {
        let mut tokens = table("tokens");
        let table = Arc::get_mut(&mut tokens).unwrap();
        Arc::get_mut(&mut table.info).unwrap().attribute_definitions[0].attribute_type = kind;
        let plan = pair("tokens", left, right);
        let error = plan
            .bind([Ok(tokens)].into_iter())
            .err()
            .expect("duplicate key");
        assert!(matches!(
            error.as_ref(),
            storage_types::StorageEnum::Validation { message, .. }
                if message == "Transaction request cannot include multiple operations on one item"
        ));
    }
}

#[test]
fn given_an_invalid_second_table_when_planning_then_the_validation_path_is_one_based() {
    let request: TransactGetItemsRequest = serde_json::from_value(serde_json::json!({
        "TransactItems": [
            {"Get": {"TableName": "tokens", "Key": {"pk": {"S": "a"}}}},
            {"Get": {"TableName": "bad!", "Key": {"pk": {"S": "b"}}}}
        ]
    }))
    .expect("request");
    let error = TransactGetPlan::try_from(request)
        .err()
        .expect("invalid name");
    assert!(matches!(
        error.as_ref(),
        storage_types::StorageEnum::RawValidation { message }
            if message.contains("Value 'bad!' at 'transactItems.2.member.get.tableName'")
    ));
}
