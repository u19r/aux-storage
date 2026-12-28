use std::collections::HashMap;

use storage_types::{
    AttributeDefinition, AttributeValue, AttributeValueRef, CreateTableRequest, ExprNameRef,
    ExprValueRef, KeyAttributeType, KeyRef, KeySchemaElement, KeyType, ReturnValuesOldNewUpdated,
    ScalarValueRef, TableName,
};

use crate::{DatabaseManager, DeleteItemInput, PutItemInput, UpdateItemInput};

async fn create_hash_table(db: &DatabaseManager, table_name: &TableName) {
    let request = CreateTableRequest::new(
        table_name.clone(),
        vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: KeyAttributeType::S,
        }],
        vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        storage_types::BillingMode::PayPerRequest,
    );
    db.create_table(&request).await.expect("create table");
}

#[tokio::test]
async fn update_item_ref_converts_lightweight_expression_refs_and_returns_updated_attributes() {
    let db = DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = TableName::new("write_ops_update_ref");
    create_hash_table(&db, &table_name).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table_name.clone())
            .item(HashMap::from([
                ("pk".to_string(), AttributeValue::S("item#1".to_string())),
                ("count".to_string(), AttributeValue::N("1".to_string())),
            ]))
            .build(),
    )
    .await
    .expect("put item");

    let response = db
        .update_item_ref(
            table_name.clone(),
            KeyRef::new("pk", ScalarValueRef::S("item#1"), None, None),
            "SET #count = :next".to_string(),
            Some("attribute_exists(pk)".to_string()),
            Some(&[ExprNameRef::new("#count", "count")]),
            Some(&[ExprValueRef::new(":next", AttributeValueRef::N("2"))]),
            Some(ReturnValuesOldNewUpdated::UpdatedNew),
        )
        .await
        .expect("update item");

    let attributes = response.attributes.expect("updated attributes");
    assert_eq!(
        attributes.get("count"),
        Some(&AttributeValue::N("2".to_string()))
    );
    let stored = db
        .get_item_decode::<_, storage_types::AttributeMap>(
            table_name,
            HashMap::from([("pk".to_string(), AttributeValue::S("item#1".to_string()))]),
        )
        .await
        .expect("read item")
        .expect("item exists");
    assert_eq!(
        stored.get("count"),
        Some(&AttributeValue::N("2".to_string()))
    );
}

#[tokio::test]
async fn update_item_ref_rejects_unused_expression_values_before_writing() {
    let db = DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = TableName::new("write_ops_update_ref_validation");
    create_hash_table(&db, &table_name).await;

    let error = db
        .update_item_ref(
            table_name,
            KeyRef::new("pk", ScalarValueRef::S("item#1"), None, None),
            "SET #count = :next".to_string(),
            None,
            Some(&[ExprNameRef::new("#count", "count")]),
            Some(&[
                ExprValueRef::new(":next", AttributeValueRef::N("2")),
                ExprValueRef::new(":unused", AttributeValueRef::N("3")),
            ]),
            Some(ReturnValuesOldNewUpdated::UpdatedNew),
        )
        .await
        .expect_err("unused expression value fails");

    assert!(format!("{error}").contains(":unused"));
}

#[tokio::test]
async fn manager_put_item_persists_through_shared_owner() {
    let db = DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = TableName::new("write_ops_gate_put");
    create_hash_table(&db, &table_name).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table_name.clone())
            .item(HashMap::from([
                ("pk".to_string(), AttributeValue::S("item#1".to_string())),
                (
                    "payload".to_string(),
                    AttributeValue::S("value".to_string()),
                ),
            ]))
            .build(),
    )
    .await
    .expect("put succeeds after open gate");
    let stored = db
        .get_item_decode::<_, storage_types::AttributeMap>(
            table_name,
            HashMap::from([("pk".to_string(), AttributeValue::S("item#1".to_string()))]),
        )
        .await
        .expect("read item")
        .expect("item exists");
    assert_eq!(
        stored.get("payload"),
        Some(&AttributeValue::S("value".to_string()))
    );
}

#[tokio::test]
async fn manager_update_item_persists_through_shared_owner() {
    let db = DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = TableName::new("write_ops_gate_update");
    create_hash_table(&db, &table_name).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table_name.clone())
            .item(HashMap::from([
                ("pk".to_string(), AttributeValue::S("item#1".to_string())),
                ("count".to_string(), AttributeValue::N("1".to_string())),
            ]))
            .build(),
    )
    .await
    .expect("seed put");
    db.update_item(
        UpdateItemInput::builder()
            .table_name(table_name.clone())
            .key(HashMap::from([(
                "pk".to_string(),
                AttributeValue::S("item#1".to_string()),
            )]))
            .update_expression("SET #count = :next".to_string())
            .expression_attribute_names(HashMap::from([(
                "#count".to_string(),
                "count".to_string(),
            )]))
            .expression_attribute_values(HashMap::from([(
                ":next".to_string(),
                AttributeValue::N("2".to_string()),
            )]))
            .build(),
    )
    .await
    .expect("update succeeds after open gate");
    let stored = db
        .get_item_decode::<_, storage_types::AttributeMap>(
            table_name,
            HashMap::from([("pk".to_string(), AttributeValue::S("item#1".to_string()))]),
        )
        .await
        .expect("read item")
        .expect("item exists");
    assert_eq!(
        stored.get("count"),
        Some(&AttributeValue::N("2".to_string()))
    );
}

#[tokio::test]
async fn manager_delete_item_persists_through_shared_owner() {
    let db = DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = TableName::new("write_ops_gate_delete");
    create_hash_table(&db, &table_name).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table_name.clone())
            .item(HashMap::from([(
                "pk".to_string(),
                AttributeValue::S("item#1".to_string()),
            )]))
            .build(),
    )
    .await
    .expect("seed put");
    db.delete_item(
        DeleteItemInput::builder()
            .table_name(table_name.clone())
            .key(HashMap::from([(
                "pk".to_string(),
                AttributeValue::S("item#1".to_string()),
            )]))
            .build(),
    )
    .await
    .expect("delete succeeds after open gate");
    let stored = db
        .get_item_decode::<_, storage_types::AttributeMap>(
            table_name,
            HashMap::from([("pk".to_string(), AttributeValue::S("item#1".to_string()))]),
        )
        .await
        .expect("read item");
    assert!(stored.is_none());
}

fn item(pairs: &[(&str, &str)]) -> storage_types::AttributeMap {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_string(), AttributeValue::S((*value).to_string())))
        .collect()
}

async fn read(db: &DatabaseManager, table: &TableName, pk: &str) -> storage_types::AttributeMap {
    db.get_item_decode::<_, storage_types::AttributeMap>(
        table.clone(),
        storage_types::KeyAttributes::from([("pk".into(), AttributeValue::S(pk.into()))]),
    )
    .await
    .expect("get")
    .expect("row")
}

#[tokio::test]
async fn given_a_blank_update_expression_when_updated_through_the_library_then_it_is_rejected() {
    for single_table_mode in [false, true] {
        let db = DatabaseManager::new_for_test_with_runtime_options(
            crate::DatabaseManagerRuntimeOptions::builder()
                .enable_single_table_mode(single_table_mode)
                .build(),
        )
        .await
        .expect("manager");
        let table = TableName::new("blank_update");
        create_hash_table(&db, &table).await;

        for expression in ["", "   "] {
            let result = db
                .update_item(
                    UpdateItemInput::builder()
                        .table_name(table.clone())
                        .key(storage_types::KeyAttributes::from([(
                            "pk".into(),
                            AttributeValue::S("missing".into()),
                        )]))
                        .update_expression(expression.to_string())
                        .build(),
                )
                .await;

            let error = result.expect_err("rejected").to_string();
            assert!(error.to_lowercase().contains("expression"), "{error}");
            let transaction = db
                .transact_write_items(storage_types::TransactWriteItemsRequest {
                    transact_items: vec![storage_types::TransactWriteItem {
                        put: None,
                        update: Some(
                            UpdateItemInput::builder()
                                .table_name(table.clone())
                                .key(storage_types::KeyAttributes::from([(
                                    "pk".into(),
                                    AttributeValue::S("missing".into()),
                                )]))
                                .update_expression(expression.to_string())
                                .build()
                                .try_into()
                                .expect("update"),
                        ),
                        delete: None,
                        condition_check: None,
                    }],
                    client_request_token: None,
                    return_consumed_capacity: None,
                    return_item_collection_metrics: None,
                })
                .await;
            assert!(transaction.is_err());
        }
        let stored = db
            .get_item(
                table,
                storage_types::KeyAttributes::from([(
                    "pk".into(),
                    AttributeValue::S("missing".into()),
                )]),
            )
            .await
            .expect("get");
        assert!(stored.is_none());
    }
}

#[tokio::test]
async fn given_occ_puts_when_an_item_exists_or_the_version_overflows_then_they_do_not_overwrite() {
    let db = DatabaseManager::new_for_test().await.expect("manager");
    let table = TableName::new("occ");
    create_hash_table(&db, &table).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(item(&[("pk", "plain"), ("payload", "original")]))
            .build(),
    )
    .await
    .expect("put");
    let replacement = item(&[("pk", "plain"), ("payload", "replacement")]);
    let is_condition_failure = |result: storage_types::StorageResult<_>| {
        let result: storage_types::StorageResult<storage_types::PutItemResponse> = result;
        matches!(
            result.expect_err("condition failure").as_ref(),
            storage_types::StorageEnum::ConditionalCheckFailed
        )
    };

    assert!(is_condition_failure(
        db.put_new(replacement.clone(), table.clone()).await
    ));
    assert_eq!(
        read(&db, &table, "plain").await,
        item(&[("pk", "plain"), ("payload", "original")])
    );
    db.put_update(replacement.clone(), table.clone(), None)
        .await
        .expect("unversioned item takes version 0");
    db.put_update(replacement.clone(), table.clone(), Some(0))
        .await
        .expect("advance");
    assert!(is_condition_failure(
        db.put_update(replacement.clone(), table.clone(), None)
            .await
    ));
    let error = db
        .put_update(replacement, table.clone(), Some(u64::MAX))
        .await
        .expect_err("overflow");
    assert!(matches!(
        error.as_ref(),
        storage_types::StorageEnum::Validation { .. }
    ));
    db.put_new(item(&[("pk", "new")]), table)
        .await
        .expect("absent item");
}

#[tokio::test]
async fn given_a_single_table_batch_write_aborts_when_echoed_then_unprocessed_items_are_the_callers()
 {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("echo.db");
    let budgets = std::array::from_fn(|class| {
        if class == storage_types::DeadlineClass::Transaction as usize {
            std::time::Duration::from_millis(200)
        } else {
            std::time::Duration::from_secs(10)
        }
    });
    let options = crate::DatabaseManagerRuntimeOptions::builder()
        .enable_database_jobs(false)
        .enable_single_table_mode(true)
        .attempt_deadlines(
            storage_types::AttemptDeadlines::try_new(budgets, std::time::Duration::from_secs(2))
                .expect("deadlines"),
        )
        .build();
    let mut config = super::test_database::immediate_sqlite_test_config();
    config.connection_string = Some(path.to_string_lossy().into_owned());
    let db = DatabaseManager::new_with_config_and_runtime_options(config, options)
        .await
        .expect("manager");
    let table = TableName::new("echo");
    create_hash_table(&db, &table).await;
    let request = |items: &[storage_types::AttributeMap]| storage_types::BatchWriteItemRequest {
        request_items: storage_types::VecMap::from_iter([(
            table.clone(),
            items
                .iter()
                .map(|item| storage_types::WriteRequest {
                    put_request: Some(storage_types::PutRequest {
                        item: storage_types::WireItem::try_from(item).expect("encode"),
                        indexers: None,
                    }),
                    delete_request: None,
                })
                .collect(),
        )]),
        return_consumed_capacity: None,
        return_item_collection_metrics: None,
    };
    db.batch_write_item(request(&[item(&[("pk", "warm")])]))
        .await
        .expect("warm");
    let mut timed = item(&[("pk", "timed")]);
    timed.insert("u_at", AttributeValue::N("7".into()));
    let sent = [item(&[("pk", "plain")]), timed];
    let holder = rusqlite::Connection::open(&path).expect("lock holder");
    holder.execute_batch("BEGIN IMMEDIATE").expect("lock");

    let response = db
        .batch_write_item(request(&sent))
        .await
        .expect("known abort");

    holder.execute_batch("ROLLBACK").expect("release");
    let echoed: Vec<storage_types::AttributeMap> = response
        .unprocessed_items
        .expect("unprocessed")
        .get(&table)
        .expect("table")
        .iter()
        .map(|write| {
            write
                .put_request
                .as_ref()
                .expect("put")
                .item
                .to_attribute_map()
                .expect("decode")
        })
        .collect();
    assert_eq!(echoed, sent);
}
