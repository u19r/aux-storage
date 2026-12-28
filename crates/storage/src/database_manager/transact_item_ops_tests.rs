use std::collections::HashMap;

use storage_types::{
    AttributeDefinition, AttributeValue, BatchWriteItemRequest, CreateTableRequest,
    KeyAttributeType, KeySchemaElement, KeyType, PutRequest, TableName, TransactPutRequest,
    TransactWriteItem, TransactWriteItemsRequest, WireItem, WriteRequest,
};

async fn create_hash_table(db: &crate::DatabaseManager, table_name: &TableName) {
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

fn table(name: &str) -> TableName {
    TableName::new(name)
}

#[tokio::test]
async fn manager_batch_write_persists_through_shared_owner() {
    let db = crate::DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = table("gate_batch_write");
    create_hash_table(&db, &table_name).await;
    db.batch_write_item(BatchWriteItemRequest {
        request_items: HashMap::from([(
            table_name.clone(),
            vec![WriteRequest {
                put_request: Some(PutRequest {
                    item: WireItem::try_from(&HashMap::from([
                        ("pk".to_string(), AttributeValue::S("item#1".to_string())),
                        (
                            "payload".to_string(),
                            AttributeValue::S("value".to_string()),
                        ),
                    ]))
                    .expect("valid item"),
                    indexers: None,
                }),
                delete_request: None,
            }],
        )])
        .into(),
        return_consumed_capacity: None,
        return_item_collection_metrics: None,
    })
    .await
    .expect("batch write succeeds after open gate");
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
async fn manager_transact_write_persists_through_shared_owner() {
    let db = crate::DatabaseManager::new_for_test()
        .await
        .expect("create test database manager");
    let table_name = table("gate_transact_write");
    create_hash_table(&db, &table_name).await;
    db.transact_write_items(TransactWriteItemsRequest {
        transact_items: vec![TransactWriteItem {
            put: Some(TransactPutRequest {
                table_name: table_name.clone(),
                item: WireItem::try_from(&HashMap::from([
                    ("pk".to_string(), AttributeValue::S("item#1".to_string())),
                    (
                        "payload".to_string(),
                        AttributeValue::S("value".to_string()),
                    ),
                ]))
                .expect("valid item"),
                indexers: None,
                condition_expression: None,
                expression_attribute_names: None,
                expression_attribute_values: None,
                return_values_on_condition_check_failure: None,
            }),
            update: None,
            delete: None,
            condition_check: None,
        }],
        client_request_token: None,
        return_consumed_capacity: None,
        return_item_collection_metrics: None,
    })
    .await
    .expect("transact write succeeds after open gate");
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
async fn given_logical_item_operations_when_headers_are_returned_then_only_completed_work_is_counted()
 {
    use metrics_facade::{
        CostResponseHeaders, begin_request_cost_collection, finish_request_cost_collection,
    };
    use serde_json::json;
    use storage_types::{KeyAttributes, PutItemRequest, ScanRequest};

    let db = crate::DatabaseManager::new_for_test().await.unwrap();
    let name = "request_item_cost";
    let table = table(name);
    create_hash_table(&db, &table).await;
    db.stop_database_jobs_for_test().await.unwrap();
    let key = |id: &str| KeyAttributes::from([("pk".into(), AttributeValue::S(id.into()))]);
    let first = WireItem::try_from(&HashMap::from([
        ("pk".to_string(), AttributeValue::S("a".into())),
        ("description".to_string(), AttributeValue::S("東京".into())),
    ]))
    .unwrap();
    let first_size = first.payload_len() as u64;

    let (snapshot, read_bytes) = begin_request_cost_collection(None, || async {
        let put = PutItemRequest::new(table.clone(), first);
        db.put_item_request(put.clone()).await.unwrap();
        let mut refused = put;
        refused.condition_expression = Some("attribute_not_exists(pk)".into());
        assert!(
            db.put_item_request(refused)
                .await
                .unwrap_err()
                .is_conditional_write_contention()
        );

        assert!(
            db.get_item(table.clone(), key("missing"))
                .await
                .unwrap()
                .is_none()
        );
        let only = db.get_item(table.clone(), key("a")).await.unwrap().unwrap();
        let mut read_bytes = only.payload_len() as u64;
        db.batch_write_item(
            serde_json::from_value(json!({
                "RequestItems": {(name): [
                    {"PutRequest": {"Item": {"pk": {"S": "b"}}}},
                    {"PutRequest": {"Item": {"pk": {"S": "c"}}}}
                ]}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        let batch = db
            .batch_get_item(
                serde_json::from_value(json!({
                    "RequestItems": {(name): {"Keys": [
                        {"pk": {"S":"a"}}, {"pk": {"S":"b"}}, {"pk": {"S":"missing"}}
                    ]}}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        let returned = batch.responses.as_ref().unwrap();
        assert_eq!(returned.values().flatten().count(), 2);
        read_bytes += returned
            .values()
            .flatten()
            .map(|item| item.payload_len() as u64)
            .sum::<u64>();

        let transaction: TransactWriteItemsRequest = serde_json::from_value(json!({
            "TransactItems": [
                {"Update":{"TableName":name, "Key":{"pk":{"S":"b"}},
                    "UpdateExpression":"SET #v = :value",
                    "ExpressionAttributeNames":{"#v":"description"},
                    "ExpressionAttributeValues":{":value":{"S":"updated"}}}},
                {"Delete":{"TableName":name, "Key":{"pk":{"S":"c"}}}},
                {"ConditionCheck":{"TableName":name, "Key":{"pk":{"S":"a"}},
                    "ConditionExpression":"attribute_exists(pk)"}}
            ]
        }))
        .unwrap();
        db.transact_write_items(transaction.clone()).await.unwrap();
        let mut refused = transaction;
        refused.transact_items[2]
            .condition_check
            .as_mut()
            .unwrap()
            .condition_expression = "attribute_not_exists(pk)".into();
        assert!(
            db.transact_write_items(refused)
                .await
                .unwrap_err()
                .is_conditional_write_contention()
        );

        let result = db
            .transact_get_items(
                serde_json::from_value(json!({
                    "TransactItems": [
                        {"Get":{"TableName":name, "Key":{"pk":{"S":"b"}}}},
                        {"Get":{"TableName":name, "Key":{"pk":{"S":"c"}}}}
                    ]
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        read_bytes += result.responses[0].item.as_ref().unwrap().payload_len() as u64;
        assert!(result.responses[1].item.is_none());
        let scan = db.scan(ScanRequest::new(table.clone())).await.unwrap();
        let items = scan.items.unwrap();
        assert_eq!(items.len(), 2);
        read_bytes += storage_common::wire_items_payload_bytes(&items);

        let page = db
            .query_table(
                crate::QueryTableInput::builder()
                    .table_name(table.clone())
                    .key_condition_expression("pk = :pk")
                    .expression_attribute_values(storage_types::AttributeMap::from_iter([(
                        ":pk".into(),
                        AttributeValue::S("a".into()),
                    )]))
                    .consistent_read(true)
                    .build(),
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        read_bytes += page.items[0].payload_len() as u64;
        db.update_item_request(
            serde_json::from_value(json!({
                "TableName":name, "Key":{"pk":{"S":"a"}},
                "UpdateExpression":"SET #v = :value",
                "ExpressionAttributeNames":{"#v":"description"},
                "ExpressionAttributeValues":{":value":{"S":"changed"}}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
        db.delete_item(
            crate::DeleteItemInput::builder()
                .table_name(table.clone())
                .key(key("a"))
                .build(),
        )
        .await
        .unwrap();
        (
            finish_request_cost_collection(None, 0.0, None).await,
            read_bytes,
        )
    })
    .await;

    let mut headers = Default::default();
    CostResponseHeaders::from_snapshot(snapshot.clone()).write_to_headers(&mut headers);
    let parsed = CostResponseHeaders::read_from_headers(&headers).unwrap();
    let measured = parsed.snapshot();
    assert_eq!(measured.db_read_ops, 7);
    assert_eq!(measured.db_write_ops, 8);
    assert_eq!(measured.db_read_bytes, read_bytes);
    assert!(measured.db_write_bytes > first_size);
    assert_eq!(measured.db_calls, 13);
    assert_eq!(measured.db_serial_waves, measured.db_calls);
    assert_eq!(measured.db_max_parallelism, 1);
    let entries = &measured.storage_breakdown.entries;
    assert_eq!(measured.storage_breakdown, snapshot.storage_breakdown);
    let entry = |name: &str, kind: &str| {
        entries
            .iter()
            .find(|row| row.ddb_op == name && row.item_kind == kind)
            .unwrap()
    };
    assert_eq!(entry("put_item", "put").ops, 1);
    assert_eq!(entry("put_item", "put").bytes, first_size);
    assert_eq!(entry("batch_write_item", "put").ops, 2);
    assert_eq!(entry("transact_write_items", "condition_check").ops, 1);
    assert_eq!(entry("transact_write_items", "update").ops, 1);
    assert_eq!(entry("transact_write_items", "delete").ops, 1);
    assert_eq!(entry("get_item", "get").ops, 1);
    assert_eq!(entry("query_table", "query").ops, 1);
    assert_eq!(entry("scan_table", "scan").ops, 2);
}
