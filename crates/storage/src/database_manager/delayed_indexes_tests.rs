use storage_types::{
    AttributeDefinition, AttributeMap, AttributeValue, BillingMode, CreateGlobalSecondaryIndex,
    CreateTableRequest, EntityKey, IndexName, KeyAttributeType, KeySchemaElement, KeyType,
    Projection, ProjectionType, TableName,
};

use crate::{DatabaseManager, DeleteItemInput, PutItemInput, QueryIndexInput, QueryTableInput};

async fn fixture() -> (DatabaseManager, crate::DelayedIndexes, TableName) {
    let (db, indexes) = DatabaseManager::new_for_test_with_delayed_indexes()
        .await
        .unwrap();
    let table = TableName::new("delayed-index-fixture");
    let keys = |partition: &str, sort: &str| {
        vec![
            KeySchemaElement {
                attribute_name: partition.into(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: sort.into(),
                key_type: KeyType::Range,
            },
        ]
    };
    let mut request = CreateTableRequest::new(
        table.clone(),
        ["pk", "sk", "gpk", "gsk"]
            .into_iter()
            .map(|name| AttributeDefinition {
                attribute_name: name.into(),
                attribute_type: KeyAttributeType::S,
            })
            .collect(),
        keys("pk", "sk"),
        BillingMode::PayPerRequest,
    );
    request.global_secondary_indexes = Some(vec![CreateGlobalSecondaryIndex {
        index_name: IndexName::new("by_group"),
        key_schema: keys("gpk", "gsk"),
        projection: Projection {
            projection_type: Some(ProjectionType::All),
            non_key_attributes: None,
        },
        provisioned_throughput: None,
    }]);
    db.create_table(&request).await.unwrap();
    (db, indexes, table)
}

async fn put(db: &DatabaseManager, table: &TableName, group: Option<&str>, value: &str) {
    let mut item = AttributeMap::from_iter([
        ("pk".into(), AttributeValue::S("items".into())),
        ("sk".into(), AttributeValue::S("one".into())),
        ("value".into(), AttributeValue::S(value.into())),
    ]);
    if let Some(group) = group {
        item.insert("gpk", AttributeValue::S(group.into()));
        item.insert("gsk", AttributeValue::S("one".into()));
    }
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(item)
            .build(),
    )
    .await
    .unwrap();
}

async fn indexed(db: &DatabaseManager, table: &TableName, group: &str) -> Vec<AttributeMap> {
    db.query_index_map(
        QueryIndexInput::builder()
            .table_name(table.clone())
            .index_name(IndexName::new("by_group"))
            .key_condition_expression("gpk = :group")
            .expression_attribute_values(AttributeMap::from_iter([(
                ":group".into(),
                AttributeValue::S(group.into()),
            )]))
            .build(),
    )
    .await
    .unwrap()
    .items
}

#[tokio::test]
async fn given_delayed_indexes_when_item_moves_twice_then_old_projection_stays_until_ordered_release()
 {
    let (db, indexes, table) = fixture().await;
    put(&db, &table, Some("old"), "initial").await;
    assert_eq!(indexed(&db, &table, "old").await.len(), 1);
    indexes.pause().await;
    put(&db, &table, Some("middle"), "second").await;
    put(&db, &table, Some("new"), "latest").await;
    let key = EntityKey::pk_sk("items", "one").into_map();
    let current = db
        .get_item(table.clone(), key)
        .await
        .unwrap()
        .unwrap()
        .to_attribute_map()
        .unwrap();
    assert_eq!(
        current.get("value"),
        Some(&AttributeValue::S("latest".into()))
    );
    let strong = db
        .query_table_map(
            QueryTableInput::builder()
                .table_name(table.clone())
                .key_condition_expression("pk = :pk")
                .expression_attribute_values(AttributeMap::from_iter([(
                    ":pk".into(),
                    AttributeValue::S("items".into()),
                )]))
                .consistent_read(true)
                .build(),
        )
        .await
        .unwrap();
    assert_eq!(strong.items.len(), 1);
    assert_eq!(strong.items[0].get("value"), current.get("value"));
    assert_eq!(
        indexed(&db, &table, "old").await[0].get("value"),
        Some(&AttributeValue::S("initial".into()))
    );
    assert!(indexed(&db, &table, "middle").await.is_empty());
    assert!(indexed(&db, &table, "new").await.is_empty());
    indexes.release().await.unwrap();
    assert!(indexed(&db, &table, "old").await.is_empty());
    assert!(indexed(&db, &table, "middle").await.is_empty());
    assert_eq!(
        indexed(&db, &table, "new").await[0].get("value"),
        current.get("value")
    );
    put(&db, &table, Some("new"), "after-release").await;
    assert_eq!(
        indexed(&db, &table, "new").await[0].get("value"),
        Some(&AttributeValue::S("after-release".into()))
    );
}

#[tokio::test]
async fn given_delayed_indexes_when_index_key_is_removed_and_item_deleted_then_each_release_removes_real_rows()
 {
    let (db, indexes, table) = fixture().await;
    put(&db, &table, Some("group"), "initial").await;
    indexes.pause().await;
    put(&db, &table, None, "unindexed").await;
    assert_eq!(indexed(&db, &table, "group").await.len(), 1);
    indexes.release().await.unwrap();
    assert!(indexed(&db, &table, "group").await.is_empty());
    put(&db, &table, Some("group"), "restored").await;
    indexes.pause().await;
    db.delete_item(
        DeleteItemInput::builder()
            .table_name(table.clone())
            .key(EntityKey::pk_sk("items", "one").into_map())
            .build(),
    )
    .await
    .unwrap();
    assert!(
        db.get_item(table.clone(), EntityKey::pk_sk("items", "one").into_map())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(indexed(&db, &table, "group").await.len(), 1);
    indexes.release().await.unwrap();
    assert!(indexed(&db, &table, "group").await.is_empty());
}

#[tokio::test]
async fn given_two_native_instances_when_one_delays_an_insert_then_the_other_publishes_immediately()
{
    let (first, delayed, first_table) = fixture().await;
    let (second, _, second_table) = fixture().await;
    delayed.pause().await;
    put(&first, &first_table, Some("group"), "first").await;
    put(&second, &second_table, Some("group"), "second").await;
    assert!(indexed(&first, &first_table, "group").await.is_empty());
    assert_eq!(indexed(&second, &second_table, "group").await.len(), 1);
    delayed.release().await.unwrap();
    assert_eq!(indexed(&first, &first_table, "group").await.len(), 1);
}

#[tokio::test]
async fn given_delayed_indexes_when_transaction_is_rejected_then_release_never_publishes_its_item()
{
    use storage_types::{
        KeyAttributes, TransactConditionCheckRequest, TransactEncodeItem, TransactEncodePutRequest,
        TransactWriteItemsEncodeRequest, WireEntity, WireItem,
    };
    let (db, indexes, table) = fixture().await;
    indexes.pause().await;
    let item = AttributeMap::from_iter([
        ("pk".into(), AttributeValue::S("items".into())),
        ("sk".into(), AttributeValue::S("rejected".into())),
        ("gpk".into(), AttributeValue::S("group".into())),
        ("gsk".into(), AttributeValue::S("rejected".into())),
    ]);
    let key: KeyAttributes = EntityKey::pk_sk("items", "missing").into_map().into();
    assert!(
        db.transact_write_items_encode(TransactWriteItemsEncodeRequest {
            transact_items: vec![
                TransactEncodeItem {
                    put: Some(TransactEncodePutRequest {
                        table_name: table.clone(),
                        item: WireEntity::unindexed(WireItem::try_from(&item).unwrap()),
                        condition_expression: None,
                        expression_attribute_names: None,
                        expression_attribute_values: None,
                        return_values_on_condition_check_failure: None,
                    }),
                    ..Default::default()
                },
                TransactEncodeItem {
                    condition_check: Some(TransactConditionCheckRequest {
                        table_name: table.clone(),
                        key,
                        condition_expression: "attribute_exists(pk)".into(),
                        expression_attribute_names: None,
                        expression_attribute_values: None,
                        return_values_on_condition_check_failure: None,
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .is_err()
    );
    assert!(
        db.get_item(
            table.clone(),
            EntityKey::pk_sk("items", "rejected").into_map()
        )
        .await
        .unwrap()
        .is_none()
    );
    indexes.release().await.unwrap();
    assert!(indexed(&db, &table, "group").await.is_empty());
}

#[tokio::test]
async fn transactional_index_reads_reject_delayed_publication_until_release() {
    use storage_types::{
        QueryRequest, ReadSequenceConsistency, ReadSequenceNode, ReadSequenceNodeOperation,
        ReadSequenceRequest,
    };
    let (db, indexes, table) = fixture().await;
    let mut query = QueryRequest::new(table.clone(), "gpk = :group".into());
    query.index_name = Some(IndexName::new("by_group"));
    query.expression_attribute_values = Some(AttributeMap::from_iter([(
        ":group".into(),
        AttributeValue::S("group".into()),
    )]));
    let mut request = ReadSequenceRequest::new(vec![ReadSequenceNode::new(
        "members",
        ReadSequenceNodeOperation::Query(Box::new(query)),
    )]);
    request.read_consistency = ReadSequenceConsistency::Transactional;
    assert!(db.read_sequence(request.clone()).await.is_ok());
    indexes.pause().await;
    put(&db, &table, Some("group"), "member").await;
    assert!(db.read_sequence(request.clone()).await.is_err());
    let mut eventual = request.clone();
    eventual.read_consistency = ReadSequenceConsistency::Eventual;
    assert!(db.read_sequence(eventual).await.is_ok());
    indexes.release().await.unwrap();
    assert!(db.read_sequence(request).await.is_ok());
}
