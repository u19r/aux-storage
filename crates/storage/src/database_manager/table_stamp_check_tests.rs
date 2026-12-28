use storage_types::{
    AttributeDefinition, AttributeMap, AttributeValue, BatchGetItemRequest, BatchWriteItemRequest,
    BillingMode, CreateGlobalSecondaryIndex, CreateTableRequest, DeleteItemRequest,
    DescribeStreamRequest, GetItemRequest, GetRecordsRequest, GetShardIteratorRequest, IndexName,
    KeyAttributeType, KeyAttributes, KeySchemaElement, KeyType, KeysAndAttributes,
    MAX_ITEM_SIZE_BYTES, Projection, ProjectionType, PutItemRequest, PutRequest, QueryRequest,
    QueryTableRequest, ReadSequenceNode, ReadSequenceNodeOperation, ReadSequenceRequest,
    ScanRequest, StorageEnum, StorageResult, StreamSpecification, StreamViewType, TableName,
    TransactGetItem, TransactGetItemsRequest, TransactGetRequest, TransactPutRequest,
    TransactUpdateRequest, TransactWriteItem, TransactWriteItemsRequest, VecMap, WireItem,
    WriteRequest, context::WrappedError as _,
};

use super::DatabaseManager;
use crate::{AdmissionClass, DatabaseManagerRuntimeOptions, PutItemInput, UpdateItemInput};

const INDEX: &str = "by_group";

async fn manager(single_table_mode: bool) -> DatabaseManager {
    DatabaseManager::new_for_test_with_runtime_options(
        DatabaseManagerRuntimeOptions::builder()
            .enable_single_table_mode(single_table_mode)
            .build(),
    )
    .await
    .expect("database manager")
}

fn string_key(name: &str) -> (AttributeDefinition, KeySchemaElement) {
    (
        AttributeDefinition {
            attribute_name: name.to_string(),
            attribute_type: KeyAttributeType::S,
        },
        KeySchemaElement {
            attribute_name: name.to_string(),
            key_type: KeyType::Hash,
        },
    )
}

/// A `pk`/`sk` table with a stream and an ALL-projected `group` index, like
/// an aux-fn tenant table. Returns its stream ARN.
async fn create_entity_table(db: &DatabaseManager, table: &TableName) -> String {
    let (pk, pk_schema) = string_key("pk");
    let (sk, mut sk_schema) = string_key("sk");
    let (group, group_schema) = string_key("group");
    sk_schema.key_type = KeyType::Range;
    let mut request = CreateTableRequest::new(
        table.clone(),
        vec![pk, sk, group],
        vec![pk_schema, sk_schema],
        BillingMode::PayPerRequest,
    );
    request.stream_specification = Some(StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(StreamViewType::NewAndOldImages),
    });
    request.global_secondary_indexes = Some(vec![CreateGlobalSecondaryIndex {
        index_name: IndexName::new(INDEX),
        key_schema: vec![group_schema],
        projection: Projection {
            projection_type: Some(ProjectionType::All),
            non_key_attributes: None,
        },
        provisioned_throughput: None,
    }]);
    db.create_table(&request).await.expect("create table");
    db.describe_table(storage_types::DescribeTableRequest {
        table_name: table.clone(),
    })
    .await
    .expect("describe created table")
    .table
    .latest_stream_arn
    .expect("stream ARN")
}

fn attributes(pairs: &[(&str, &str)]) -> AttributeMap {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_string(), AttributeValue::S((*value).to_string())))
        .collect()
}

/// A row with `extra` string attributes; a `_tn` entry names the table whose
/// binary stamp the row carries.
fn row(sk: &str, extra: &[(&str, &str)]) -> AttributeMap {
    let mut item = attributes(&[("pk", "P"), ("sk", sk), ("group", "g")]);
    for (name, value) in extra {
        let value = if *name == "_tn" {
            storage_types::table_stamp::stamp_value(&TableName::new(*value))
        } else {
            AttributeValue::S((*value).to_string())
        };
        item.insert(*name, value);
    }
    item
}

fn key(sk: &str) -> KeyAttributes {
    KeyAttributes::from([
        ("pk".into(), AttributeValue::S("P".into())),
        ("sk".into(), AttributeValue::S(sk.into())),
    ])
}

/// Writes past the manager's envelope, as a raw restore or copy would.
async fn plant(db: &DatabaseManager, table: &TableName, item: AttributeMap) {
    let request = PutItemRequest::new(table.clone(), WireItem::try_from(&item).expect("encode"));
    db.run_dynamo_admitted("default", AdmissionClass::Write, |dynamo| async move {
        dynamo.put_item(request).await
    })
    .await
    .expect("plant row");
}

async fn stored(db: &DatabaseManager, table: &TableName, sk: &str) -> AttributeMap {
    db.get_item_decode::<_, AttributeMap>(table.clone(), key(sk))
        .await
        .expect("read")
        .expect("row exists")
}

/// Reads past the manager's check, which strips the stamp.
async fn raw_stored(db: &DatabaseManager, table: &TableName, sk: &str) -> AttributeMap {
    let request = GetItemRequest::new(table.clone(), key(sk));
    db.run_dynamo_admitted("default", AdmissionClass::PointRead, |dynamo| async move {
        dynamo.get_item(request).await
    })
    .await
    .expect("raw read")
    .item
    .expect("row exists")
    .to_attribute_map()
    .expect("decode")
}

fn stamp_of(item: &AttributeMap) -> Option<&AttributeValue> {
    item.get("_tn")
}

fn table_stamp(table: &TableName) -> Option<AttributeValue> {
    Some(storage_types::table_stamp::stamp_value(table))
}

fn assert_internal<T>(result: StorageResult<T>, entry: &str) {
    match result {
        Ok(_) => panic!("{entry} accepted a row stamped for another table"),
        Err(error) => assert!(
            error.to_string().contains("table") || error.to_string().contains("stamp"),
            "{entry}: {error}"
        ),
    }
}

#[tokio::test]
async fn given_single_table_writes_through_every_entry_when_read_then_each_row_has_its_own_stamp() {
    let db = manager(true).await;
    let [first, second] = [TableName::new("nt_first"), TableName::new("nt_second")];
    for table in [&first, &second] {
        create_entity_table(&db, table).await;
    }

    db.put_item(
        PutItemInput::builder()
            .table_name(first.clone())
            .item(row("put", &[]))
            .build(),
    )
    .await
    .expect("put");
    let batch_put = || {
        vec![WriteRequest {
            put_request: Some(PutRequest {
                item: WireItem::try_from(&row("batch", &[])).expect("encode"),
                indexers: None,
            }),
            delete_request: None,
        }]
    };
    db.batch_write_item(BatchWriteItemRequest {
        request_items: VecMap::from_iter([
            (first.clone(), batch_put()),
            (second.clone(), batch_put()),
        ]),
        return_consumed_capacity: None,
        return_item_collection_metrics: None,
    })
    .await
    .expect("batch write");
    let transact_put = |table: &TableName| TransactWriteItem {
        put: Some(TransactPutRequest {
            table_name: table.clone(),
            item: WireItem::try_from(&row("transact", &[])).expect("encode"),
            indexers: None,
            condition_expression: None,
            expression_attribute_names: None,
            expression_attribute_values: None,
            return_values_on_condition_check_failure: None,
        }),
        ..Default::default()
    };
    db.transact_write_items(TransactWriteItemsRequest {
        transact_items: vec![transact_put(&first), transact_put(&second)],
        ..Default::default()
    })
    .await
    .expect("transaction");
    db.update_item(UpdateItemInput {
        table_name: second.clone(),
        key: key("update"),
        update_expression: "SET payload = :payload".to_string(),
        indexers: None,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: Some(attributes(&[(":payload", "v")])),
        return_values: None,
        return_old_on_condition_failure: false,
    })
    .await
    .expect("creating update");

    for (table, sk) in [
        (&first, "put"),
        (&first, "batch"),
        (&second, "batch"),
        (&first, "transact"),
        (&second, "transact"),
        (&second, "update"),
    ] {
        assert_eq!(
            stamp_of(&raw_stored(&db, table, sk).await).cloned(),
            table_stamp(table),
            "{table}/{sk}"
        );
        assert_eq!(
            stamp_of(&stored(&db, table, sk).await),
            None,
            "{table}/{sk}"
        );
    }
}

#[tokio::test]
async fn given_puts_and_updates_naming_the_stamp_when_written_then_only_their_own_table_passes() {
    let db = manager(true).await;
    let table = TableName::new("nt_own");
    create_entity_table(&db, &table).await;
    let put = |item: AttributeMap| {
        PutItemInput::builder()
            .table_name(table.clone())
            .item(item)
            .build()
    };

    assert!(
        db.put_item(put(row("foreign", &[("_tn", "nt_other")])))
            .await
            .is_err()
    );
    db.put_item(put(row("own", &[("_tn", "nt_own")])))
        .await
        .expect("a put carrying its own stamp is accepted");

    let update = |expression: &str| TransactUpdateRequest {
        table_name: table.clone(),
        key: key("own"),
        update_expression: expression.to_string(),
        indexers: None,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: Some(attributes(&[(":value", "v")])),
        return_values_on_condition_check_failure: None,
    };
    let transaction = |expression: &str| TransactWriteItemsRequest {
        transact_items: vec![TransactWriteItem {
            update: Some(update(expression)),
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(
        db.transact_write_items(transaction("SET _tn = :value"))
            .await
            .is_err()
    );
    db.transact_write_items(transaction("SET payload = :value"))
        .await
        .expect("an update of an existing row keeps its stamp");
    assert_eq!(
        stamp_of(&raw_stored(&db, &table, "own").await).cloned(),
        table_stamp(&table)
    );
}

#[tokio::test]
async fn given_rows_with_a_foreign_or_missing_stamp_when_read_then_every_read_entry_fails() {
    let db = manager(true).await;
    let table = TableName::new("nt_reader");
    create_entity_table(&db, &table).await;
    plant(&db, &table, row("foreign", &[("_tn", "nt_other")])).await;
    plant(&db, &table, row("missing", &[])).await;

    for sk in ["foreign", "missing"] {
        assert_internal(db.get_item(table.clone(), key(sk)).await, "get");
    }
    let query = QueryTableRequest {
        table_name: table.clone(),
        index_name: None,
        key_condition_expression: "pk = :pk".to_string(),
        expression_attribute_names: None,
        expression_attribute_values: Some(attributes(&[(":pk", "P")])),
        projection_expression: None,
        limit: None,
        exclusive_start_key: None,
        scan_index_forward: None,
        consistent_read: true,
    };
    assert_internal(
        db.query_source_page(query.clone()).await,
        "query source page",
    );
    assert_internal(db.query(query.clone().into()).await, "query");
    let mut index_query: QueryRequest = query.into();
    index_query.index_name = Some(IndexName::new(INDEX));
    index_query.key_condition_expression = Some("#group = :group".to_string());
    index_query.expression_attribute_names = Some(VecMap::from_iter([(
        "#group".to_string(),
        "group".to_string(),
    )]));
    index_query.expression_attribute_values = Some(attributes(&[(":group", "g")]));
    index_query.consistent_read = None;
    assert_internal(db.query(index_query).await, "index query");
    assert_internal(db.scan(ScanRequest::new(table.clone())).await, "scan");
    assert_internal(
        db.batch_get_item(BatchGetItemRequest {
            request_items: VecMap::from_iter([(
                table.clone(),
                KeysAndAttributes {
                    keys: vec![key("missing")],
                    attributes_to_get: None,
                    projection_expression: None,
                    expression_attribute_names: None,
                    consistent_read: Some(true),
                },
            )]),
            return_consumed_capacity: None,
        })
        .await,
        "batch get",
    );
    assert_internal(
        db.transact_get_items(TransactGetItemsRequest {
            transact_items: vec![TransactGetItem {
                get: TransactGetRequest {
                    table_name: table.clone(),
                    key: key("foreign"),
                    projection_expression: None,
                    expression_attribute_names: None,
                },
            }],
            return_consumed_capacity: None,
        })
        .await,
        "transact get",
    );
    assert_internal(
        db.read_sequence(ReadSequenceRequest::new(vec![ReadSequenceNode::new(
            "row",
            ReadSequenceNodeOperation::Get(Box::new(GetItemRequest::new(
                table.clone(),
                key("foreign"),
            ))),
        )]))
        .await,
        "read sequence",
    );
    assert_internal(
        db.get_stream_records_for_table_name(&table, None, Some(10))
            .await,
        "stream read",
    );
    let mut delete = DeleteItemRequest::new(table.clone(), key("foreign"));
    delete.return_values = Some(storage_types::AllOld::AllOld);
    assert_internal(db.delete_item_request(delete).await, "delete ALL_OLD");
    assert_internal(
        db.update_item(UpdateItemInput {
            table_name: table.clone(),
            key: key("missing"),
            update_expression: "SET payload = :value".to_string(),
            indexers: None,
            condition_expression: Some("attribute_not_exists(pk)".to_string()),
            expression_attribute_names: None,
            expression_attribute_values: Some(attributes(&[(":value", "v")])),
            return_values: None,
            return_old_on_condition_failure: true,
        })
        .await,
        "condition failure ALL_OLD",
    );
}

#[tokio::test]
async fn given_a_projected_single_table_read_when_returned_then_it_is_checked_and_carries_no_stamp()
{
    let db = manager(true).await;
    let table = TableName::new("nt_projected");
    create_entity_table(&db, &table).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("item", &[("payload", "v")]))
            .build(),
    )
    .await
    .expect("put");
    plant(
        &db,
        &table,
        row("foreign", &[("payload", "v"), ("_tn", "nt_other")]),
    )
    .await;
    let projected = |sk: &str| {
        let mut request = GetItemRequest::new(table.clone(), key(sk));
        request.projection_expression = Some("payload".to_string());
        request
    };

    let item = db
        .get_item_request(projected("item"))
        .await
        .expect("projected get")
        .item
        .expect("row")
        .to_attribute_map()
        .expect("decode");

    assert_eq!(item, attributes(&[("payload", "v")]));
    assert_internal(
        db.get_item_request(projected("foreign")).await,
        "projected get",
    );
}

#[tokio::test]
async fn given_a_condition_failure_with_its_old_image_when_returned_then_the_image_carries_no_stamp()
 {
    let db = manager(true).await;
    let table = TableName::new("nt_condition");
    create_entity_table(&db, &table).await;
    let put = || {
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("item", &[]))
            .condition_expression("attribute_not_exists(pk)")
            .return_old_on_condition_failure(true)
            .build()
    };
    db.put_item(put()).await.expect("first put");

    let error = db.put_item(put()).await.expect_err("condition fails");

    match error.to_enum() {
        StorageEnum::ConditionalCheckFailedWithItem { item } => {
            assert_eq!(item.get("sk"), Some(&AttributeValue::S("item".into())));
            assert_eq!(stamp_of(item), None);
        }
        other => panic!("unexpected failure {other}"),
    }
}

#[tokio::test]
async fn given_an_item_at_the_size_cap_less_the_stamp_when_put_then_only_the_stamped_item_that_fits_is_stored()
 {
    let db = manager(true).await;
    let table = TableName::new("nt_size");
    create_entity_table(&db, &table).await;
    // The stamp is an 8-byte binary identity.
    let stamp_bytes = "_tn".len() + 8;
    // `u_at` is present so the stamp is the only attribute the put adds.
    let sized = |payload_len: usize| {
        let mut item = row("sized", &[]);
        item.insert("u_at", AttributeValue::N("1".to_string()));
        item.insert("payload", AttributeValue::S("x".repeat(payload_len)));
        item
    };
    let one_byte_payload = WireItem::try_from(&sized(1))
        .expect("encode")
        .logical_size()
        .expect("size");
    let fitting = 1 + MAX_ITEM_SIZE_BYTES
        - stamp_bytes
        - usize::try_from(u64::from(one_byte_payload)).expect("size fits usize");
    let put = |payload_len: usize| {
        PutItemInput::builder()
            .table_name(table.clone())
            .item(sized(payload_len))
            .build()
    };

    db.put_item(put(fitting))
        .await
        .expect("an item at the cap less the stamp is stored");
    let error = db
        .put_item(put(fitting + 1))
        .await
        .expect_err("an item the stamp takes past the cap is refused");

    assert!(
        error.to_string().contains("maximum allowed size"),
        "{error}"
    );
}

#[tokio::test]
async fn given_stream_records_when_read_through_shard_iterators_then_images_are_checked_and_stripped()
 {
    let db = manager(true).await;
    let table = TableName::new("nt_stream");
    let arn = create_entity_table(&db, &table).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("own", &[]))
            .build(),
    )
    .await
    .expect("put");
    let read_all = || async {
        let shards = db
            .describe_stream(DescribeStreamRequest {
                stream_arn: arn.clone(),
                exclusive_start_shard_id: None,
                limit: None,
                shard_filter: None,
            })
            .await
            .expect("describe stream")
            .stream_description
            .shards;
        let mut images = Vec::new();
        for shard in shards {
            let iterator = db
                .get_shard_iterator(GetShardIteratorRequest {
                    stream_arn: arn.clone(),
                    shard_id: shard.shard_id,
                    shard_iterator_type: "TRIM_HORIZON".to_string(),
                    sequence_number: None,
                })
                .await
                .expect("shard iterator")
                .shard_iterator;
            let page = db
                .get_records(GetRecordsRequest {
                    shard_iterator: iterator,
                    limit: Some(100),
                })
                .await?;
            images.extend(
                page.records
                    .into_iter()
                    .filter_map(|record| record.dynamodb.new_image),
            );
        }
        StorageResult::Ok(images)
    };

    let images = read_all().await.expect("own rows pass");
    assert_eq!(images.len(), 1);
    assert!(images.iter().all(|image| stamp_of(image).is_none()));
    plant(&db, &table, row("foreign", &[("_tn", "nt_other")])).await;
    assert_internal(read_all().await, "get_records");
}

#[tokio::test]
async fn given_single_table_mode_off_when_rows_are_written_and_read_then_nothing_is_stamped_or_checked()
 {
    let db = manager(false).await;
    let table = TableName::new("nt_plain");
    create_entity_table(&db, &table).await;
    plant(&db, &table, row("foreign", &[("_tn", "nt_other")])).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("put", &[]))
            .build(),
    )
    .await
    .expect("put");

    assert_eq!(stamp_of(&stored(&db, &table, "put").await), None);
    assert!(db.get_item(table.clone(), key("foreign")).await.is_ok());
}

#[tokio::test]
async fn given_unstamped_application_rows_when_read_through_the_unstamped_entries_then_they_are_returned_and_checked_entries_still_fail()
 {
    let db = manager(true).await;
    let table = TableName::new("app_source");
    create_entity_table(&db, &table).await;
    plant(&db, &table, row("written", &[("status", "open")])).await;

    let item = db
        .get_unstamped_item(table.clone(), key("written"))
        .await
        .expect("unstamped get")
        .expect("row exists")
        .to_attribute_map()
        .expect("decode");
    let page = db
        .query_unstamped_table(
            crate::QueryTableInput::builder()
                .table_name(table.clone())
                .key_condition_expression("pk = :pk")
                .expression_attribute_values(attributes(&[(":pk", "P")]))
                .consistent_read(true)
                .build(),
        )
        .await
        .expect("unstamped query");

    let expected = row("written", &[("status", "open")]);
    assert_eq!(item, expected);
    let queried: Vec<AttributeMap> = page
        .items
        .iter()
        .map(|item| item.to_attribute_map().expect("decode"))
        .collect();
    assert_eq!(queried, vec![expected]);
    assert_internal(db.get_item(table.clone(), key("written")).await, "get");
}

async fn update_partial(
    db: &DatabaseManager,
    table: &TableName,
    sk: &str,
    expression: &str,
    value: &str,
    return_values: storage_types::ReturnValuesOldNewUpdated,
) -> StorageResult<Option<AttributeMap>> {
    db.update_item(UpdateItemInput {
        table_name: table.clone(),
        key: key(sk),
        update_expression: expression.to_string(),
        indexers: None,
        condition_expression: None,
        expression_attribute_names: None,
        expression_attribute_values: Some(attributes(&[(":value", value)])),
        return_values: Some(return_values),
        return_old_on_condition_failure: false,
    })
    .await
    .map(|response| response.attributes)
}

#[tokio::test]
async fn given_a_single_table_update_when_partial_images_are_returned_then_they_carry_no_stamp() {
    use storage_types::ReturnValuesOldNewUpdated::{UpdatedNew, UpdatedOld};

    let db = manager(true).await;
    let table = TableName::new("nt_partial");
    create_entity_table(&db, &table).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("item", &[("payload", "a")]))
            .build(),
    )
    .await
    .expect("put");
    plant(
        &db,
        &table,
        row("foreign", &[("payload", "a"), ("_tn", "nt_other")]),
    )
    .await;

    for return_values in [UpdatedOld, UpdatedNew] {
        let image = update_partial(
            &db,
            &table,
            "item",
            "SET payload = :value",
            "b",
            return_values,
        )
        .await
        .expect("update")
        .expect("image");
        assert!(image.contains_key("payload"));
        assert_eq!(stamp_of(&image), None);
        // The write time stays, as in a full image.
        assert!(image.contains_key("u_at"));
    }
    assert_internal(
        update_partial(
            &db,
            &table,
            "foreign",
            "SET payload = :value",
            "b",
            UpdatedOld,
        )
        .await,
        "updated old",
    );
}

#[tokio::test]
async fn given_a_single_table_transact_get_projecting_nothing_when_read_then_the_slot_is_empty() {
    let db = manager(true).await;
    let table = TableName::new("nt_empty_slot");
    create_entity_table(&db, &table).await;
    db.put_item(
        PutItemInput::builder()
            .table_name(table.clone())
            .item(row("item", &[]))
            .build(),
    )
    .await
    .expect("put");

    let response = db
        .transact_get_items(TransactGetItemsRequest {
            transact_items: vec![TransactGetItem {
                get: TransactGetRequest {
                    table_name: table.clone(),
                    key: key("item"),
                    projection_expression: Some("absent".to_string()),
                    expression_attribute_names: None,
                },
            }],
            return_consumed_capacity: None,
        })
        .await
        .expect("transact get");

    assert!(response.responses[0].item.is_none());
}

const KEYS_INDEX: &str = "keys_by_group";
const INCLUDE_INDEX: &str = "include_by_group";

/// A table with a `KEYS_ONLY` and an `INCLUDE` index on `group`; with no
/// `sk` it is keyed by `pk` alone.
async fn create_projected_index_table(db: &DatabaseManager, table: &TableName, has_sort_key: bool) {
    let (pk, pk_schema) = string_key("pk");
    let (sk, mut sk_schema) = string_key("sk");
    let (group, group_schema) = string_key("group");
    sk_schema.key_type = KeyType::Range;
    let (definitions, schema) = if has_sort_key {
        (vec![pk, sk, group], vec![pk_schema, sk_schema])
    } else {
        (vec![pk, group], vec![pk_schema])
    };
    let mut request = CreateTableRequest::new(
        table.clone(),
        definitions,
        schema,
        BillingMode::PayPerRequest,
    );
    let index = |name: &str, projection_type, non_key_attributes| CreateGlobalSecondaryIndex {
        index_name: IndexName::new(name),
        key_schema: vec![group_schema.clone()],
        projection: Projection {
            projection_type: Some(projection_type),
            non_key_attributes,
        },
        provisioned_throughput: None,
    };
    request.global_secondary_indexes = Some(vec![
        index(KEYS_INDEX, ProjectionType::KeysOnly, None),
        index(
            INCLUDE_INDEX,
            ProjectionType::Include,
            Some(vec!["payload".to_string()]),
        ),
    ]);
    db.create_table(&request).await.expect("create table");
}

fn index_query(table: &TableName, index: &str, projection: Option<&str>) -> QueryRequest {
    let mut request: QueryRequest = QueryTableRequest {
        table_name: table.clone(),
        index_name: Some(IndexName::new(index)),
        key_condition_expression: "#group = :group".to_string(),
        expression_attribute_names: Some(VecMap::from_iter([(
            "#group".to_string(),
            "group".to_string(),
        )])),
        expression_attribute_values: Some(attributes(&[(":group", "g")])),
        projection_expression: projection.map(str::to_string),
        limit: None,
        exclusive_start_key: None,
        scan_index_forward: None,
        consistent_read: false,
    }
    .into();
    request.consistent_read = None;
    request
}

fn index_scan(table: &TableName, index: &str, projection: Option<&str>) -> ScanRequest {
    let mut request = ScanRequest::new(table.clone());
    request.index_name = Some(IndexName::new(index));
    request.projection_expression = projection.map(str::to_string);
    request
}

fn decoded(items: Option<Vec<WireItem>>) -> Vec<AttributeMap> {
    items
        .expect("items")
        .iter()
        .map(|item| item.to_attribute_map().expect("decode"))
        .collect()
}

#[tokio::test]
async fn given_single_table_projected_indexes_when_queried_and_scanned_then_rows_are_checked_and_stripped()
 {
    let db = manager(true).await;
    for has_sort_key in [true, false] {
        let table = TableName::new(if has_sort_key {
            "nt_index_sorted"
        } else {
            "nt_index_hashed"
        });
        create_projected_index_table(&db, &table, has_sort_key).await;
        let mut item = row("item", &[("payload", "v"), ("extra", "o")]);
        if !has_sort_key {
            item.remove("sk");
        }
        db.put_item(
            PutItemInput::builder()
                .table_name(table.clone())
                .item(item.clone())
                .build(),
        )
        .await
        .expect("put");
        let mut keys = item.clone();
        keys.remove("extra");
        keys.remove("payload");
        let mut included = keys.clone();
        included.insert("payload", AttributeValue::S("v".into()));

        for (index, expected) in [(KEYS_INDEX, &keys), (INCLUDE_INDEX, &included)] {
            for projection in [None, Some("pk")] {
                let expected = match projection {
                    Some(_) => attributes(&[("pk", "P")]),
                    None => expected.clone(),
                };
                let queried = db
                    .query(index_query(&table, index, projection))
                    .await
                    .expect("index query");
                assert_eq!(decoded(queried.items), vec![expected.clone()]);
                let scanned = db
                    .scan(index_scan(&table, index, projection))
                    .await
                    .expect("index scan");
                assert_eq!(decoded(scanned.items), vec![expected]);
            }
            let error = db
                .query(index_query(&table, index, Some("extra")))
                .await
                .expect_err("unprojected attribute");
            assert!(
                error.to_string().contains("does not project [extra]"),
                "{error}"
            );
            assert!(!error.to_string().contains("_tn"));
        }

        let mut foreign = item.clone();
        foreign.insert(
            "_tn",
            storage_types::table_stamp::stamp_value(&TableName::new("nt_other")),
        );
        plant(&db, &table, foreign).await;
        for index in [KEYS_INDEX, INCLUDE_INDEX] {
            for projection in [None, Some("pk")] {
                assert_internal(
                    db.query(index_query(&table, index, projection)).await,
                    "index query",
                );
                assert_internal(
                    db.scan(index_scan(&table, index, projection)).await,
                    "index scan",
                );
            }
        }
    }
}
