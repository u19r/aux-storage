//! Internal tuple acceptance through real KV writes and public queries. The
//! public schema admission remains closed until the SQL layout is complete.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use storage_provider::{DynamoOperations as _, DynamoPort as _};
use storage_types::{
    AttemptDeadlineSource as _, AttemptMode, AttemptPlan, AttemptScope, AttributeMap,
    AttributeValue, CreateTableRequest, DeadlineClass, ExclusiveStartKey, GsiKeySchema,
    QueryRequest, TimestampMillis,
};

use crate::{KvBackend, KvStore};

async fn check_tuple_operations<B: KvBackend + 'static>(backend: B, reads: Arc<IndexReads>) {
    let native_layout = backend.native_layout();
    let store = KvStore::initialize_format(backend, storage_types::InitialStreamLineages::ONE)
        .await
        .unwrap();
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName": "tuple_items", "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{"AttributeName":"tenant_key","KeyType":"HASH"},{"AttributeName":"item_key","KeyType":"RANGE"}],
        "AttributeDefinitions": [{"AttributeName":"tenant_key","AttributeType":"S"},{"AttributeName":"item_key","AttributeType":"S"}]
    })).unwrap();
    let mut table = request
        .stored_table_info_at(TimestampMillis::now())
        .unwrap();
    table.attribute_definitions.extend(
        serde_json::from_value::<Vec<storage_types::AttributeDefinition>>(serde_json::json!([
            {"AttributeName":"region_key","AttributeType":"S"},
            {"AttributeName":"round_key","AttributeType":"S"},
            {"AttributeName":"score_key","AttributeType":"N"},
            {"AttributeName":"binary_key","AttributeType":"B"}
        ]))
        .unwrap(),
    );
    table.global_secondary_indexes = Some(serde_json::from_value(serde_json::json!([{
        "IndexName":"by_round",
        "KeySchema":[{"AttributeName":"tenant_key","KeyType":"HASH"},{"AttributeName":"region_key","KeyType":"HASH"},
            {"AttributeName":"round_key","KeyType":"RANGE"},{"AttributeName":"score_key","KeyType":"RANGE"},{"AttributeName":"binary_key","KeyType":"RANGE"}],
        "Projection":{"ProjectionType":"ALL"}
    }])).unwrap());
    GsiKeySchema::try_new(
        &table.global_secondary_indexes.as_ref().unwrap()[0].key_schema,
        &table.attribute_definitions,
    )
    .unwrap();
    store
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::SchemaChange)
                .start(store.attempt_deadlines())
                .scoped(AttemptScope::Schema),
            move |attempt| {
                Box::pin(async move {
                    storage_provider::create_table_in_attempt(attempt, table)
                        .await?
                        .into_result()
                })
            },
        )
        .await
        .unwrap();
    for (id, score, binary) in [
        ("a", "2", "AA=="),
        ("b", "2", "AAA="),
        ("c", "10", "AA=="),
        ("d", "10", "AA=="),
    ] {
        store.put_item(storage_types::PutItemRequest::try_from(serde_json::json!({
            "TableName":"tuple_items", "Item": {
                "tenant_key":{"S":"tenant"},"item_key":{"S":id},"region_key":{"S":"region"},
                "round_key":{"S":"quarterfinals"},"score_key":{"N":score},"binary_key":{"B":binary}
            }
        })).unwrap()).await.unwrap();
    }
    let query = || {
        QueryRequest::try_from(serde_json::json!({
        "TableName":"tuple_items","IndexName":"by_round",
        "KeyConditionExpression":"tenant_key = :t AND region_key = :r AND round_key = :q",
        "ExpressionAttributeValues":{":t":{"S":"tenant"},":r":{"S":"region"},":q":{"S":"quarterfinals"}},
        "ScanIndexForward":false,"Limit":1
    })).unwrap()
    };
    let mut observed = Vec::new();
    let mut start = None;
    loop {
        let mut request = query();
        request.exclusive_start_key = start;
        let before = reads.ranges.load(Ordering::Relaxed);
        let response = store.query(request).await.unwrap();
        assert_eq!(
            reads.ranges.load(Ordering::Relaxed) - before,
            1,
            "one contiguous tuple page uses one native index range"
        );
        for item in response.items.unwrap_or_default() {
            let attributes = AttributeMap::try_from(&item).unwrap();
            observed.push(attributes.get("item_key").unwrap().clone());
        }
        let Some(key) = response.last_evaluated_key else {
            break;
        };
        assert_eq!(key.len(), 6, "shared tenant attribute is present once");
        for name in [
            "tenant_key",
            "item_key",
            "region_key",
            "round_key",
            "score_key",
            "binary_key",
        ] {
            assert!(key.get(name).is_some(), "{name}");
        }
        start = Some(ExclusiveStartKey::Key(key));
    }
    assert_eq!(
        observed,
        ["d", "c", "b", "a"].map(|id| AttributeValue::S(id.into()))
    );
    store.update_item(storage_types::UpdateItemRequest::try_from(serde_json::json!({
        "TableName":"tuple_items","Key":{"tenant_key":{"S":"tenant"},"item_key":{"S":"a"}},
        "UpdateExpression":"SET score_key = :score", "ExpressionAttributeValues":{":score":{"N":"20"}}
    })).unwrap()).await.unwrap();
    let first = store.query(query()).await.unwrap();
    assert_eq!(
        AttributeMap::try_from(&first.items.unwrap()[0])
            .unwrap()
            .get("item_key"),
        Some(&AttributeValue::S("a".into()))
    );
    store
        .update_item(
            storage_types::UpdateItemRequest::try_from(serde_json::json!({
                "TableName":"tuple_items","Key":{"tenant_key":{"S":"tenant"},"item_key":{"S":"a"}},
                "UpdateExpression":"REMOVE round_key"
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let first = store.query(query()).await.unwrap();
    assert_eq!(
        AttributeMap::try_from(&first.items.unwrap()[0])
            .unwrap()
            .get("item_key"),
        Some(&AttributeValue::S("d".into()))
    );
    assert!(store.put_item(storage_types::PutItemRequest::try_from(serde_json::json!({
        "TableName":"tuple_items", "Item":{"tenant_key":{"S":"tenant"},"item_key":{"S":"bad"},
            "region_key":{"S":"region"},"round_key":{"S":"quarterfinals"},"score_key":{"S":"wrong"},"binary_key":{"B":"AA=="}}
    })).unwrap()).await.is_err());
    let absent = store.get_item(storage_types::GetItemRequest::try_from(serde_json::json!({
        "TableName":"tuple_items", "Key":{"tenant_key":{"S":"tenant"},"item_key":{"S":"bad"}}
    })).unwrap()).await.unwrap();
    assert!(
        absent.item.is_none(),
        "rejected index component does not write the base item"
    );
    for expression in [
        "tenant_key = :t AND region_key > :r AND round_key = :q",
        "tenant_key = :t AND region_key = :r AND binary_key = :q",
        "tenant_key = :t AND region_key = :r AND round_key > :q AND score_key = :q",
    ] {
        let mut request = query();
        request.key_condition_expression = Some(expression.into());
        assert!(store.query(request).await.is_err(), "{expression}");
    }
    store
        .delete_item(
            storage_types::DeleteItemRequest::try_from(serde_json::json!({
                "TableName":"tuple_items", "Key":{"tenant_key":{"S":"tenant"},"item_key":{"S":"d"}}
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let first = store.query(query()).await.unwrap();
    assert_eq!(
        AttributeMap::try_from(&first.items.unwrap()[0])
            .unwrap()
            .get("item_key"),
        Some(&AttributeValue::S("c".into()))
    );
    check_maximum_tuple(&store).await;
    let maximum_key_bytes = reads.maximum_key_bytes.load(Ordering::Relaxed);
    assert!(maximum_key_bytes > 7_000 && maximum_key_bytes < 10_000);
    let native_key_bytes = maximum_key_bytes + native_layout.prefix_bytes;
    if let Some(limit) = native_layout.key_bytes {
        assert!(native_key_bytes <= limit.get());
    }
    eprintln!(
        "D02 maximum key logical bytes={maximum_key_bytes}, provider prefix bytes={}, full native \
         bytes={native_key_bytes}; each Limit=1 tuple page used one range",
        native_layout.prefix_bytes
    );
    for name in ["tuple_items", "maximum_tuples"] {
        store
            .delete_table(serde_json::from_value(serde_json::json!({"TableName":name})).unwrap())
            .await
            .unwrap();
    }
}

async fn check_maximum_tuple<B: KvBackend + 'static>(store: &KvStore<B>) {
    let request: CreateTableRequest = serde_json::from_value(serde_json::json!({
        "TableName":"maximum_tuples","BillingMode":"PAY_PER_REQUEST",
        "KeySchema":[{"AttributeName":"base_hash","KeyType":"HASH"},{"AttributeName":"base_sort","KeyType":"RANGE"}],
        "AttributeDefinitions":[{"AttributeName":"base_hash","AttributeType":"S"},{"AttributeName":"base_sort","AttributeType":"S"}]
    })).unwrap();
    let mut table = request
        .stored_table_info_at(TimestampMillis::now())
        .unwrap();
    let mut schema = Vec::new();
    let mut item = serde_json::json!({"base_hash":{"S":"h".repeat(storage_types::MAX_PARTITION_KEY_BYTES)},
        "base_sort":{"S":"s".repeat(storage_types::MAX_SORT_KEY_BYTES)}});
    let mut values = serde_json::Map::new();
    let mut expressions = Vec::new();
    for (prefix, key_type, length) in [
        (
            "p",
            storage_types::KeyType::Hash,
            storage_types::MAX_PARTITION_KEY_BYTES,
        ),
        (
            "s",
            storage_types::KeyType::Range,
            storage_types::MAX_SORT_KEY_BYTES,
        ),
    ] {
        for position in 0..4 {
            let name = format!("{prefix}{position}_key");
            table
                .attribute_definitions
                .push(storage_types::AttributeDefinition {
                    attribute_name: name.clone(),
                    attribute_type: storage_types::KeyAttributeType::S,
                });
            schema.push(storage_types::KeySchemaElement {
                attribute_name: name.clone(),
                key_type: key_type.clone(),
            });
            item[&name] = serde_json::json!({"S":if key_type == storage_types::KeyType::Hash { "p".repeat(length) } else { "\0".repeat(length) }});
            if key_type == storage_types::KeyType::Hash {
                let parameter = format!(":p{position}");
                values.insert(parameter.clone(), item[&name].clone());
                expressions.push(format!("{name} = {parameter}"));
            }
        }
    }
    GsiKeySchema::try_new(&schema, &table.attribute_definitions).unwrap();
    table.global_secondary_indexes = Some(vec![storage_types::GlobalSecondaryIndex {
        index_name: storage_types::IndexName::new("by_maximum"),
        key_schema: schema,
        projection: storage_types::Projection {
            projection_type: Some(storage_types::ProjectionType::All),
            non_key_attributes: None,
        },
    }]);
    store
        .with_attempt(
            AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::SchemaChange)
                .start(store.attempt_deadlines())
                .scoped(AttemptScope::Schema),
            move |attempt| {
                Box::pin(async move {
                    storage_provider::create_table_in_attempt(attempt, table)
                        .await?
                        .into_result()
                })
            },
        )
        .await
        .unwrap();
    for base_sort in ["s", "t"] {
        item["base_sort"] =
            serde_json::json!({"S":base_sort.repeat(storage_types::MAX_SORT_KEY_BYTES)});
        store
            .put_item(
                storage_types::PutItemRequest::try_from(
                    serde_json::json!({"TableName":"maximum_tuples","Item":item}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let mut request = QueryRequest::try_from(serde_json::json!({"TableName":"maximum_tuples","IndexName":"by_maximum",
        "KeyConditionExpression":expressions.join(" AND "),"ExpressionAttributeValues":values,"ScanIndexForward":false,"Limit":1})).unwrap();
    let response = store.query(request.clone()).await.unwrap();
    assert_eq!(response.count, 1);
    let cursor = response
        .last_evaluated_key
        .expect("second maximum tuple remains");
    assert_eq!(cursor.len(), 10);
    assert_eq!(
        cursor.get("base_sort"),
        Some(&AttributeValue::S(
            "t".repeat(storage_types::MAX_SORT_KEY_BYTES)
        ))
    );
    request.exclusive_start_key = Some(ExclusiveStartKey::Key(cursor));
    let response = store.query(request).await.unwrap();
    assert_eq!(response.count, 1);
    assert_eq!(
        AttributeMap::try_from(&response.items.unwrap()[0])
            .unwrap()
            .get("base_sort"),
        Some(&AttributeValue::S(
            "s".repeat(storage_types::MAX_SORT_KEY_BYTES)
        ))
    );
}

#[derive(Default)]
struct IndexReads {
    ranges: AtomicUsize,
    maximum_key_bytes: AtomicUsize,
}

impl crate::KvFaultProbe for IndexReads {
    fn fail(&self, _: crate::KvFaultCall) -> Option<storage_types::StorageError> {
        None
    }

    fn observe_access(&self, access: crate::KvAccess<'_>) {
        if !matches!(
            crate::table_key_layout::table_data_family(access.key),
            Some((_, crate::table_key_layout::TableSubFamily::GsiEntry))
        ) {
            return;
        }
        if access.kind == crate::KvAccessKind::ReadRange {
            self.ranges.fetch_add(1, Ordering::Relaxed);
        }
        if access.kind == crate::KvAccessKind::Write {
            self.maximum_key_bytes
                .fetch_max(access.key.len(), Ordering::Relaxed);
        }
    }
}

#[cfg(feature = "rocksdb")]
#[tokio::test]
async fn given_rocksdb_tuple_metadata_when_public_operations_run_then_order_membership_and_cursors_are_correct()
 {
    let directory = tempfile::tempdir().unwrap();
    let backend = crate::rocksdb::RocksDbBackend::initialize(
        directory.path().join("tuples"),
        storage_types::AttemptDeadlines::default(),
        256,
    )
    .unwrap();
    let reads = Arc::new(IndexReads::default());
    check_tuple_operations(backend.with_fault_probe(reads.clone()), reads).await;
}

#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
async fn given_fdb_tuple_metadata_when_public_operations_run_then_order_membership_and_cursors_are_correct()
 {
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    let prefix = storage_types::ambient::uuid_v4().to_string();
    let backend = crate::foundationdb::FoundationDbBackend::initialize(
        crate::foundationdb::FoundationDbOptions {
            cluster_file: Some(&cluster),
            subspace_prefix: Some(prefix.as_bytes()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let reads = Arc::new(IndexReads::default());
    check_tuple_operations(backend.with_fault_probe(reads.clone()), reads).await;
}
