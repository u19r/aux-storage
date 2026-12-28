use std::{mem::size_of_val, sync::Arc};

use storage_types::{
    AttemptRequest, AttributeDefinition, AttributeValue, BillingMode, CreateTableRequest,
    KeyAttributeType, KeySchemaElement, KeyType, StorageEnum, TableName,
    context::WrappedError as _,
};

use crate::DatabaseManager;

struct CountedBackend {
    backend: sql_backend::sqlite::SqliteBackend,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
}

impl sql_backend::SqlBackend for CountedBackend {
    type Attempt = <sql_backend::sqlite::SqliteBackend as sql_backend::SqlBackend>::Attempt;

    fn attempt_capacity(
        &self,
    ) -> storage_types::StorageResult<storage_types::NativeAttemptCapacity> {
        self.backend.attempt_capacity()
    }
    fn record_capacity(
        &self,
        limits: infrastructure_provider::limits::InfrastructureLimits,
    ) -> storage_types::StorageResult<infrastructure_provider::physical_store::PhysicalRecordCapacity>
    {
        self.backend.record_capacity(limits)
    }

    fn attempt_deadlines(&self) -> storage_types::AttemptDeadlines {
        self.backend.attempt_deadlines()
    }

    fn engine(&self) -> sql_backend::SqlEngine {
        self.backend.engine()
    }

    fn with_attempt<R, F>(
        &self,
        request: AttemptRequest,
        operation: F,
    ) -> impl std::future::Future<Output = storage_types::StorageResult<R>> + Send
    where
        R: Send + 'static,
        F: for<'a> FnOnce(
                &'a mut Self::Attempt,
            )
                -> futures::future::BoxFuture<'a, storage_types::StorageResult<R>>
            + Send
            + 'static,
    {
        self.attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.backend.with_attempt(request, operation)
    }
}

#[tokio::test]
async fn given_manager_point_reads_when_cache_cold_and_warm_then_one_attempt_supplies_item_and_reservation()
 {
    let path = crate::storage_test_support_tests::unique_path("manager-get-attempt");
    let table = TableName::new("manager_get_scope");
    let seed = DatabaseManager::new_for_test_with_config(storage_provider::StorageConfig {
        connection_string: Some(path.to_string_lossy().into_owned()),
        ..super::super::test_database::immediate_sqlite_test_config()
    })
    .await
    .expect("seed manager");
    seed.create_table(&CreateTableRequest::new(
        table.clone(),
        vec![AttributeDefinition {
            attribute_name: "pk".to_owned(),
            attribute_type: KeyAttributeType::S,
        }],
        vec![KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: KeyType::Hash,
        }],
        BillingMode::PayPerRequest,
    ))
    .await
    .expect("create table");
    seed.put_item(
        crate::PutItemInput::builder()
            .table_name(table.clone())
            .item(std::collections::HashMap::from([
                ("pk".to_owned(), AttributeValue::S("item#1".to_owned())),
                ("value".to_owned(), AttributeValue::S("one".to_owned())),
            ]))
            .build(),
    )
    .await
    .expect("seed item");
    drop(seed);

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let backend = CountedBackend {
        backend: sql_backend::sqlite::SqliteBackend::initialize(
            &path,
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .expect("open SQLite"),
        attempts: attempts.clone(),
    };
    let store = Arc::new(
        sql_backend::SqlStore::initialize_schema(
            backend,
            storage_types::InitialStreamLineages::ONE,
            true,
        )
        .await
        .expect("initialize store"),
    );
    let manager = super::super::construction_tests::database_manager_from_store(
        crate::InitializedStore::initialize_native(store),
    )
    .await
    .expect("manager over one initialized store");
    for temperature in ["cold", "warm"] {
        attempts.store(0, std::sync::atomic::Ordering::SeqCst);
        let key = std::collections::HashMap::from([(
            "pk".to_owned(),
            AttributeValue::S("item#1".to_owned()),
        )]);
        let request = storage_types::GetItemRequest::new(table.clone(), key.clone());
        let protocol_size = size_of_val(&manager.get_item_request(request));
        let raw = manager.get_item(table.clone(), key.clone());
        assert!(
            size_of_val(&raw) <= protocol_size + 2 * size_of::<usize>(),
            "a typed Get must not retain another key or request while awaiting the wire read"
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 0);
        let decoded = manager.get_item_decode::<_, storage_types::AttributeMap>(table.clone(), key);
        assert!(
            size_of_val(&decoded) <= size_of_val(&raw) + size_of::<usize>(),
            "decoding must not reserve a second copy of the read future"
        );
        let item = raw.await.expect("manager Get").expect("item exists");
        assert_eq!(
            item.to_attribute_map().expect("decode item").get("value"),
            Some(&AttributeValue::S("one".to_owned()))
        );
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "{temperature} Get must own one native attempt"
        );
        attempts.store(0, std::sync::atomic::Ordering::SeqCst);
        let decoded = decoded.await.expect("typed Get").expect("item exists");
        assert_eq!(
            decoded.get("value"),
            Some(&AttributeValue::S("one".to_owned()))
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
        attempts.store(0, std::sync::atomic::Ordering::SeqCst);
        // The guard is deliberately non-serializable, including in profiling
        // builds.
        let (reservation, received) = tokio::sync::oneshot::channel();
        let (response, reservation) = manager
            .batch_get_item_retaining(
                storage_types::BatchGetItemRequest {
                    request_items: storage_types::VecMap::from_iter([(
                        table.clone(),
                        storage_types::KeysAndAttributes {
                            keys: vec![storage_types::KeyAttributes::from_iter([(
                                "pk".to_owned(),
                                AttributeValue::S("item#1".to_owned()),
                            )])],
                            attributes_to_get: None,
                            projection_expression: None,
                            expression_attribute_names: None,
                            consistent_read: Some(true),
                        },
                    )]),
                    return_consumed_capacity: None,
                },
                reservation,
            )
            .await
            .expect("manager BatchGet with retained guard");
        assert_eq!(response.responses.unwrap().get(&table).unwrap().len(), 1);
        reservation.send(()).expect("reservation is still alive");
        received.await.expect("original reservation returned");
        assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
    drop(manager);
    std::fs::remove_file(path).expect("remove owned database");
}

#[tokio::test]
async fn given_invalid_manager_get_keys_when_consistency_varies_then_validation_precedes_metadata()
{
    let manager = DatabaseManager::new_for_test()
        .await
        .expect("create SQLite manager");
    let string_table = TableName::new("manager_key_validation");
    manager
        .create_table(&CreateTableRequest::new(
            string_table.clone(),
            vec![AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: KeyAttributeType::S,
            }],
            vec![KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            }],
            BillingMode::PayPerRequest,
        ))
        .await
        .expect("create string table");
    let number_table = TableName::new("manager_number_validation");
    manager
        .create_table(&CreateTableRequest::new(
            number_table.clone(),
            vec![AttributeDefinition {
                attribute_name: "pk".to_string(),
                attribute_type: KeyAttributeType::N,
            }],
            vec![KeySchemaElement {
                attribute_name: "pk".to_string(),
                key_type: KeyType::Hash,
            }],
            BillingMode::PayPerRequest,
        ))
        .await
        .expect("create number table");

    for consistent_read in [false, true] {
        let empty_key = manager
            .get_item_with_consistent_read(
                string_table.clone(),
                std::collections::HashMap::new(),
                consistent_read,
            )
            .await
            .expect_err("empty key must be rejected before provider metadata");
        assert!(matches!(
            empty_key.to_enum(),
            StorageEnum::Validation { .. }
        ));

        let missing_table = manager
            .get_item_with_consistent_read(
                TableName::new("manager_missing_table"),
                std::collections::HashMap::new(),
                consistent_read,
            )
            .await
            .expect_err("empty key takes precedence over missing table");
        assert!(matches!(
            missing_table.to_enum(),
            StorageEnum::Validation { .. }
        ));
    }

    for consistent_read in [false, true] {
        let wrong_type = manager
            .get_item_with_consistent_read(
                string_table.clone(),
                std::collections::HashMap::from([("pk".to_string(), AttributeValue::BOOL(true))]),
                consistent_read,
            )
            .await
            .expect_err("wrong key type must be rejected by shared binding");
        assert!(matches!(
            wrong_type.to_enum(),
            StorageEnum::Validation { .. }
        ));

        let malformed_number = manager
            .get_item_with_consistent_read(
                number_table.clone(),
                std::collections::HashMap::from([(
                    "pk".to_string(),
                    AttributeValue::N("not-a-number".to_string()),
                )]),
                consistent_read,
            )
            .await
            .expect_err("malformed numeric key must be rejected by shared binding");
        assert!(matches!(
            malformed_number.to_enum(),
            StorageEnum::RawValidation { .. }
        ));
    }
}

#[tokio::test]
async fn given_table_stream_when_cursor_is_malformed_then_public_read_rejects_it() {
    let manager = crate::DatabaseManager::new_for_test()
        .await
        .expect("SQLite manager");
    let name = TableName::new("malformed_table_stream_cursor");
    let mut request = CreateTableRequest::new(
        name.clone(),
        vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: KeyAttributeType::S,
        }],
        vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::Hash,
        }],
        BillingMode::PayPerRequest,
    );
    request.stream_specification = Some(storage_types::StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(storage_types::StreamViewType::NewAndOldImages),
    });
    manager
        .create_table(&request)
        .await
        .expect("create stream table");
    let error = manager
        .get_stream_records_for_table_name(&name, Some("not-hex"), Some(10))
        .await
        .expect_err("malformed cursor must fail");
    assert!(matches!(
        storage_types::context::WrappedError::to_enum(&error),
        storage_types::StorageEnum::RawValidation { .. }
    ));
}
