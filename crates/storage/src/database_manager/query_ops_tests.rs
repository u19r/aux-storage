use storage_derive::WireEntityDecode;
use storage_types::{
    AttributeDefinition, AttributeMap, AttributeValue, BillingMode, CreateTableRequest,
    KeyAttributeType, KeySchemaElement, KeyType, NoopValidatedEntity, StorageResult, StoredEntity,
    TableName, WireItem, single_table_entity::SingleTableEntity,
};

use crate::{DatabaseManager, PutItemInput, QueryTableInput};

#[derive(Debug, serde::Deserialize, WireEntityDecode)]
struct QueryEntity {
    id: String,
    #[serde(alias = "old_note")]
    note: Option<String>,
}

impl NoopValidatedEntity for QueryEntity {}

impl SingleTableEntity for QueryEntity {
    const STORAGE_ENTITY_TYPE: &'static str = "query-fixture";

    fn pk(&self) -> String {
        Self::STORAGE_ENTITY_TYPE.into()
    }

    fn sk(&self) -> String {
        self.id.clone()
    }
}

impl StoredEntity for QueryEntity {
    fn try_from_stored_item(item: &WireItem) -> StorageResult<Self> {
        Self::validate_loaded(Self::try_from_wire_unvalidated(item)?)
    }
}

async fn create_fixture() -> (DatabaseManager, TableName) {
    let database = DatabaseManager::new_for_test().await.unwrap();
    let table = TableName::new("stored-query-identity");
    let schema = [("pk", KeyType::Hash), ("sk", KeyType::Range)];
    database
        .create_table(&CreateTableRequest::new(
            table.clone(),
            schema
                .iter()
                .map(|(name, _)| AttributeDefinition {
                    attribute_name: (*name).into(),
                    attribute_type: KeyAttributeType::S,
                })
                .collect(),
            schema
                .iter()
                .map(|(name, key_type)| KeySchemaElement {
                    attribute_name: (*name).into(),
                    key_type: key_type.clone(),
                })
                .collect(),
            BillingMode::PayPerRequest,
        ))
        .await
        .unwrap();
    (database, table)
}

fn query_input(table: &TableName) -> QueryTableInput {
    QueryTableInput::builder()
        .table_name(table.clone())
        .key_condition_expression("pk = :pk")
        .expression_attribute_values(AttributeMap::from_iter([(
            ":pk".into(),
            AttributeValue::S("query-fixture".into()),
        )]))
        .consistent_read(true)
        .build()
}

#[tokio::test]
async fn given_stored_entity_query_when_identity_is_corrupt_then_no_entity_is_admitted() {
    let (database, table) = create_fixture().await;
    for (entity_type, legacy_type, id, format_version, is_valid) in [
        (Some("query-fixture"), None, "item", Some("1"), true),
        (None, Some("query-fixture"), "item", Some("1"), false),
        (Some("foreign-entity"), None, "item", Some("1"), false),
        (None, None, "item", Some("1"), false),
        (Some("query-fixture"), None, "foreign-id", Some("1"), false),
        (
            Some("query-fixture"),
            Some("foreign-entity"),
            "item",
            Some("1"),
            true,
        ),
        (
            Some("query-fixture"),
            Some("query-fixture"),
            "item",
            Some("1"),
            true,
        ),
        (Some("query-fixture"), None, "item", None, false),
        (Some("query-fixture"), None, "item", Some("2"), false),
    ] {
        let mut item = AttributeMap::from_iter([
            ("pk".into(), AttributeValue::S("query-fixture".into())),
            ("sk".into(), AttributeValue::S("item".into())),
            ("id".into(), AttributeValue::S(id.into())),
        ]);
        if let Some(format_version) = format_version {
            item.insert("_fv", AttributeValue::N(format_version.into()));
        }
        if let Some(entity_type) = entity_type {
            item.insert("et", AttributeValue::S(entity_type.into()));
        }
        if let Some(legacy_type) = legacy_type {
            item.insert("entity_type", AttributeValue::S(legacy_type.into()));
        }
        database
            .put_item(
                PutItemInput::builder()
                    .table_name(table.clone())
                    .item(item)
                    .build(),
            )
            .await
            .unwrap();
        let result = database
            .query_table_stored_entity::<QueryEntity>(query_input(&table))
            .await;
        if is_valid {
            assert_eq!(result.unwrap().items[0].id, "item");
        } else {
            assert!(
                result.is_err(),
                "identity {entity_type:?}/{legacy_type:?}/{id}/{format_version:?} must be rejected"
            );
        }
    }
}

#[tokio::test]
async fn given_json_shaped_string_attributes_when_stored_rows_are_read_then_both_derived_decoders_preserve_exact_strings()
 {
    #[derive(serde::Deserialize, storage_derive::WireProjectionDecode)]
    struct QueryProjection {
        id: String,
        #[serde(alias = "old_note")]
        note: Option<String>,
    }

    let (database, table) = create_fixture().await;
    for (index, value) in [
        "\"opaque-1\"",
        "null",
        "true",
        "42",
        "\"\"",
        "{\"nested\":true}",
    ]
    .into_iter()
    .enumerate()
    {
        let note_field = if index % 2 == 0 { "old_note" } else { "note" };
        let item = AttributeMap::from_iter([
            ("pk".into(), AttributeValue::S("query-fixture".into())),
            ("sk".into(), AttributeValue::S(value.into())),
            ("et".into(), AttributeValue::S("query-fixture".into())),
            ("_fv".into(), AttributeValue::N("1".into())),
            ("id".into(), AttributeValue::S(value.into())),
            (note_field.into(), AttributeValue::S(value.into())),
        ]);
        database
            .put_item(
                PutItemInput::builder()
                    .table_name(table.clone())
                    .item(item)
                    .build(),
            )
            .await
            .unwrap();
    }
    let rows = database
        .query_table(query_input(&table))
        .await
        .unwrap()
        .items;
    for row in rows {
        let expected = row.attribute_value("sk").unwrap().unwrap();
        let AttributeValue::S(expected) = expected else {
            panic!("string sort key")
        };
        let projected: QueryProjection = row.try_decode().unwrap();
        let entity = QueryEntity::try_from_stored_item(&row).unwrap();
        assert_eq!(projected.id, expected);
        assert_eq!(entity.id, expected);
        assert_eq!(projected.note.as_deref(), Some(expected.as_str()));
        assert_eq!(entity.note.as_deref(), Some(expected.as_str()));
    }
}

#[tokio::test]
async fn given_an_index_when_discovery_is_invalid_then_it_fails_without_hiding_later_reads() {
    use storage_types::{
        CreateGlobalSecondaryIndex, IndexName, Projection, ProjectionType, StorageEnum,
        context::WrappedError as _,
    };

    let database = DatabaseManager::new_for_test().await.unwrap();
    let table = TableName::new("index-partition-discovery");
    let key = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.into(),
        key_type,
    };
    let mut request = CreateTableRequest::new(
        table.clone(),
        ["pk", "group", "rank"]
            .map(|name| AttributeDefinition {
                attribute_name: name.into(),
                attribute_type: KeyAttributeType::S,
            })
            .into(),
        vec![key("pk", KeyType::Hash)],
        BillingMode::PayPerRequest,
    );
    let index = |name: &str, key_schema| CreateGlobalSecondaryIndex {
        index_name: IndexName::new(name),
        key_schema,
        projection: Projection {
            projection_type: Some(ProjectionType::All),
            non_key_attributes: None,
        },
        provisioned_throughput: None,
    };
    request.global_secondary_indexes = Some(vec![
        index(
            "ranked",
            vec![key("group", KeyType::Hash), key("rank", KeyType::Range)],
        ),
        index("unranked", vec![key("group", KeyType::Hash)]),
    ]);
    database.create_table(&request).await.unwrap();
    for (index_name, partitions, upper) in [
        ("missing", vec!["a".into()], None),
        ("unranked", vec!["a".into()], None),
        ("ranked", vec![], None),
        ("ranked", vec![String::new()], None),
        ("ranked", vec!["a".into(), "a".into()], None),
        ("ranked", (0..65).map(|n| n.to_string()).collect(), None),
        ("ranked", vec!["a".into()], Some(String::new())),
    ] {
        let error = database
            .find_index_partitions(
                table.clone(),
                IndexName::new(index_name),
                partitions.into(),
                upper,
            )
            .await
            .unwrap_err();
        assert!(matches!(error.to_enum(), StorageEnum::Validation { .. }));
    }
    let partitions = (0..64).map(|n| n.to_string()).collect();
    assert_eq!(
        database
            .find_index_partitions(table, IndexName::new("ranked"), partitions, None)
            .await
            .unwrap(),
        Some(0)
    );
}
