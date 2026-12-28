use storage_types::{
    AttributeDefinition, AttributeMap, AttributeValue, GlobalSecondaryIndex, IndexName, ItemKey,
    KeyAttributeType, KeySchemaElement, KeyType, Projection,
    condition::{parse_condition_expression, validate_key_condition},
};

use super::{decode_tests::table, index_key_layout::index_condition_span};

#[test]
fn given_multi_attribute_query_when_native_bounds_are_built_then_one_range_selects_the_exact_prefix()
 {
    let mut table = table();
    let fields = [
        ("tenant", KeyType::Hash, KeyAttributeType::S),
        ("account", KeyType::Hash, KeyAttributeType::N),
        ("round", KeyType::Range, KeyAttributeType::S),
        ("score", KeyType::Range, KeyAttributeType::N),
        ("binary", KeyType::Range, KeyAttributeType::B),
    ];
    let index = GlobalSecondaryIndex {
        index_name: IndexName::new("by-score"),
        key_schema: fields
            .iter()
            .map(|(name, key_type, _)| KeySchemaElement {
                attribute_name: (*name).into(),
                key_type: key_type.clone(),
            })
            .collect(),
        projection: Projection {
            projection_type: Some(storage_types::ProjectionType::All),
            non_key_attributes: None,
        },
    };
    std::sync::Arc::make_mut(&mut table.info)
        .attribute_definitions
        .extend(fields.iter().map(|(name, _, kind)| AttributeDefinition {
            attribute_name: (*name).into(),
            attribute_type: *kind,
        }));
    std::sync::Arc::make_mut(&mut table.info).global_secondary_indexes = Some(vec![index.clone()]);
    let values = [
        (":tenant", AttributeValue::S("same".into())),
        (":account", AttributeValue::N("42".into())),
        (":round", AttributeValue::S("quarterfinals".into())),
        (":short", AttributeValue::S("quarter".into())),
        (":two", AttributeValue::N("2".into())),
        (":ten", AttributeValue::N("10".into())),
        (":binary", AttributeValue::B("AA==".into())),
    ]
    .into_iter()
    .map(|(name, value)| (name.into(), value))
    .collect();
    let partition = "tenant = :tenant AND account = :account";
    let cases = [
        (partition.to_owned(), vec![true, true, true, true, true]),
        (
            format!("{partition} AND round = :round"),
            vec![true, true, true, true, false],
        ),
        (
            format!("{partition} AND begins_with(round, :short)"),
            vec![true, true, true, true, false],
        ),
        (
            format!("{partition} AND round = :round AND score = :two"),
            vec![true, true, false, false, false],
        ),
        (
            format!("{partition} AND round = :round AND score > :two"),
            vec![false, false, true, true, false],
        ),
        (
            format!("{partition} AND round = :round AND score >= :two"),
            vec![true, true, true, true, false],
        ),
        (
            format!("{partition} AND round = :round AND score < :ten"),
            vec![true, true, false, false, false],
        ),
        (
            format!("{partition} AND round = :round AND score <= :ten"),
            vec![true, true, true, false, false],
        ),
        (
            format!("{partition} AND round = :round AND score BETWEEN :two AND :ten"),
            vec![true, true, true, false, false],
        ),
        (
            format!(
                "{partition} AND round = :round AND score = :two AND begins_with(binary, :binary)"
            ),
            vec![true, true, false, false, false],
        ),
    ];
    let item_key = |round: &str, score: &str, binary: &str| {
        let item = AttributeMap::from_iter([
            ("pk".into(), AttributeValue::S("base".into())),
            ("tenant".into(), AttributeValue::S("same".into())),
            ("account".into(), AttributeValue::N("42".into())),
            ("round".into(), AttributeValue::S(round.into())),
            ("score".into(), AttributeValue::N(score.into())),
            ("binary".into(), AttributeValue::B(binary.into())),
        ]);
        ItemKey::from_key_schema_for_index(
            table.table_name.clone(),
            &table.key_schema,
            &index.index_name,
            &index.key_schema,
            &item,
        )
        .expect("index extraction")
        .expect("index key")
    };
    let keys = [
        ("quarterfinals", "2", "AA=="),
        ("quarterfinals", "2", "AAA="),
        ("quarterfinals", "10", "AQ=="),
        ("quarterfinals", "11", "AA=="),
        ("semifinals", "2", "AA=="),
    ]
    .map(|(round, score, binary)| {
        crate::gsi::ordered_projection_key(1, 1, &item_key(round, score, binary))
            .expect("physical key")
    });
    for (expression, expected) in cases {
        let condition =
            parse_condition_expression(&expression, None, Some(&values)).expect("parsed query");
        validate_key_condition(&condition, &index.key_schema).expect("valid query");
        let range = index_condition_span(&table, &index, 1, &condition).expect("native bounds");
        let selected = keys
            .iter()
            .map(|key| key >= &range.begin && key < &range.end)
            .collect::<Vec<_>>();
        assert_eq!(selected, expected, "{expression}");
    }
}
