use crate::{
    AttributeDefinition, KeyAttributeType, KeySchemaElement, KeyType, PlannedKeyColumn,
    planned_key_columns,
};

fn definition(name: &str, attribute_type: KeyAttributeType) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_string(),
        attribute_type,
    }
}

fn key(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_string(),
        key_type,
    }
}

#[test]
fn given_table_and_gsi_schemas_when_planned_then_order_is_table_first_deduped() {
    let definitions = vec![
        definition("pk", KeyAttributeType::S),
        definition("sk", KeyAttributeType::S),
        definition("gsi_pk", KeyAttributeType::S),
    ];

    let planned = planned_key_columns(
        &[key("pk", KeyType::Hash), key("sk", KeyType::Range)],
        [&[key("gsi_pk", KeyType::Hash), key("pk", KeyType::Range)][..]],
        &definitions,
    );

    assert_eq!(
        planned,
        vec![
            PlannedKeyColumn {
                attribute_name: "pk".to_string(),
                attribute_type: KeyAttributeType::S,
            },
            PlannedKeyColumn {
                attribute_name: "sk".to_string(),
                attribute_type: KeyAttributeType::S,
            },
            PlannedKeyColumn {
                attribute_name: "gsi_pk".to_string(),
                attribute_type: KeyAttributeType::S,
            },
        ]
    );
}

#[test]
fn given_missing_definition_when_planned_then_key_is_skipped() {
    let definitions = vec![definition("pk", KeyAttributeType::S)];

    let planned = planned_key_columns(
        &[key("pk", KeyType::Hash), key("ghost", KeyType::Range)],
        Vec::<&[KeySchemaElement]>::new(),
        &definitions,
    );

    assert_eq!(planned.len(), 1);
    assert_eq!(planned[0].attribute_name, "pk");
}

#[test]
fn given_reversed_schema_when_ordered_then_hash_precedes_range_without_mutation() {
    let schema = [key("sk", KeyType::Range), key("pk", KeyType::Hash)];
    let names = KeySchemaElement::ordered(&schema)
        .map(|key| key.attribute_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["pk", "sk"]);
    assert_eq!(schema[0].attribute_name, "sk");
    assert_eq!(KeySchemaElement::ordered(&[]).count(), 0);
}

#[test]
fn given_multi_attribute_index_when_schema_is_resolved_then_component_order_and_types_are_retained()
{
    let schema = vec![
        key("tenant", KeyType::Hash),
        key("account", KeyType::Hash),
        key("sort_number", KeyType::Range),
        key("sort_binary", KeyType::Range),
    ];
    let definitions = vec![
        definition("tenant", KeyAttributeType::S),
        definition("account", KeyAttributeType::N),
        definition("sort_number", KeyAttributeType::N),
        definition("sort_binary", KeyAttributeType::B),
    ];
    let resolved = crate::GsiKeySchema::try_new(&schema, &definitions).expect("valid schema");
    assert_eq!(
        resolved.partition(),
        &[definitions[0].clone(), definitions[1].clone()]
    );
    assert_eq!(
        resolved.sort(),
        &[definitions[2].clone(), definitions[3].clone()]
    );
}

#[test]
fn given_invalid_index_shapes_when_schema_is_resolved_then_each_is_rejected() {
    let definitions = (0..9)
        .map(|n| definition(&format!("key{n}"), KeyAttributeType::S))
        .collect::<Vec<_>>();
    let fields = |partition: usize, sort: usize| {
        (0..partition + sort)
            .map(|n| {
                key(
                    &format!("key{n}"),
                    if n < partition {
                        KeyType::Hash
                    } else {
                        KeyType::Range
                    },
                )
            })
            .collect::<Vec<_>>()
    };
    for (partition, sort) in [(0, 0), (0, 1), (5, 0), (1, 5), (5, 4)] {
        assert!(crate::GsiKeySchema::try_new(&fields(partition, sort), &definitions).is_err());
    }
    for (partition, sort) in [(1, 0), (4, 0), (1, 4), (4, 4)] {
        assert!(crate::GsiKeySchema::try_new(&fields(partition, sort), &definitions).is_ok());
    }
    assert!(
        crate::GsiKeySchema::try_new(
            &[key("key0", KeyType::Hash), key("key0", KeyType::Range)],
            &definitions
        )
        .is_err()
    );
    assert!(crate::GsiKeySchema::try_new(&[key("missing", KeyType::Hash)], &definitions).is_err());
}
