use std::sync::Arc;

use storage_types::{
    AttributeDefinition, AttributeValue, BoundTableInfo, KeyAttributeType, KeyAttributes,
    KeySchemaElement, KeyType,
};

use crate::{ReadProtection, SqlEngine, item_read::primary_read_statements, test_support::table};

fn keyed_table(count: usize, width: usize, numeric: bool) -> (BoundTableInfo, KeyAttributes) {
    let mut table = table();
    let info = Arc::make_mut(&mut table.info);
    let mut key = KeyAttributes::with_capacity(count);
    for index in 0..count {
        let name = format!("key_{index}_{}", "x".repeat(width));
        info.key_schema.push(KeySchemaElement {
            attribute_name: name.clone(),
            key_type: if index == 0 {
                KeyType::Hash
            } else {
                KeyType::Range
            },
        });
        info.attribute_definitions.push(AttributeDefinition {
            attribute_name: name.clone(),
            attribute_type: if numeric {
                KeyAttributeType::N
            } else {
                KeyAttributeType::S
            },
        });
        key.insert(
            name,
            if numeric {
                AttributeValue::N("123.45".to_owned())
            } else {
                AttributeValue::S("value".to_owned())
            },
        );
    }
    (table, key)
}

#[test]
fn given_primary_predicate_when_rendered_then_preserve_order_types_and_missing_key_error() {
    use crate::SqlValue;

    for engine in [SqlEngine::Sqlite, SqlEngine::Turso, SqlEngine::Postgres] {
        for numeric in [false, true] {
            let (mut table, key) = keyed_table(2, 0, numeric);
            Arc::make_mut(&mut table.info).key_schema.reverse();
            let mut statements =
                primary_read_statements(engine, &[(&table, &key)], ReadProtection::Snapshot)
                    .unwrap();
            let (statement, protection) = statements.pop().unwrap();
            assert!(protection == ReadProtection::Snapshot);
            let (sql, binds) = statement.into_parts();
            let sql = sql
                .split_once(" WHERE ")
                .unwrap()
                .1
                .strip_suffix(" LIMIT 1")
                .unwrap();
            if engine == SqlEngine::Postgres {
                let predicate = if numeric {
                    r#""key_0_" = CAST($2 AS TEXT)::NUMERIC AND "key_1_" = CAST($3 AS TEXT)::NUMERIC"#
                } else {
                    r#""key_0_" = $2 AND "key_1_" = $3"#
                };
                assert_eq!(sql, format!(r#""__aux-primary-key" = $1 AND {predicate}"#));
                let digest = crate::primary_key_layout::primary_address(&table, &key)
                    .unwrap()
                    .identity;
                assert!(
                    matches!(binds.as_slice(), [SqlValue::Blob(address), _, _] if *address == digest)
                );
                for bind in &binds[1..] {
                    if numeric {
                        assert!(matches!(bind, SqlValue::Text(value) if value == "123.45"));
                    } else {
                        assert!(matches!(bind, SqlValue::Blob(value) if value == b"value"));
                    }
                }
            } else {
                assert_eq!(sql, r#""key_0_" = ?1 AND "key_1_" = ?2"#);
                let expected = if numeric {
                    storage_types::encode_dynamodb_number_key("123.45").unwrap()
                } else {
                    "value".to_owned()
                };
                assert!(
                    matches!(binds.as_slice(), [SqlValue::Text(pk), SqlValue::Text(sk)] if pk == &expected && sk == &expected)
                );
            }
            assert!(
                primary_read_statements(
                    engine,
                    &[(&table, &KeyAttributes::new())],
                    ReadProtection::Snapshot
                )
                .is_err()
            );
        }
    }
}

#[test]
fn given_repeated_tables_when_rendering_reads_then_binds_and_table_identity_follow_each_key() {
    use crate::SqlValue;

    let (mut first, _) = keyed_table(1, 0, false);
    let info = Arc::make_mut(&mut first.info);
    info.key_schema[0].attribute_name = "part-key name".into();
    info.attribute_definitions[0].attribute_name = "part-key name".into();
    let (mut second, other_key) = keyed_table(2, 0, false);
    second.history_id = uuid::Uuid::from_bytes([2; 16]).into();
    let make_key = |value: &str| {
        let mut key = KeyAttributes::new();
        key.insert("part-key name", AttributeValue::S(value.into()));
        key
    };
    let a = make_key("a");
    let b = make_key("b");
    let reads = [
        (&first, &a),
        (&first, &b),
        (&second, &other_key),
        (&first, &a),
    ];
    for engine in [SqlEngine::Sqlite, SqlEngine::Turso, SqlEngine::Postgres] {
        let batch = primary_read_statements(engine, &reads, ReadProtection::Shared).unwrap();
        assert_eq!(batch.len(), reads.len());
        for (i, (statement, protection)) in batch.into_iter().enumerate() {
            assert!(protection == ReadProtection::Shared);
            let (sql, binds) = statement.into_parts();
            let (table, _) = reads[i];
            assert!(sql.contains(&engine.item_table_name(table.history_id)));
            if i == 2 {
                assert!(sql.contains("key_1_"));
                continue;
            }
            assert!(sql.contains(r#""part_key_name""#));
            let expected = if i == 1 { "b" } else { "a" };
            match engine {
                SqlEngine::Sqlite | SqlEngine::Turso => assert!(
                    matches!(binds.as_slice(), [SqlValue::Text(value)] if value == expected)
                ),
                SqlEngine::Postgres => assert!(
                    matches!(binds.as_slice(), [SqlValue::Blob(_), SqlValue::Blob(value)] if value == expected.as_bytes())
                ),
            }
        }
    }
}

#[test]
fn given_sql_sources_when_stored_then_static_and_single_statements_keep_their_layout() {
    use std::borrow::Cow;

    use crate::{SqlStatement, SqlValue};

    assert_eq!(
        size_of::<SqlStatement>(),
        size_of::<(Cow<'static, str>, Vec<SqlValue>)>()
    );
    let (sql, _) = SqlStatement::new("SELECT 1", vec![]).into_parts();
    assert!(matches!(sql, Cow::Borrowed("SELECT 1")));
    let sql = String::from("SELECT 2");
    let address = sql.as_ptr();
    let (sql, _) = SqlStatement::new(sql, vec![]).into_parts();
    assert_eq!(sql.as_ptr(), address);
}

#[cfg(any(feature = "sqlite", feature = "turso"))]
#[test]
fn given_a_pair_of_point_reads_when_bound_then_they_share_one_sql_buffer() {
    let (table, first) = keyed_table(1, 0, false);
    let mut second = KeyAttributes::new();
    second.insert("key_0_", AttributeValue::S("second".into()));
    let reads = [(&table, &first), (&table, &second)];
    for engine in [SqlEngine::Sqlite, SqlEngine::Turso] {
        let batch = primary_read_statements(engine, &reads, ReadProtection::Snapshot).unwrap();
        let address = batch[0].0.sql().as_ptr();
        assert_eq!(batch[1].0.sql().as_ptr(), address);
        #[cfg(feature = "turso")]
        if engine == SqlEngine::Turso {
            for (statement, _) in batch {
                let (sql, _) = statement.into_native_parts::<turso::Value>().unwrap();
                assert_eq!(sql.as_ptr(), address);
            }
        }
    }
}
