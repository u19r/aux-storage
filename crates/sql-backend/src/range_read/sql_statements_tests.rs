use storage_types::{AttributeMap, AttributeValue, KeyAttributeType, condition::CompiledCondition};

use super::sql_statements::{KeyColumn, compile_key_bounds};
use crate::{SqlEngine, SqlValue};

#[test]
fn given_sort_first_between_when_rendering_then_sql_grouping_and_bind_order_are_retained() {
    let partition = AttributeValue::S("partition".into());
    let values = AttributeMap::from_iter([
        (":pk".into(), partition.clone()),
        (":min".into(), AttributeValue::S("a".into())),
        (":max".into(), AttributeValue::S("z".into())),
    ]);
    let condition = CompiledCondition::compile_key_condition(
        "sk BETWEEN :min AND :max AND pk = :pk",
        None,
        Some(&values),
    )
    .unwrap();
    let columns = ["pk", "sk"].map(|name| KeyColumn {
        logical: name.into(),
        physical: name.into(),
        kind: KeyAttributeType::S,
    });
    for engine in [SqlEngine::Sqlite, SqlEngine::Turso, SqlEngine::Postgres] {
        let mut binds = Vec::new();
        let sql = compile_key_bounds(engine, condition.condition(), &columns, &mut binds).unwrap();
        let expected = match engine {
            SqlEngine::Postgres => "(\"sk\" BETWEEN $1 AND $2 AND \"pk\" = $3)",
            _ => "(\"sk\" BETWEEN ?1 AND ?2 AND \"pk\" = ?3)",
        };
        assert_eq!(sql, expected);
        assert_eq!(binds.len(), 3);
        for (value, expected) in binds.into_iter().zip(["a", "z", "partition"]) {
            match engine {
                SqlEngine::Postgres => {
                    assert!(matches!(value, SqlValue::Blob(value) if value == expected.as_bytes()));
                }
                SqlEngine::Sqlite | SqlEngine::Turso => {
                    assert!(matches!(value, SqlValue::Text(value) if value == expected));
                }
            }
        }
    }
}
