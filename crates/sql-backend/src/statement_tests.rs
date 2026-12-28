use storage_types::StorageError;

use crate::{SqlValue, catalog::SqlDynamoCount, statement::counted_write};

fn failure() -> StorageError {
    StorageError::internal("count assertion")
}

/// Regional pair-end deletes are unbounded.
#[test]
fn given_unbounded_delete_count_when_counted_write_rendered_then_accepted_without_capacity_error() {
    let counted = counted_write(
        "DELETE FROM regional_markers WHERE table_id = $1",
        || Ok(vec![SqlValue::Blob(vec![1])]),
        SqlDynamoCount::Unbounded,
        failure,
    );
    assert!(
        counted.is_ok(),
        "an unbounded count must render, not fail with a capacity error"
    );
}

#[test]
fn given_bounded_delete_counts_when_counted_write_rendered_then_accepted() {
    for count in [
        SqlDynamoCount::ExactlyOne,
        SqlDynamoCount::ExactlyRows(3),
        SqlDynamoCount::AtMostRows(0),
        SqlDynamoCount::AtMostRows(i64::MAX as usize),
    ] {
        assert!(
            counted_write(
                "DELETE FROM t WHERE k = $1",
                || Ok(vec![SqlValue::Integer(1)]),
                count,
                failure,
            )
            .is_ok()
        );
    }
}

#[test]
fn given_prefixed_ordinal_batch_when_rendered_then_native_casts_and_slots_match() {
    use crate::{
        SqlEngine,
        statement::{ReadKeyCast, SqlText},
    };

    for (engine, expected) in [
        (
            SqlEngine::Sqlite,
            "(0, ?2, ?3, ?4, ?5), (1, ?6, ?7, ?8, ?9)",
        ),
        (SqlEngine::Turso, "(0, ?2, ?3, ?4, ?5), (1, ?6, ?7, ?8, ?9)"),
        (
            SqlEngine::Postgres,
            "(0, CAST($2 AS TEXT)::NUMERIC, CAST($3 AS BYTEA), CAST($4 AS TEXT), $5), (1, CAST($6 \
             AS TEXT)::NUMERIC, CAST($7 AS BYTEA), CAST($8 AS TEXT), $9)",
        ),
    ] {
        let mut text = SqlText::default();
        text.append(format_args!("WITH requested(__aux_ordinal, n, b, t, s"))
            .unwrap();
        let mut binds = vec![SqlValue::Integer(10)];
        let rows = [20, 30].map(|value| {
            [
                Ok((SqlValue::Text(value.to_string()), ReadKeyCast::Numeric)),
                Ok((SqlValue::Blob(vec![value]), ReadKeyCast::Blob)),
                Ok((SqlValue::Text("typed".into()), ReadKeyCast::Text)),
                Ok((SqlValue::Text("plain".into()), ReadKeyCast::Plain)),
            ]
        });
        text.append_ordinal_keys(engine, &mut binds, rows).unwrap();
        assert_eq!(
            text.finish().unwrap(),
            format!("WITH requested(__aux_ordinal, n, b, t, s) AS (VALUES {expected})")
        );
        assert!(matches!(binds.as_slice(), [
            SqlValue::Integer(10),
            SqlValue::Text(first), SqlValue::Blob(first_blob), SqlValue::Text(first_typed), SqlValue::Text(first_plain),
            SqlValue::Text(second), SqlValue::Blob(second_blob), SqlValue::Text(second_typed), SqlValue::Text(second_plain),
        ] if first == "20" && first_blob == &[20] && first_typed == "typed" && first_plain == "plain"
            && second == "30" && second_blob == &[30] && second_typed == "typed" && second_plain == "plain"));
    }
}
