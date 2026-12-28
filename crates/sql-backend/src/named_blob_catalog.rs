//! The SQL shape of a catalog keyed by a name with a mirrored blob identity.

use storage_types::{MissExpectation, StorageError, StorageResult};

use crate::{SqlEngine, SqlRow, SqlStatement, SqlValue};

pub(crate) fn ordered_page_statement<const N: usize>(
    engine: SqlEngine,
    select: &str,
    order_by: &str,
    rows: i64,
    predicates: [Option<(&'static str, SqlValue)>; N],
) -> SqlStatement {
    let placeholder_bytes = (N + 1).ilog10() as usize + 2;
    let predicate_bytes = predicates
        .iter()
        .flatten()
        .map(|(predicate, _)| " WHERE ".len() + predicate.len() + " ".len() + placeholder_bytes)
        .sum::<usize>();
    let mut sql = String::with_capacity(
        select.len()
            + predicate_bytes
            + " ORDER BY  LIMIT ".len()
            + order_by.len()
            + placeholder_bytes,
    );
    sql.push_str(select);
    let mut binds = Vec::with_capacity(N + 1);
    for (predicate, value) in predicates.into_iter().flatten() {
        sql.push_str(if binds.is_empty() { " WHERE " } else { " AND " });
        binds.push(value);
        sql.push_str(predicate);
        sql.push(' ');
        sql.push_str(&engine.placeholder(binds.len()));
    }
    binds.push(SqlValue::Integer(rows));
    sql.push_str(" ORDER BY ");
    sql.push_str(order_by);
    sql.push_str(" LIMIT ");
    sql.push_str(&engine.placeholder(binds.len()));
    SqlStatement::new(sql, binds)
}

pub(crate) fn decode_row(
    row: SqlRow,
    invalid_width: &'static str,
    invalid_types: &'static str,
) -> StorageResult<(String, Vec<u8>, Vec<u8>)> {
    let [name, identity, bytes] = row
        .into_values()
        .try_into()
        .map_err(|_| StorageError::internal(invalid_width))?;
    match (name, identity, bytes) {
        (SqlValue::Text(name), SqlValue::Blob(identity), SqlValue::Blob(bytes)) => {
            Ok((name, identity, bytes))
        }
        _ => Err(StorageError::internal(invalid_types)),
    }
}

pub(crate) fn expect_one(changed: u64, record: &'static str) -> StorageResult<()> {
    if changed == 1 {
        Ok(())
    } else {
        Err(StorageError::write_miss(
            record,
            MissExpectation::Rows {
                expected: 1,
                found: changed,
            },
        ))
    }
}
