use std::fmt::Write as _;

use storage_types::{ReadProtection, StorageError, StorageResult};

use super::{OrderedWrite, models::MAX_KEY_BYTES};
use crate::{
    SqlAttempt, SqlEngine, SqlLayout, SqlRow, SqlStatement, SqlValue, catalog::SqlDynamoCount,
};

pub(crate) struct OrderedWriteStatement {
    pub statement: SqlStatement,
    pub count: SqlDynamoCount,
}

/// Each input is the caller's final write at one complete physical address.
/// PostgreSQL's native function owns bounded ancestor changes; other engines
/// write their ordered native B-tree directly. No image is cloned here.
pub(crate) fn write_statements(
    engine: impl SqlLayout,
    mut writes: Vec<OrderedWrite>,
) -> StorageResult<Vec<OrderedWriteStatement>> {
    let pg = engine.engine() == SqlEngine::Postgres;
    if writes.is_empty() {
        return Ok(Vec::new());
    }
    let deletes = if pg {
        // The native function locks shared ancestor edge rows in input order;
        // one global address order keeps concurrent writers from deadlocking.
        // Addresses are unique, so the order changes no result.
        writes.sort_unstable_by(|left, right| {
            (
                left.scope.history.as_ref(),
                &left.scope.incarnation,
                &left.key,
            )
                .cmp(&(
                    right.scope.history.as_ref(),
                    &right.scope.incarnation,
                    &right.key,
                ))
        });
        Vec::new()
    } else if writes.iter().all(|write| write.value.is_none()) {
        std::mem::take(&mut writes)
    } else {
        // Preserve relative order in both groups. A put-only batch keeps
        // its original vector and needs no temporary delete buffer.
        writes
            .extract_if(.., |write| write.value.is_none())
            .collect()
    };
    let mut statements =
        Vec::with_capacity(usize::from(!writes.is_empty()) + usize::from(!deletes.is_empty()));
    for (put, writes) in [(true, writes), (false, deletes)] {
        let width = if pg || put { 5 } else { 3 };
        let limit = (crate::constants::MULTI_ROW_WRITE_BINDS / width).max(1);
        let mut writes = writes.into_iter();
        loop {
            let count = writes.len().min(limit);
            if count == 0 {
                break;
            }
            let mut binds = Vec::with_capacity(count * width);
            let mut rows = String::with_capacity(count * (width * if pg { 20 } else { 6 } + 2));
            for write in writes.by_ref().take(count) {
                if write.key.is_empty() || write.key.len() > MAX_KEY_BYTES {
                    return Err(StorageError::internal(
                        "ordered SQL key exceeds its declared layout",
                    ));
                }
                let first = binds.len() + 1;
                binds.extend([
                    SqlValue::Blob(write.scope.history.as_ref().to_vec()),
                    SqlValue::Blob(write.scope.incarnation),
                    SqlValue::Blob(write.key),
                ]);
                if pg || put {
                    binds.push(write.value.map_or(SqlValue::Null, SqlValue::Blob));
                    binds.push(SqlValue::Integer(
                        i64::try_from(write.evaluated_bytes)
                            .map_err(|_| StorageError::internal("ordered SQL size overflows"))?,
                    ));
                }
                if first > 1 {
                    rows.push(',');
                }
                rows.push('(');
                for position in first..first + width {
                    if position > first {
                        rows.push(',');
                    }
                    if pg {
                        let ty = if position - first == 4 {
                            "BIGINT"
                        } else {
                            "BYTEA"
                        };
                        let _ = write!(rows, "CAST(${position} AS {ty})");
                    } else {
                        let _ = write!(rows, "{}{position}", engine.engine().placeholder_prefix());
                    }
                }
                rows.push(')');
            }
            let entries = engine.relation_name("sys_ordered_entries");
            let sql = if pg {
                let function = engine.relation_name("sys_ordered_write");
                format!(
                    "SELECT COALESCE(SUM({function}(written.table_id,written.incarnation,written.\
                     full_key,written.item_value,written.evaluated_bytes)),0)::bigint,1::bigint \
                     FROM (SELECT * FROM (VALUES {}) AS \
                     inputs(table_id,incarnation,full_key,item_value,evaluated_bytes) ORDER BY \
                     table_id,incarnation,full_key OFFSET 0) AS written",
                    rows
                )
            } else if put {
                format!(
                    "INSERT INTO \
                     {entries}(table_id,incarnation,full_key,item_value,evaluated_bytes) VALUES \
                     {} ON CONFLICT(table_id,incarnation,full_key) DO UPDATE SET \
                     item_value=excluded.item_value,evaluated_bytes=excluded.evaluated_bytes",
                    rows
                )
            } else {
                format!(
                    "DELETE FROM {entries} WHERE (table_id,incarnation,full_key) IN (VALUES {})",
                    rows
                )
            };
            statements.push(OrderedWriteStatement {
                statement: SqlStatement::new(sql, binds),
                count: if pg {
                    SqlDynamoCount::ExactlyOne
                } else if put {
                    SqlDynamoCount::ExactlyRows(count)
                } else {
                    SqlDynamoCount::AtMostRows(count)
                },
            });
        }
    }
    Ok(statements)
}

pub(crate) async fn write_rows<A: SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    writes: Vec<OrderedWrite>,
) -> StorageResult<()> {
    let prepared = write_statements(engine, writes)?;
    if prepared.is_empty() {
        return Ok(());
    }
    if engine.engine() == SqlEngine::Postgres {
        let pages = attempt
            .query_batch_protected_exact(
                prepared
                    .into_iter()
                    .map(|write| (write.statement, ReadProtection::Snapshot))
                    .collect(),
                storage_provider::CATALOG_READ_BYTES,
            )
            .await?;
        let decoded = (|| {
            for page in pages {
                if page.more {
                    return Err(StorageError::internal(
                        "ordered SQL write result count differs",
                    ));
                }
                let [row]: [SqlRow; 1] = page.rows.try_into().map_err(|_| {
                    StorageError::internal("ordered SQL write result count differs")
                })?;
                let values: [SqlValue; 2] = row.into_values().try_into().map_err(|_| {
                    StorageError::internal("ordered SQL write result width differs")
                })?;
                if !matches!(values,[SqlValue::Integer(changed),SqlValue::Integer(1)] if changed>=0)
                {
                    return Err(StorageError::internal("ordered SQL write result differs"));
                }
            }
            Ok(())
        })();
        if let Err(error) = &decoded {
            attempt.reject_settlement_error(error);
        }
        decoded?;
    } else {
        let (statements, counts): (Vec<_>, Vec<_>) = prepared
            .into_iter()
            .map(|write| (write.statement, write.count))
            .unzip();
        let changed = attempt.execute_batch_exact(statements).await?;
        if changed
            .into_iter()
            .zip(counts)
            .any(|(changed, expected)| expected.rejects(changed))
        {
            let error = StorageError::internal("ordered SQL write affected the wrong row count");
            attempt.reject_settlement_error(&error);
            return Err(error);
        }
    }
    Ok(())
}
