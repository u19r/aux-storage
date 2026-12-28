//! Asynchronous native statements and bounded pipelines on one leased
//! connection.
use std::num::NonZeroUsize;

use storage_common::diagnostics::{NativeEngine, NativeOperation, trace_native_failure};
use storage_types::StorageResult;

use super::{error::map_driver_error, value::decode_row};
use crate::{
    SqlFaultOperation, SqlQueryPage, SqlStatement,
    fault_injection::{check_statement, observe_query, observe_statement},
};

pub(super) async fn query_batch(
    connection: &turso::Connection,
    queries: Vec<(SqlStatement, crate::ReadProtection)>,
    max_bytes: NonZeroUsize,
    fault_probe: Option<&dyn crate::SqlFaultProbe>,
) -> StorageResult<Vec<SqlQueryPage>> {
    let mut pages = storage_types::try_vec_with_capacity(queries.len())?;
    for (statement, _) in queries {
        pages.push(query(connection, statement, max_bytes, fault_probe).await?);
    }
    Ok(pages)
}

pub(super) async fn execute_batch(
    connection: &turso::Connection,
    writes: Vec<SqlStatement>,
    fault_probe: Option<&dyn crate::SqlFaultProbe>,
) -> StorageResult<Vec<u64>> {
    let mut counts = storage_types::try_vec_with_capacity(writes.len())?;
    for statement in writes {
        counts.push(execute(connection, statement, fault_probe).await?);
    }
    Ok(counts)
}

pub(super) async fn execute(
    connection: &turso::Connection,
    statement: SqlStatement,
    fault_probe: Option<&dyn crate::SqlFaultProbe>,
) -> StorageResult<u64> {
    check_statement(fault_probe, SqlFaultOperation::Execute, statement.sql()).inspect_err(
        |error| {
            trace_native_failure(NativeEngine::Turso, NativeOperation::SqlExecute, error);
        },
    )?;
    let wave =
        crate::fault_injection::SqlWave::start_plain(fault_probe, &[statement.sql()]).await?;
    let (sql, values) = statement.into_native_parts::<turso::Value>()?;
    let mut prepared = connection.prepare(&sql).await.map_err(map_driver_error)?;
    let changed = prepared
        .execute(values)
        .await
        .map_err(map_driver_error)
        .inspect_err(|error| {
            trace_native_failure(NativeEngine::Turso, NativeOperation::SqlExecute, error)
        })?;
    crate::fault_injection::end_wave(wave);
    observe_statement(fault_probe, SqlFaultOperation::Execute, changed);
    Ok(changed)
}

pub(super) async fn query(
    connection: &turso::Connection,
    statement: SqlStatement,
    max_bytes: NonZeroUsize,
    fault_probe: Option<&dyn crate::SqlFaultProbe>,
) -> StorageResult<SqlQueryPage> {
    let result = async {
        check_statement(fault_probe, SqlFaultOperation::Query, statement.sql())?;
        let wave =
            crate::fault_injection::SqlWave::start_plain(fault_probe, &[statement.sql()]).await?;
        let (sql, values) = statement.into_native_parts::<turso::Value>()?;
        let mut prepared = connection.prepare(&sql).await.map_err(map_driver_error)?;
        let mut cursor = prepared.query(values).await.map_err(map_driver_error)?;
        let width = cursor.column_count();
        let mut page = SqlQueryPage::new();
        while let Some(row) = cursor.next().await.map_err(map_driver_error)? {
            if !page.push(decode_row(&row, width)?, max_bytes)? {
                break;
            }
        }
        crate::fault_injection::end_wave(wave);
        Ok(observe_query(fault_probe, &sql, page))
    }
    .await;
    result.inspect_err(|error| {
        trace_native_failure(NativeEngine::Turso, NativeOperation::SqlQuery, error)
    })
}
