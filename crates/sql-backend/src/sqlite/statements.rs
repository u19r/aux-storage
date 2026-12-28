//! One canonical driver path for point and batch statements on the native
//! worker.
use std::num::NonZeroUsize;

use storage_common::diagnostics::{NativeEngine, NativeOperation, trace_native_failure};
use storage_types::{StorageError, StorageResult};

use super::{error::map_driver_error, value::decode_row};
use crate::{
    SqlFaultOperation, SqlQueryPage, SqlStatement,
    fault_injection::{check_statement, observe_query, observe_statement},
};

pub(super) struct NativeStatements<'native> {
    connection: &'native rusqlite::Connection,
    /// `false` in a ReadOnly attempt: a statement that SQLite does not classify
    /// as read-only is refused before it runs.
    writes: bool,
    // A query that SQLite does not classify as read-only, such as
    // `UPDATE ... RETURNING`, can change the database.
    wrote: std::cell::Cell<bool>,
    fault_probe: Option<&'native dyn crate::SqlFaultProbe>,
}

impl<'native> NativeStatements<'native> {
    pub(super) fn new(
        connection: &'native rusqlite::Connection,
        writes: bool,
        fault_probe: Option<&'native dyn crate::SqlFaultProbe>,
    ) -> Self {
        Self {
            connection,
            writes,
            wrote: std::cell::Cell::new(false),
            fault_probe,
        }
    }

    /// Whether a query prepared here was not read-only.
    pub(super) fn wrote(&self) -> bool {
        self.wrote.get()
    }

    pub(super) fn query(
        &self,
        statement: SqlStatement,
        max_bytes: NonZeroUsize,
    ) -> StorageResult<SqlQueryPage> {
        self.require_inputs(std::iter::once(&statement))?;
        self.query_qualified(&statement, max_bytes, &mut None)
    }

    pub(super) fn query_batch(
        &self,
        statements: Vec<(SqlStatement, crate::ReadProtection)>,
        max_bytes: NonZeroUsize,
    ) -> StorageResult<Vec<SqlQueryPage>> {
        self.require_inputs(statements.iter().map(|(statement, _)| statement))?;
        let mut pages = storage_types::try_vec_with_capacity(statements.len())?;
        let mut statements = statements.into_iter().peekable();
        let mut prepared = None;
        while let Some((statement, _)) = statements.next() {
            pages.push(self.query_qualified(&statement, max_bytes, &mut prepared)?);
            // Consecutive point reads share the same SQL. Release each set of
            // binds as we go and return the handle to the cache at each change.
            if statements
                .peek()
                .is_none_or(|(next, _)| next.sql() != statement.sql())
            {
                prepared = None;
            }
        }
        Ok(pages)
    }

    pub(super) fn execute(&self, statement: SqlStatement) -> StorageResult<u64> {
        self.require_inputs(std::iter::once(&statement))?;
        self.execute_qualified(statement)
    }

    pub(super) fn execute_batch(&self, statements: Vec<SqlStatement>) -> StorageResult<Vec<u64>> {
        self.require_inputs(&statements)?;
        let mut counts = storage_types::try_vec_with_capacity(statements.len())?;
        for statement in statements {
            counts.push(self.execute_qualified(statement)?);
        }
        Ok(counts)
    }

    fn require_inputs<'input>(
        &self,
        statements: impl IntoIterator<Item = &'input SqlStatement>,
    ) -> StorageResult<()> {
        let limits = super::record_limits::SqliteRecordLimits::load_connection(self.connection)
            .map_err(map_driver_error)?;
        for statement in statements {
            limits.require_statement(statement)?;
        }
        Ok(())
    }

    fn query_qualified(
        &self,
        statement: &SqlStatement,
        max_bytes: NonZeroUsize,
        prepared: &mut Option<rusqlite::CachedStatement<'native>>,
    ) -> StorageResult<SqlQueryPage> {
        let result = (|| {
            let sql = statement.sql();
            check_statement(self.fault_probe, SqlFaultOperation::Query, sql)?;
            let handle = match prepared {
                Some(handle) => {
                    handle.clear_bindings();
                    handle
                }
                None => prepared.insert(
                    self.connection
                        .prepare_cached(sql)
                        .map_err(map_driver_error)?,
                ),
            };
            let page = self.load_rows(handle, statement.binds(), max_bytes)?;
            Ok(observe_query(self.fault_probe, sql, page))
        })();
        result.inspect_err(|error| {
            trace_native_failure(NativeEngine::Sqlite, NativeOperation::SqlQuery, error)
        })
    }

    fn execute_qualified(&self, statement: SqlStatement) -> StorageResult<u64> {
        let result = (|| {
            check_statement(
                self.fault_probe,
                SqlFaultOperation::Execute,
                statement.sql(),
            )?;
            let mut prepared = self
                .connection
                .prepare_cached(statement.sql())
                .map_err(map_driver_error)?;
            let affected = prepared
                .execute(rusqlite::params_from_iter(statement.binds()))
                .map_err(map_driver_error)?;
            let affected = u64::try_from(affected)
                .map_err(|_| StorageError::internal("SQLite affected count overflow"))?;
            observe_statement(self.fault_probe, SqlFaultOperation::Execute, affected);
            Ok(affected)
        })();
        result.inspect_err(|error| {
            trace_native_failure(NativeEngine::Sqlite, NativeOperation::SqlExecute, error)
        })
    }

    fn load_rows(
        &self,
        prepared: &mut rusqlite::Statement<'_>,
        values: &[crate::SqlValue],
        max_bytes: NonZeroUsize,
    ) -> StorageResult<SqlQueryPage> {
        if !prepared.readonly() {
            if !self.writes {
                return Err(StorageError::internal(
                    "SQLite ReadOnly attempt refused a writing statement",
                ));
            }
            self.wrote.set(true);
        }
        let mut cursor = prepared
            .query(rusqlite::params_from_iter(values))
            .map_err(map_driver_error)?;
        let mut page = SqlQueryPage::new();
        let Some(first) = cursor.next().map_err(map_driver_error)? else {
            return Ok(page);
        };
        // The first row is always admitted. Look ahead before reserving the
        // row list so single-row reads use one slot and scans still grow
        // geometrically from the usual initial capacity.
        let first = crate::SqlRow::try_from(decode_row(first)?.as_slice())?;
        let mut next = cursor.next().map_err(map_driver_error)?;
        if next.is_none() {
            page.rows
                .try_reserve_exact(1)
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        }
        page.push(first, max_bytes)?;
        while let Some(row) = next {
            if !page.push_view(decode_row(row)?, max_bytes)? {
                break;
            }
            next = cursor.next().map_err(map_driver_error)?;
        }
        Ok(page)
    }
}
