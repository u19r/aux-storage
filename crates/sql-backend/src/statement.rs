use std::{borrow::Cow, ops::Deref, sync::Arc};

#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
use storage_types::{InfrastructureContext, StorageError};
#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
use storage_types::{InfrastructureResultKind, StorageResult};

use crate::SqlValue;

/// A concern-rendered DML statement whose affected-row assertion runs on the
/// server.
pub struct SqlCountedWrite {
    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "only the Postgres driver reads counted writes")
    )]
    statement: SqlStatement,
    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "only the Postgres driver reads counted writes")
    )]
    assertion_error: fn() -> storage_types::StorageError,
}

impl SqlCountedWrite {
    /// A physical native function supplies the usual changed-count and
    /// assertion columns. Its internal statements share this caller's
    /// transaction.
    pub(crate) fn from_counted_query(
        statement: SqlStatement,
        assertion_error: fn() -> storage_types::StorageError,
    ) -> Self {
        Self {
            statement,
            assertion_error,
        }
    }

    #[cfg(feature = "postgres")]
    pub(crate) fn statement(&self) -> &SqlStatement {
        &self.statement
    }

    #[cfg_attr(
        not(feature = "postgres"),
        expect(dead_code, reason = "only the Postgres driver reads counted writes")
    )]
    pub(crate) fn into_parts(self) -> (SqlStatement, fn() -> storage_types::StorageError) {
        (self.statement, self.assertion_error)
    }
}

/// SQLite and Turso can pass one rendered string through the whole batch.
/// Postgres can append a different lock suffix during native preparation.
#[derive(Clone)]
pub(crate) enum StatementSource {
    Single(Cow<'static, str>),
    Shared(Arc<String>),
}

impl StatementSource {
    pub(crate) fn for_reads(
        engine: crate::SqlEngine,
        sql: String,
        count: usize,
    ) -> impl Iterator<Item = Self> {
        let source = if count > 1 && engine != crate::SqlEngine::Postgres {
            // Sharing the String keeps its existing buffer even for a pair.
            Self::Shared(Arc::new(sql))
        } else {
            Self::Single(Cow::Owned(sql))
        };
        std::iter::repeat_n(source, count)
    }

    pub(crate) fn bind(self, binds: Vec<SqlValue>) -> SqlStatement {
        SqlStatement { sql: self, binds }
    }
}

impl Deref for StatementSource {
    type Target = str;

    fn deref(&self) -> &str {
        match self {
            Self::Single(sql) => sql,
            Self::Shared(sql) => sql,
        }
    }
}

impl AsRef<str> for StatementSource {
    fn as_ref(&self) -> &str {
        self
    }
}

/// One already-rendered SQL statement and its typed binds.
///
/// Construction belongs to the SQL family lowerer. The native driver must
/// pass `binds` as parameters, never concatenate their contents into `sql`.
pub struct SqlStatement {
    sql: StatementSource,
    binds: Vec<SqlValue>,
}

impl SqlStatement {
    #[must_use]
    pub fn new(sql: impl Into<Cow<'static, str>>, binds: Vec<SqlValue>) -> Self {
        StatementSource::Single(sql.into()).bind(binds)
    }

    #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
    pub(crate) fn charge_work(
        &self,
        settlement: &storage_types::NativeAttemptSettlement,
    ) -> storage_types::StorageResult<()> {
        let bytes = self.binds.iter().try_fold(self.sql.len(), |bytes, value| {
            bytes
                .checked_add(value.byte_len())
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<SqlValue>()))
                .ok_or(storage_types::AttemptFailure::CAPACITY)
        })?;
        settlement.charge_data(bytes)
    }

    #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
    pub(crate) fn charge_batch_work<'a>(
        settlement: &storage_types::NativeAttemptSettlement,
        statements: impl ExactSizeIterator<Item = &'a Self>,
    ) -> StorageResult<()> {
        settlement.charge_calls(statements.len())?;
        for statement in statements {
            statement.charge_work(settlement)?;
        }
        Ok(())
    }

    #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
    pub(crate) fn charge_write_counts(
        settlement: &storage_types::NativeAttemptSettlement,
        counts: usize,
    ) -> StorageResult<()> {
        let bytes = counts
            .checked_mul(std::mem::size_of::<u64>())
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        settlement.charge_data(bytes)
    }

    #[must_use]
    pub fn into_parts(self) -> (Cow<'static, str>, Vec<SqlValue>) {
        let sql = match self.sql {
            StatementSource::Single(sql) => sql,
            StatementSource::Shared(sql) => Cow::Owned(Arc::unwrap_or_clone(sql)),
        };
        (sql, self.binds)
    }

    #[cfg(feature = "sqlite")]
    pub(crate) fn binds(&self) -> &[SqlValue] {
        &self.binds
    }

    #[cfg(feature = "turso")]
    pub(crate) fn into_native_parts<V: From<SqlValue>>(
        self,
    ) -> StorageResult<(StatementSource, Vec<V>)> {
        let mut values = storage_types::try_vec_with_capacity(self.binds.len())?;
        for value in self.binds {
            values.push(V::from(value));
        }
        Ok((self.sql, values))
    }

    #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
    pub(crate) fn input_shape(&self) -> StorageResult<StatementInputShape> {
        if self.sql.contains('\0') {
            return Err(invalid_input());
        }
        let mut shape = StatementInputShape {
            sql_bytes: self.sql.len(),
            parameters: self.binds.len(),
            value_bytes: 0,
            text_values: 0,
            maximum_value_bytes: 0,
        };
        for value in &self.binds {
            let bytes = value.byte_len();
            shape.value_bytes = shape
                .value_bytes
                .checked_add(bytes)
                .ok_or_else(invalid_input)?;
            shape.maximum_value_bytes = shape.maximum_value_bytes.max(bytes);
            if matches!(value, SqlValue::Text(_)) {
                shape.text_values += 1;
            }
        }
        Ok(shape)
    }

    #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
    pub(crate) fn sql(&self) -> &str {
        &self.sql
    }
}

#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
pub(crate) struct StatementInputShape {
    pub(crate) sql_bytes: usize,
    pub(crate) parameters: usize,
    pub(crate) value_bytes: usize,
    pub(crate) text_values: usize,
    maximum_value_bytes: usize,
}

#[cfg(feature = "sqlite")]
impl StatementInputShape {
    pub(crate) fn require_limits(
        &self,
        sql_bytes: usize,
        parameters: usize,
        value_bytes: usize,
    ) -> StorageResult<()> {
        if self.sql_bytes > sql_bytes
            || self.parameters > parameters
            || self.maximum_value_bytes > value_bytes
        {
            return Err(storage_types::AttemptFailure::CAPACITY.into());
        }
        Ok(())
    }
}

#[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
fn invalid_input() -> StorageError {
    InfrastructureResultKind::InvalidBound {
        context: InfrastructureContext::NativeCapacity,
    }
    .into()
}

/// Fallible physical SQL rendering. Bind values never enter this syntax buffer.
#[derive(Default)]
pub(crate) struct SqlText {
    text: String,
    rejected: bool,
}

pub(crate) enum ReadKeyCast {
    Plain,
    Numeric,
    Blob,
    Text,
}

/// Wrap one already-rendered DML statement as a counted write (Postgres
/// `finish_write_batch`). The text is unchanged inside the CTE.
pub(crate) fn counted_write(
    sql: &str,
    binds: impl FnOnce() -> storage_types::StorageResult<Vec<SqlValue>>,
    count: crate::catalog::SqlDynamoCount,
    assertion_error: fn() -> storage_types::StorageError,
) -> storage_types::StorageResult<SqlCountedWrite> {
    let mut text = SqlText::start_counted_write()?;
    text.append(format_args!("{sql}"))?;
    text.finish_counted_write(binds()?, count, assertion_error)
}

impl SqlText {
    pub(crate) fn start_counted_write() -> storage_types::StorageResult<Self> {
        let mut sql = Self::default();
        sql.append(format_args!("WITH changed AS ("))?;
        Ok(sql)
    }

    pub(crate) fn finish_counted_write(
        mut self,
        binds: Vec<SqlValue>,
        count: crate::catalog::SqlDynamoCount,
        assertion_error: fn() -> storage_types::StorageError,
    ) -> storage_types::StorageResult<SqlCountedWrite> {
        let (comparison, rows) = match count {
            crate::catalog::SqlDynamoCount::ExactlyOne => ("=", 1),
            crate::catalog::SqlDynamoCount::ExactlyRows(rows) => ("=", rows),
            crate::catalog::SqlDynamoCount::AtMostRows(rows) => ("<=", rows),
            crate::catalog::SqlDynamoCount::Unbounded => {
                // The same two columns; the second is the constant 1 that a
                // passed assertion returns.
                self.append(format_args!(
                    " RETURNING 1) SELECT count(*)::bigint, 1::bigint FROM changed"
                ))?;
                return Ok(SqlCountedWrite {
                    statement: SqlStatement::new(self.finish()?, binds),
                    assertion_error,
                });
            }
        };
        let rows = i64::try_from(rows).map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        // Bind the expected count: the text has one shape for each write body,
        // so a connection parses it once.
        let mut binds = binds;
        binds.push(SqlValue::Integer(rows));
        self.append(format_args!(
            " RETURNING 1) SELECT count(*)::bigint, (1 / ((count(*) {comparison} \
             ${}::bigint)::integer))::bigint FROM changed",
            binds.len()
        ))?;
        Ok(SqlCountedWrite {
            statement: SqlStatement::new(self.finish()?, binds),
            assertion_error,
        })
    }

    pub(crate) fn append(
        &mut self,
        arguments: std::fmt::Arguments<'_>,
    ) -> storage_types::StorageResult<()> {
        let result = std::fmt::write(self, arguments);
        if result.is_err() || self.rejected {
            self.rejected = true;
            return Err(storage_types::AttemptFailure::CAPACITY.into());
        }
        Ok(())
    }

    pub(crate) fn append_columns<I>(&mut self, names: I) -> storage_types::StorageResult<()>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        for (ordinal, name) in names.into_iter().enumerate() {
            self.append(format_args!(
                "{}\"{}\"",
                if ordinal == 0 { "" } else { ", " },
                name.as_ref()
            ))?;
        }
        Ok(())
    }

    pub(crate) fn append_assignments<I>(&mut self, names: I) -> storage_types::StorageResult<()>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        for (ordinal, name) in names.into_iter().enumerate() {
            let name = name.as_ref();
            self.append(format_args!(
                "{}\"{name}\" = excluded.\"{name}\"",
                if ordinal == 0 { "" } else { ", " }
            ))?;
        }
        Ok(())
    }

    pub(crate) fn append_parameter(
        &mut self,
        engine: crate::SqlEngine,
        position: usize,
        numeric: bool,
    ) -> storage_types::StorageResult<()> {
        self.append(format_args!(
            "{}{}{position}{}",
            if numeric { "CAST(" } else { "" },
            engine.placeholder_prefix(),
            if numeric { " AS TEXT)::NUMERIC" } else { "" }
        ))
    }

    /// Finish the requested CTE with ordinal-tagged keys. Binds already
    /// present in the statement keep their original positions.
    pub(crate) fn append_ordinal_keys<Row>(
        &mut self,
        engine: crate::SqlEngine,
        binds: &mut Vec<SqlValue>,
        rows: impl IntoIterator<Item = Row>,
    ) -> storage_types::StorageResult<()>
    where
        Row: IntoIterator<Item = storage_types::StorageResult<(SqlValue, ReadKeyCast)>>,
    {
        self.append(format_args!(") AS (VALUES "))?;
        for (ordinal, row) in rows.into_iter().enumerate() {
            self.append(format_args!(
                "{}({ordinal}",
                if ordinal == 0 { "" } else { ", " }
            ))?;
            for value in row {
                let (value, cast) = value?;
                binds.push(value);
                self.append(format_args!(", "))?;
                let index = binds.len();
                match (engine, cast) {
                    (crate::SqlEngine::Postgres, ReadKeyCast::Numeric) => {
                        self.append_parameter(engine, index, true)?;
                    }
                    (
                        crate::SqlEngine::Postgres,
                        cast @ (ReadKeyCast::Blob | ReadKeyCast::Text),
                    ) => {
                        let name = if matches!(cast, ReadKeyCast::Blob) {
                            "BYTEA"
                        } else {
                            "TEXT"
                        };
                        self.append(format_args!("CAST(${index} AS {name})"))?;
                    }
                    _ => self.append_parameter(engine, index, false)?,
                }
            }
            self.append(format_args!(")"))?;
        }
        self.append(format_args!(")"))
    }

    pub(crate) fn finish(self) -> storage_types::StorageResult<String> {
        if self.rejected {
            return Err(storage_types::AttemptFailure::CAPACITY.into());
        }
        Ok(self.text)
    }

    pub(crate) fn render(
        arguments: std::fmt::Arguments<'_>,
    ) -> storage_types::StorageResult<String> {
        let mut text = Self::default();
        text.append(arguments)?;
        text.finish()
    }
}

impl std::fmt::Write for SqlText {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        if self.rejected || self.text.try_reserve(text.len()).is_err() {
            self.rejected = true;
            return Err(std::fmt::Error);
        }
        self.text.push_str(text);
        Ok(())
    }
}
