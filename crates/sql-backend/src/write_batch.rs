//! Reusable multi-row upsert and delete lowering for item relation writes.
//!
//! One logical attempt still owns one native transaction. Grouping equal-shape
//! rows into one statement only removes redundant native round trips; every
//! row keeps its own conflict decision and count fence.

use std::borrow::Cow;

use storage_types::{StorageError, StorageResult};

use crate::{
    SqlLayout, SqlStatement, SqlValue, constants::MULTI_ROW_WRITE_BINDS, statement::SqlText,
};

/// The invariant column list and conflict target for one physical relation.
#[derive(PartialEq, Eq)]
pub(crate) struct UpsertShape {
    columns: Vec<Cow<'static, str>>,
    numeric_columns: Vec<bool>,
    conflict_columns: Vec<String>,
    identity_columns: Vec<String>,
}

impl UpsertShape {
    pub(crate) fn try_new(
        columns: Vec<Cow<'static, str>>,
        numeric_columns: Vec<bool>,
        conflict_columns: Vec<String>,
    ) -> StorageResult<Self> {
        if columns.is_empty()
            || columns.len() != numeric_columns.len()
            || conflict_columns.is_empty()
            || conflict_columns.len() >= columns.len()
        {
            return Err(StorageError::internal(
                "SQL upsert shape has inconsistent columns",
            ));
        }
        Ok(Self {
            columns,
            numeric_columns,
            conflict_columns,
            identity_columns: Vec::new(),
        })
    }

    pub(crate) fn with_identity_columns(mut self, columns: Vec<String>) -> Self {
        self.identity_columns = columns;
        self
    }
}

impl WriteShape for UpsertShape {
    const GROUP_ERROR: &'static str = "SQL upsert rows for one relation have different shapes";

    fn expected_count(rows: usize) -> crate::catalog::SqlDynamoCount {
        crate::catalog::SqlDynamoCount::ExactlyRows(rows)
    }

    fn width(&self) -> usize {
        self.columns.len()
    }

    fn render_into(
        &self,
        sql: &mut SqlText,
        engine: impl SqlLayout,
        relation: &str,
        rows: Vec<Vec<SqlValue>>,
    ) -> StorageResult<Vec<SqlValue>> {
        let mut binds = reserve_row_binds(rows.len(), self.width())?;
        sql.append(format_args!("INSERT INTO \"{relation}\" ("))?;
        sql.append_columns(self.columns.iter())?;
        sql.append(format_args!(") VALUES "))?;
        append_rows::<false>(sql, engine, rows, &self.numeric_columns, &mut binds)?;
        sql.append(format_args!(" ON CONFLICT ("))?;
        sql.append_columns(self.conflict_columns.iter())?;
        sql.append(format_args!(") DO UPDATE SET "))?;
        sql.append_assignments(self.columns.iter().skip(self.conflict_columns.len()))?;
        for (ordinal, column) in self.identity_columns.iter().enumerate() {
            sql.append(format_args!(
                "{}\"{relation}\".",
                if ordinal == 0 { " WHERE " } else { " AND " }
            ))?;
            sql.append_columns(std::iter::once(column))?;
            sql.append(format_args!("=excluded."))?;
            sql.append_columns(std::iter::once(column))?;
        }
        Ok(binds)
    }
}

/// The invariant key columns for one physical relation delete.
#[derive(PartialEq, Eq)]
pub(crate) struct DeleteShape {
    columns: Vec<String>,
    numeric_columns: Vec<bool>,
}

impl DeleteShape {
    pub(crate) fn try_new(columns: Vec<String>, numeric_columns: Vec<bool>) -> StorageResult<Self> {
        if columns.is_empty() || columns.len() != numeric_columns.len() {
            return Err(StorageError::internal(
                "SQL delete shape has inconsistent columns",
            ));
        }
        Ok(Self {
            columns,
            numeric_columns,
        })
    }
}

impl WriteShape for DeleteShape {
    const GROUP_ERROR: &'static str = "SQL delete rows for one relation have different shapes";

    fn expected_count(rows: usize) -> crate::catalog::SqlDynamoCount {
        crate::catalog::SqlDynamoCount::AtMostRows(rows)
    }

    fn width(&self) -> usize {
        self.columns.len()
    }

    fn render_into(
        &self,
        sql: &mut SqlText,
        engine: impl SqlLayout,
        relation: &str,
        rows: Vec<Vec<SqlValue>>,
    ) -> StorageResult<Vec<SqlValue>> {
        let mut binds = reserve_row_binds(rows.len(), self.width())?;
        sql.append(format_args!("DELETE FROM \"{relation}\" WHERE ("))?;
        sql.append_columns(&self.columns)?;
        sql.append(format_args!(") IN (VALUES "))?;
        append_rows::<true>(sql, engine, rows, &self.numeric_columns, &mut binds)?;
        sql.append(format_args!(")"))?;
        Ok(binds)
    }
}

fn reserve_row_binds(rows: usize, width: usize) -> StorageResult<Vec<SqlValue>> {
    let capacity = rows
        .checked_mul(width)
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    storage_types::try_vec_with_capacity(capacity).map_err(StorageError::from)
}

fn append_rows<const DELETE: bool>(
    sql: &mut SqlText,
    engine: impl SqlLayout,
    rows: Vec<Vec<SqlValue>>,
    numeric_columns: &[bool],
    binds: &mut Vec<SqlValue>,
) -> StorageResult<()> {
    let mut position = 0;
    for (row_index, row) in rows.into_iter().enumerate() {
        if row.len() != numeric_columns.len() {
            return Err(StorageError::internal(if DELETE {
                "SQL delete row width differs from its shape"
            } else {
                "SQL upsert row width differs from its shape"
            }));
        }
        sql.append(format_args!("{}(", if row_index == 0 { "" } else { ", " }))?;
        for (column, value) in row.into_iter().enumerate() {
            if column > 0 {
                sql.append(format_args!(", "))?;
            }
            position += 1;
            let cast_binary = DELETE
                && engine.engine() == crate::SqlEngine::Postgres
                && matches!(value, SqlValue::Blob(_));
            if cast_binary {
                sql.append(format_args!("CAST("))?;
            }
            sql.append_parameter(engine.engine(), position, numeric_columns[column])?;
            if cast_binary {
                sql.append(format_args!(" AS BYTEA)"))?;
            }
            binds.push(value);
        }
        sql.append(format_args!(")"))?;
    }
    Ok(())
}

pub(crate) trait WriteShape: Eq {
    const GROUP_ERROR: &'static str;

    fn width(&self) -> usize;

    fn expected_count(rows: usize) -> crate::catalog::SqlDynamoCount;

    fn render_into(
        &self,
        sql: &mut SqlText,
        engine: impl SqlLayout,
        relation: &str,
        rows: Vec<Vec<SqlValue>>,
    ) -> StorageResult<Vec<SqlValue>>;

    fn render(
        &self,
        engine: impl SqlLayout,
        relation: &str,
        rows: Vec<Vec<SqlValue>>,
    ) -> StorageResult<SqlStatement> {
        let mut sql = SqlText::default();
        let binds = self.render_into(&mut sql, engine, relation, rows)?;
        Ok(SqlStatement::new(sql.finish()?, binds))
    }

    fn render_counted(
        &self,
        engine: impl SqlLayout,
        relation: &str,
        rows: Vec<Vec<SqlValue>>,
    ) -> StorageResult<crate::SqlCountedWrite> {
        let count = Self::expected_count(rows.len());
        let mut sql = SqlText::start_counted_write()?;
        let binds = self.render_into(&mut sql, engine, relation, rows)?;
        sql.finish_counted_write(
            binds,
            count,
            crate::catalog::SqlDynamoWriteKind::Primary.error_factory(),
        )
    }
}

pub(crate) type PreparedUpsertRow = PreparedWriteRow<UpsertShape>;
pub(crate) type PreparedDeleteRow = PreparedWriteRow<DeleteShape>;
pub(crate) type UpsertGroups = WriteGroups<UpsertShape>;
pub(crate) type DeleteGroups = WriteGroups<DeleteShape>;

/// A bound row ready to join the statement batch for its physical relation.
pub(crate) struct PreparedWriteRow<S> {
    pub(crate) relation: String,
    pub(crate) shape: S,
    pub(crate) binds: Vec<SqlValue>,
}

pub(crate) struct WriteGroups<S> {
    groups: Vec<WriteGroup<S>>,
}

struct WriteGroup<S> {
    relation: String,
    shape: S,
    rows: Vec<Vec<SqlValue>>,
}

impl<S> Default for WriteGroups<S> {
    fn default() -> Self {
        Self { groups: Vec::new() }
    }
}

impl<S: WriteShape> WriteGroups<S> {
    pub(crate) fn stage(&mut self, row: PreparedWriteRow<S>) -> StorageResult<()> {
        if let Some(group) = self
            .groups
            .iter_mut()
            .find(|group| group.relation == row.relation)
        {
            if group.shape != row.shape {
                return Err(StorageError::internal(S::GROUP_ERROR));
            }
            group
                .rows
                .try_reserve(1)
                .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
            group.rows.push(row.binds);
            return Ok(());
        }
        self.groups
            .try_reserve(1)
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        self.groups.push(WriteGroup {
            relation: row.relation,
            shape: row.shape,
            rows: vec![row.binds],
        });
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn into_statements(
        self,
        engine: impl SqlLayout,
    ) -> StorageResult<Vec<(SqlStatement, usize)>> {
        let mut statements = Vec::new();
        self.for_each_batch(|shape, relation, rows| {
            let count = rows.len();
            statements.push((shape.render(engine, relation, rows)?, count));
            Ok(())
        })?;
        Ok(statements)
    }

    pub(crate) fn for_each_batch(
        self,
        mut render: impl FnMut(&S, &str, Vec<Vec<SqlValue>>) -> StorageResult<()>,
    ) -> StorageResult<()> {
        for group in self.groups {
            let width = group.shape.width();
            let rows_per_statement = (MULTI_ROW_WRITE_BINDS / width.max(1)).max(1);
            let mut rows = group.rows;
            while !rows.is_empty() {
                let batch_len = rows.len().min(rows_per_statement);
                let remaining = rows.split_off(batch_len);
                let batch = std::mem::replace(&mut rows, remaining);
                render(&group.shape, &group.relation, batch)?;
            }
        }
        Ok(())
    }
}
