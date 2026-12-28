use rusqlite::types::{ToSqlOutput, ValueRef};
use smallvec::SmallVec;
use storage_types::StorageResult;

use super::error::map_driver_error;
use crate::{SqlValue, row_view::SqlValueRef};

pub(super) fn decode_row<'native>(
    row: &'native rusqlite::Row<'_>,
) -> StorageResult<SmallVec<[SqlValueRef<'native>; 3]>> {
    // Item reads return one column and catalog stamps return three.
    let mut cells = SmallVec::new();
    cells
        .try_reserve_exact(row.as_ref().column_count())
        .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
    for index in 0..row.as_ref().column_count() {
        let cell = match row.get_ref(index).map_err(map_driver_error)? {
            ValueRef::Null => SqlValueRef::Null,
            ValueRef::Integer(value) => SqlValueRef::Integer(value),
            ValueRef::Real(value) => SqlValueRef::Real(value),
            ValueRef::Text(value) => {
                SqlValueRef::Text(std::str::from_utf8(value).map_err(|_| {
                    storage_types::StorageError::internal("SQLite native operation failed")
                })?)
            }
            ValueRef::Blob(value) => SqlValueRef::Blob(value),
        };
        cells.push(cell);
    }
    Ok(cells)
}

impl rusqlite::ToSql for SqlValue {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::Borrowed(match self {
            Self::Null => ValueRef::Null,
            Self::Integer(value) => ValueRef::Integer(*value),
            Self::Boolean(value) => ValueRef::Integer(i64::from(*value)),
            Self::Real(value) => ValueRef::Real(*value),
            Self::Text(value) => ValueRef::Text(value.as_bytes()),
            Self::Blob(value) => ValueRef::Blob(value),
        }))
    }
}
