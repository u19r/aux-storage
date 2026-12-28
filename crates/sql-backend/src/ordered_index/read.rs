use storage_types::{StorageError, StorageResult};

use super::{OrderedPage, models::OrderedRow};
use crate::{SqlEngine, SqlLayout, SqlValue};

#[cfg(all(test, feature = "postgres"))]
pub(crate) async fn read_page<A: crate::SqlAttempt>(
    attempt: &mut A,
    engine: impl SqlLayout,
    range: super::OrderedRange<'_>,
) -> StorageResult<OrderedPage> {
    let page = attempt
        .query(
            super::range_statement(engine, range)?,
            storage_types::ReadProtection::Snapshot,
            crate::constants::TERMINAL_RANGE_READ_BYTES,
        )
        .await?;
    decode_page(engine, page)
}

pub(crate) fn decode_page(
    engine: impl SqlLayout,
    mut page: crate::SqlQueryPage,
) -> StorageResult<OrderedPage> {
    let mut _visits = 0;
    if engine.engine() == SqlEngine::Postgres {
        let header = if page.rows.is_empty() {
            return Err(StorageError::internal(
                "ordered radix scan has no diagnostics",
            ));
        } else {
            page.rows.remove(0)
        };
        let fields = header.into_values();
        let [_, _, _, _, SqlValue::Integer(count), SqlValue::Integer(0)] = fields.as_slice() else {
            return Err(StorageError::internal(
                "ordered radix scan exceeded its structural bound",
            ));
        };
        _visits = u64::try_from(*count)
            .map_err(|_| StorageError::internal("ordered radix visits are negative"))?;
    }
    let rows = page
        .rows
        .into_iter()
        .map(|row| {
            let fields: [SqlValue; 6] = row
                .into_values()
                .try_into()
                .map_err(|_| StorageError::internal("ordered radix result width differs"))?;
            let [
                _,
                SqlValue::Blob(key),
                SqlValue::Blob(value),
                SqlValue::Integer(bytes),
                _,
                _,
            ] = fields
            else {
                return Err(StorageError::internal("ordered radix result types differ"));
            };
            Ok(OrderedRow {
                key,
                value,
                evaluated_bytes: u64::try_from(bytes)
                    .map_err(|_| StorageError::internal("ordered row size is negative"))?,
            })
        })
        .collect::<StorageResult<Vec<_>>>()?;
    Ok(OrderedPage {
        rows,
        more: page.more,
        #[cfg(all(test, feature = "postgres"))]
        visits: _visits,
    })
}
