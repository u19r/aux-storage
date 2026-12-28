//! SQL storage of the store's stream-enable stamp.

use storage_provider::{CATALOG_READ_BYTES, StreamLabelClockAttempt};
use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::{
    ColumnIndex, ReadProtection, SqlAttempt, SqlLayout, SqlValue, catalog::SqlCatalogAttempt,
    stream_label_clock_sql_statements as sql_statements,
};

impl<A: SqlAttempt, L: SqlLayout> StreamLabelClockAttempt for SqlCatalogAttempt<'_, A, L> {
    async fn load_stream_label_clock(&mut self) -> StorageResult<Option<TimestampMillis>> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            let page = catalog
                .attempt
                .query(
                    sql_statements::load_clock(catalog.engine),
                    ReadProtection::Conflict,
                    CATALOG_READ_BYTES,
                )
                .await?;
            page.optional_row("SQL stream label clock is invalid")?
                .map(|row| match row.value(ColumnIndex::new(0))? {
                    SqlValue::Integer(value) => Ok(TimestampMillis::from_timestamp(*value)),
                    _ => Err(StorageError::internal(
                        "SQL stream label clock has invalid type",
                    )),
                })
                .transpose()
        })
    }

    async fn store_stream_label_clock(&mut self, stamp: TimestampMillis) -> StorageResult<()> {
        infrastructure_provider::with_physical_record_attempt!(self, catalog, {
            catalog
                .attempt
                .execute(sql_statements::store_clock(catalog.engine, stamp))
                .await
                .map(|_| ())
        })
    }
}
