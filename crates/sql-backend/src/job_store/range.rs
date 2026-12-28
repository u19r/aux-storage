use std::num::NonZeroUsize;

use scheduled_bg_jobs::store::{RangeEntry, RangePage, RangeRequest};
use storage_provider::{
    RawOrderedJobStoreError,
    job_store::{decode_job_range_entry, finish_range_page, job_range_byte_budget},
};

use super::{SqlRawOrderedJobStore, sql_statements};
use crate::{ReadProtection, SqlAttempt, SqlBackend, SqlValue};

pub(super) async fn read<B: SqlBackend + 'static>(
    store: &SqlRawOrderedJobStore<B>,
    request: &RangeRequest,
) -> Result<RangePage, RawOrderedJobStoreError> {
    let statement = sql_statements::range(store.engine, request)?;
    let budget = job_range_byte_budget(request, store.capabilities)?;
    let max_bytes = NonZeroUsize::new(budget).ok_or_else(|| {
        RawOrderedJobStoreError::Backend(storage_types::StorageError::internal(
            "SQL scheduled job range budget is zero",
        ))
    })?;
    let page = store
        .read(move |attempt| {
            Box::pin(async move {
                attempt
                    .query(statement, ReadProtection::Snapshot, max_bytes)
                    .await
            })
        })
        .await?;
    let rows = page
        .rows
        .into_iter()
        .map(|row| decode_entry(row, store.capabilities.max_value_bytes().get()));
    finish_range_page(request, rows, page.more)
}

fn decode_entry(
    row: crate::SqlRow,
    max_value_bytes: usize,
) -> Result<RangeEntry, RawOrderedJobStoreError> {
    let mut values = row.into_values().into_iter();
    let (Some(SqlValue::Blob(key)), Some(SqlValue::Blob(value)), None) =
        (values.next(), values.next(), values.next())
    else {
        return Err(RawOrderedJobStoreError::Corrupt("scheduled job range row"));
    };
    decode_job_range_entry(key, value, max_value_bytes)
}
