//! Ordered stream reads on the caller's KV attempt.
use storage_types::{StorageEnum, StorageError, StorageResult, StreamItemId, StreamName};
use stream_provider::{
    StreamItem, StreamPartitioningMode, StreamReadRequest, StreamRowPage, SystemStreamHistoryRead,
    SystemStreamHistoryReadPage,
};

use super::{range, row};
use crate::{KvAttempt, ReadProtection, catalog::KvCatalogAttempt};

pub(crate) async fn read_system_history_pages<A: KvAttempt>(
    attempt: &mut A,
    protection: ReadProtection,
    reads: &[SystemStreamHistoryRead],
) -> StorageResult<Vec<SystemStreamHistoryReadPage>> {
    let ranges = reads
        .iter()
        .map(|read| {
            let mut range = range::history_range(read)?;
            range.limit =
                std::num::NonZeroU32::new(read.limit + 1).ok_or(StorageEnum::HistoryUnavailable)?;
            Ok(range)
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = attempt.scan_batch(ranges, protection).await?;
    if pages.len() != reads.len() {
        return Err(StorageEnum::HistoryUnavailable.into());
    }
    let mut result = Vec::with_capacity(reads.len());
    let mut addresses = Vec::new();
    let mut keys = Vec::new();
    let mut histories = std::collections::HashSet::new();
    let mut remaining_bytes = crate::constants::SYSTEM_STREAM_PAGE_READ_BYTES.get();
    // Reserve each new table's maximum compact state before hydration so
    // compressed entry images cannot overfill the separate catalog budget.
    let maximum_histories =
        crate::constants::CATALOG_BYTES.get() / crate::catalog::TABLE_HISTORY_STATE_MAX_BYTES;
    let mut prefix_complete = true;
    for (mut page, read) in pages.into_iter().zip(reads) {
        let mut more = page.more || page.entries.len() > read.limit as usize;
        page.entries.truncate(read.limit as usize);
        let mut count = 0;
        for entry in page.entries {
            let position = crate::stream_write::record::decode_position(&read.after, &entry.key)?;
            let reference = crate::stream_write::record::FeedReference::decode(&entry.value)?;
            if reference.encoded_length == 0 {
                return Err(StorageEnum::HistoryUnavailable.into());
            }
            // Admit a complete global prefix before any image hydration. Later
            // references remain unread progress even across lineage pages.
            if !prefix_complete
                || (!addresses.is_empty() && reference.encoded_length > remaining_bytes)
                || (histories.len() == maximum_histories
                    && !histories.contains(&reference.history_id))
            {
                prefix_complete = false;
                more = true;
                continue;
            }
            // The target is soft for one complete first entry: a legal MODIFY
            // can carry two images while SYSTEM publishes only its new image.
            remaining_bytes = remaining_bytes.saturating_sub(reference.encoded_length);
            keys.push(crate::stream_write::key_layout::entry_key(
                reference.history_id,
                &position,
            )?);
            histories.insert(reference.history_id);
            addresses.push((reference, position));
            count += 1;
        }
        result.push((count, more));
    }
    // Entry heads and independent incarnation facts share a native batch;
    // chunked canonical values add the existing bounded hydration wave. The
    // combined allowance uses the admitted complete entries, the separate
    // catalog budget and at most twelve bytes per retirement position. Native
    // value headers still enforce per-value bounds.
    let value_bytes = addresses.iter().try_fold(
        crate::constants::CATALOG_BYTES
            .get()
            .checked_add(
                reads
                    .len()
                    .checked_mul(12)
                    .ok_or(StorageEnum::HistoryUnavailable)?,
            )
            .ok_or(StorageEnum::HistoryUnavailable)?,
        |total, (reference, _)| {
            total
                .checked_add(reference.encoded_length)
                .ok_or(StorageEnum::HistoryUnavailable)
        },
    )?;
    let value_bytes =
        std::num::NonZeroUsize::new(value_bytes).ok_or(StorageEnum::HistoryUnavailable)?;
    let mut histories = histories.into_iter().collect::<Vec<_>>();
    histories.sort_by(|left, right| left.as_ref().cmp(right.as_ref()));
    for history in &histories {
        keys.push(crate::catalog::history_state_key(
            crate::catalog::table_id_from_history(*history)?,
        ));
    }
    keys.extend(
        reads
            .iter()
            .map(|read| crate::stream_write::key_layout::retired_key(&read.after)),
    );
    let mut values = attempt
        .get_batch_bounded(keys, protection, value_bytes)
        .await?;
    if values.len() != addresses.len() + histories.len() + reads.len() {
        return Err(StorageEnum::HistoryUnavailable.into());
    }
    let retired = values.split_off(addresses.len() + histories.len());
    let retired = retired
        .into_iter()
        .zip(reads)
        .map(|(value, read)| decode_retired_position(&read.after, value))
        .collect::<StorageResult<Vec<_>>>()?;
    let metadata_values = values.split_off(addresses.len());
    if metadata_values
        .iter()
        .flatten()
        .map(Vec::len)
        .sum::<usize>()
        > crate::constants::CATALOG_BYTES.get()
    {
        return Err(StorageEnum::HistoryUnavailable.into());
    }
    let states = histories
        .into_iter()
        .zip(metadata_values)
        .map(|(history, bytes)| {
            let state = match bytes {
                Some(bytes) => crate::catalog::decode_table_history_state(&bytes, history)?,
                None => None,
            };
            Ok((history, state))
        })
        .collect::<StorageResult<std::collections::HashMap<_, _>>>()?;
    let mut values = values.into_iter();
    let mut addresses = addresses.into_iter();
    let mut pages = Vec::with_capacity(result.len());
    for ((count, more), retired_through) in result.into_iter().zip(retired) {
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            let (reference, position) = addresses.next().ok_or(StorageEnum::HistoryUnavailable)?;
            let history = reference.history_id;
            let bytes = values
                .next()
                .flatten()
                .ok_or(StorageEnum::HistoryUnavailable)?;
            let state = states
                .get(&history)
                .ok_or(StorageEnum::HistoryUnavailable)?
                .clone();
            if bytes.len() != reference.encoded_length {
                return Err(StorageEnum::HistoryUnavailable.into());
            }
            let entry =
                stream_provider::PositionedStreamEntry::decode_value(history, position, &bytes)?;
            if entry.entry.created_at() != reference.created_at {
                return Err(StorageEnum::HistoryUnavailable.into());
            }
            records.push((entry, state));
        }
        pages.push(SystemStreamHistoryReadPage {
            records,
            more,
            retired_through,
        });
    }
    Ok(pages)
}

pub(crate) async fn read_retained_history<A: KvAttempt>(
    attempt: &A,
    protection: ReadProtection,
) -> StorageResult<(
    stream_provider::SystemStreamHistory,
    Vec<storage_types::SystemStreamPosition>,
)> {
    let range =
        crate::stream_history::prefix_range(crate::constants::SYSTEM_STREAM_RETIRED_PREFIX)?;
    let (history, page) = futures::try_join!(
        crate::stream_history::read_page_start_snapshot(attempt, protection),
        attempt.scan(range, protection),
    )?;
    if page.more {
        return Err(StorageEnum::HistoryUnavailable.into());
    }
    let mut retired = Vec::with_capacity(page.entries.len());
    if !page.entries.is_empty() {
        let mut entries = page
            .entries
            .into_iter()
            .map(|entry| (entry.key, entry.value))
            .collect::<std::collections::HashMap<_, _>>();
        for origin in history
            .retirement_origins()
            .map_err(|_| StorageEnum::HistoryUnavailable)?
        {
            let key = crate::stream_write::key_layout::retired_key(&origin);
            if let Some(position) = decode_retired_position(&origin, entries.remove(&key))? {
                retired.push(position);
            }
        }
    }
    Ok((history, retired))
}

pub(crate) async fn load_retired_positions<A: KvAttempt>(
    attempt: &A,
    protection: ReadProtection,
    origins: &[storage_types::SystemStreamPosition],
) -> StorageResult<storage_types::Exact<Option<storage_types::SystemStreamPosition>>> {
    let keys = origins
        .iter()
        .map(crate::stream_write::key_layout::retired_key)
        .collect::<Vec<_>>();
    let values = attempt.get_batch_exact(keys, protection).await?;
    values.try_zip_map(origins, decode_retired_position)
}

pub(super) fn decode_retired_position(
    origin: &storage_types::SystemStreamPosition,
    value: Option<Vec<u8>>,
) -> StorageResult<Option<storage_types::SystemStreamPosition>> {
    value
        .map(|bytes| {
            if origin.offset().versionstamp().is_some() {
                let stamp = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| StorageError::internal("Invalid source retirement stamp"))?;
                origin
                    .with_versionstamp(stamp)
                    .map_err(|_| StorageError::internal("Invalid source retirement position"))
            } else {
                let bytes = <[u8; 8]>::try_from(bytes)
                    .map_err(|_| StorageError::internal("Invalid source retirement offset"))?;
                storage_types::SystemStreamPosition::try_new(
                    origin.shard_id().as_str(),
                    origin.lineage_id().as_str(),
                    format!("{:020}", u64::from_be_bytes(bytes)),
                )
                .map_err(|_| StorageError::internal("Invalid source retirement position"))
            }
        })
        .transpose()
}

pub(crate) async fn read_stream_page<A: KvAttempt>(
    catalog: &mut KvCatalogAttempt<'_, A>,
    stream: &StreamName,
    request: &StreamReadRequest,
    through: Option<StreamItemId>,
) -> StorageResult<StreamRowPage> {
    if request.partitioning_mode == StreamPartitioningMode::KeyOrdered {
        return super::keyed::read_stream_rows(
            catalog.attempt,
            catalog.protection,
            stream,
            request,
            through,
        )
        .await;
    }
    let prefix = crate::stream_write::key_layout::item_row_prefix(stream)?;
    let Some((prefix, key_range)) = range::read_range_for_prefix(request, prefix, through)? else {
        return Ok(StreamRowPage::default());
    };
    let page = catalog.attempt.scan(key_range, catalog.protection).await?;
    StreamRowPage::decode(page.entries, page.more, |entry| {
        row::decode_stream_row(stream, &prefix, entry)
    })
}

pub(crate) async fn read_stream_position<A: KvAttempt>(
    catalog: &mut KvCatalogAttempt<'_, A>,
    stream: &StreamName,
    mode: StreamPartitioningMode,
    target: Option<StreamItemId>,
    through: Option<StreamItemId>,
) -> StorageResult<Option<StreamItemId>> {
    if target.zip(through).is_some_and(|(id, bound)| id > bound) {
        return Ok(None);
    }
    let prefix = match mode {
        StreamPartitioningMode::Single => crate::stream_write::key_layout::item_row_prefix(stream)?,
        StreamPartitioningMode::KeyOrdered => crate::stream_write::key_layout::stream_prefix(
            crate::constants::STREAM_ORDER_PREFIX,
            stream,
        )?,
    };
    let mut range = crate::KvRange::try_for_prefix(
        prefix.clone(),
        std::num::NonZeroU32::MIN,
        crate::constants::STREAM_READ_BYTES,
    )?;
    range.reverse = true;
    if let Some(id) = target {
        range.begin.extend_from_slice(id.as_bytes());
    }
    if let Some(id) = target.or(through) {
        range.end = prefix.clone();
        range.end.extend_from_slice(id.as_bytes());
        range.end.push(0);
    }
    catalog
        .attempt
        .first_key_in_range(&range.begin, &range.end, range.reverse, catalog.protection)
        .await?
        .map(|key| row::decode_stream_key(&prefix, &key))
        .transpose()
}

pub(crate) async fn read_user_item_through<A: KvAttempt>(
    catalog: &mut KvCatalogAttempt<'_, A>,
    stream: &StreamName,
    id: StreamItemId,
    through: StreamItemId,
) -> StorageResult<Option<StreamItem>> {
    if id > through {
        return Ok(None);
    }
    let (prefix, key) = range::item_key(stream, id)?;
    let Some(value) = catalog.attempt.get(&key, catalog.protection).await? else {
        return Ok(None);
    };
    let row = row::decode_stream_row(stream, &prefix, crate::KvEntry::new(key, value))?;
    row.require_address(stream, id)?;
    Ok(Some(row))
}
