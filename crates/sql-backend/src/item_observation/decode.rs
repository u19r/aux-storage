//! Match native ordinals and reject malformed or ambiguous physical results.

use storage_provider::ItemWriteObservation;
use storage_types::{StorageError, StorageResult, StoredWireItem};

use crate::{SqlRow, SqlValue, item_write::decode_live};

pub(crate) fn match_observation_rows(
    count: usize,
    rows: Vec<SqlRow>,
) -> StorageResult<Vec<Option<SqlRow>>> {
    let mut matched = (0..count).map(|_| None).collect::<Vec<_>>();
    store_observation_rows(&mut matched, Some, rows)?;
    Ok(matched)
}

pub(crate) fn store_observation_rows(
    slots: &mut [Option<SqlRow>],
    destination: impl Fn(usize) -> Option<usize>,
    rows: Vec<SqlRow>,
) -> StorageResult<()> {
    for row in rows {
        let mut values = row.into_values();
        let Some(SqlValue::Integer(ordinal)) = values.first() else {
            return Err(StorageError::internal(
                "SQL observation ordinal has invalid type",
            ));
        };
        let position = usize::try_from(*ordinal)
            .ok()
            .and_then(&destination)
            .and_then(|ordinal| slots.get_mut(ordinal))
            .ok_or_else(|| StorageError::internal("SQL observation row has no requested key"))?;
        if position.is_some() {
            return Err(StorageError::internal(
                "SQL observation returned a duplicate key",
            ));
        }
        *position = Some(SqlRow::new(values.split_off(1)));
    }
    Ok(())
}

pub(crate) fn decode_write_observations(
    live_rows: Vec<Option<SqlRow>>,
    hydrated: Vec<Option<StoredWireItem>>,
) -> StorageResult<Vec<ItemWriteObservation>> {
    live_rows
        .into_iter()
        .zip(hydrated)
        .map(|(live, stored)| match live {
            Some(row) => decode_live(
                row,
                stored.ok_or_else(|| StorageError::internal("Missing SQL observation content"))?,
            ),
            None => Ok(ItemWriteObservation::Absent),
        })
        .collect()
}
