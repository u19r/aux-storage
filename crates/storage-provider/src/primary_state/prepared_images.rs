use storage_types::{AttemptFailure, KeyAttributes, StorageResult, TableHistoryId};

use crate::{AcceptedUpsert, BoundPutItem};

/// Encoded primary images that belong to one prepared write attempt.
pub struct PreparedImages<T> {
    entries: Vec<Option<(TableHistoryId, KeyAttributes, T)>>,
    indexed: bool,
}

impl<T> Default for PreparedImages<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            indexed: true,
        }
    }
}

impl<T> PreparedImages<T> {
    pub fn try_with_capacity(count: usize) -> StorageResult<Self> {
        let mut prepared = Self::default();
        prepared
            .entries
            .try_reserve_exact(count)
            .map_err(|_| AttemptFailure::CAPACITY)?;
        Ok(prepared)
    }

    pub fn push(&mut self, item: &BoundPutItem, image: T) {
        self.indexed &= item.preparation_slot == Some(self.entries.len());
        self.entries
            .push(Some((item.table.history_id, item.key.clone(), image)));
    }

    pub fn take(&mut self, item: &AcceptedUpsert) -> Option<T> {
        let matches = |entry: &Option<(TableHistoryId, KeyAttributes, T)>| {
            entry
                .as_ref()
                .is_some_and(|(table, key, _)| *table == item.table.history_id && *key == item.key)
        };
        if self.indexed {
            // Only Put members get a slot. The bound planner has already
            // rejected a transaction with a Put and Update of the same key.
            let entry = self.entries.get_mut(item.preparation_slot?)?;
            if matches(entry) {
                return entry.take().map(|(_, _, image)| image);
            }
            return None;
        }
        // Direct callers need not supply ordinals. Keep their original key
        // selection and removal order.
        let index = self.entries.iter().position(matches)?;
        self.entries.swap_remove(index).map(|(_, _, image)| image)
    }
}
