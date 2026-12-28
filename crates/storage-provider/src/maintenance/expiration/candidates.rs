use storage_common::TtlIndexKey;
use storage_types::{
    AttributeValue, StorageError, StorageResult, StoredTableInfo, WireItem,
    canonical_dynamodb_number,
};

use super::{
    ExpirationCandidateBatch, ExpirationCandidateObservation, ExpirationDelete,
    ExpirationDeletionBatch,
};

impl ExpirationCandidateBatch {
    pub(crate) fn plan_deletions(
        self,
        observation: ExpirationCandidateObservation,
        table: &StoredTableInfo,
    ) -> StorageResult<ExpirationDeletionBatch> {
        let candidate_count = self.candidates.len();
        if observation.candidate_count != candidate_count {
            return Err(StorageError::internal(
                "expiration observation does not match its requested candidates",
            ));
        }
        let mut present = observation.present.iter().peekable();
        let mut items = Vec::with_capacity(present.len());
        let mut index_entries = Vec::with_capacity(candidate_count);
        let mut previous_index = None;
        while let Some(observed) = present.peek() {
            if previous_index.is_some_and(|index| index >= observed.candidate_index)
                || observed.candidate_index >= candidate_count
            {
                return Err(StorageError::internal(
                    "expiration observations are not a valid ordered candidate subset",
                ));
            }
            previous_index = Some(observed.candidate_index);
            present.next();
        }
        let mut present = observation.present.into_iter().peekable();
        for (candidate_index, candidate) in self.candidates.into_iter().enumerate() {
            if candidate.index_locator.indexed_expiration_seconds > self.cutoff_seconds {
                return Err(StorageError::internal(
                    "expiration candidate is newer than the requested cutoff",
                ));
            }
            if let Some(observed) =
                present.next_if(|observed| observed.candidate_index == candidate_index)
                && expiration_seconds(table, &self.ttl_attribute, &observed.item)?
                    == Some(candidate.index_locator.indexed_expiration_seconds)
            {
                items.push(ExpirationDelete { key: candidate.key });
            }
            index_entries.push(candidate.index_locator);
        }
        Ok(ExpirationDeletionBatch {
            index_entries,
            items,
        })
    }
}

/// The expiration of a current item, by the function that writers and the index
/// fill use. A valid number that is not whole epoch seconds does not expire; a
/// stored number that is no number fails closed.
fn expiration_seconds(
    table: &StoredTableInfo,
    attribute: &str,
    item: &WireItem,
) -> StorageResult<Option<i64>> {
    if let Some(key) = TtlIndexKey::for_wire_item(table, attribute, item)? {
        return Ok(Some(key.ttl_seconds()));
    }
    if let Some(AttributeValue::N(number)) = item.attribute_value(attribute)? {
        canonical_dynamodb_number(&number)
            .map_err(|_| StorageError::internal("stored TTL number is malformed"))?;
    }
    Ok(None)
}
