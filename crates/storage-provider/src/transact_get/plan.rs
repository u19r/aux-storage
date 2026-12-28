//! Pure TransactGetItems validation and normalization (phase 5, §3.2).
//!
//! `TryFrom` runs the existing wire-level request validation, canonicalizes
//! table names with the current `dynamodb_resource_name` rule, retains the
//! original spelling for consumed capacity, and preserves request member
//! order. Tables are stored once; members map to them by index instead of
//! cloning a table schema per key. No database access.

use std::sync::Arc;

use smallvec::SmallVec;
use storage_types::{
    BoundTableInfo, DynamoRequestValidate, ReturnConsumedCapacity, StorageError, StorageResult,
    TableName, TransactGetItem, TransactGetItemsRequest,
};

use super::prepared::PreparedTransactGet;

/// Pure TransactGetItems request plan: canonical table names, original
/// response names, and stable table/member ordinals.
pub struct TransactGetPlan {
    items: Vec<TransactGetItem>,
    tables: RequestedTables,
    return_consumed_capacity: Option<ReturnConsumedCapacity>,
}

/// The common case has one canonical name and implicit ordinal zero for
/// every member. Only a second distinct name requires a lookup table.
enum RequestedTables {
    Single(TableName),
    Multiple {
        names: Vec<TableName>,
        indexes: Box<[usize]>,
    },
}

impl TryFrom<TransactGetItemsRequest> for TransactGetPlan {
    type Error = StorageError;

    fn try_from(request: TransactGetItemsRequest) -> StorageResult<Self> {
        Self::for_endpoint(request, None)
    }
}

impl TransactGetPlan {
    pub(crate) fn for_endpoint(
        request: TransactGetItemsRequest,
        endpoint: Option<&storage_types::MessagingIdentity>,
    ) -> StorageResult<Self> {
        request
            .validate_for_dynamodb()
            .map_err(StorageError::raw_validation)?;
        // Validation guarantees at least one member.
        let first = request.transact_items[0]
            .get
            .table_name
            .dynamodb_resource_name();
        let mut distinct = None;
        for (index, item) in request.transact_items.iter().enumerate() {
            if let Some(endpoint) = endpoint {
                item.get
                    .table_name
                    .validate_transaction_region(endpoint, index + 1, "get")?;
            }
            let canonical = item.get.table_name.dynamodb_resource_name();
            if canonical == first {
                continue;
            }
            let (names, indexes) = distinct.get_or_insert_with(|| {
                let names = vec![TableName::new(first), TableName::new(canonical)];
                let indexes = vec![0; request.transact_items.len()].into_boxed_slice();
                (names, indexes)
            });
            indexes[index] = match names.iter().position(|table| table.as_ref() == canonical) {
                Some(ordinal) => ordinal,
                None => {
                    names.push(TableName::new(canonical));
                    names.len() - 1
                }
            };
        }
        let tables = match distinct {
            Some((names, indexes)) => RequestedTables::Multiple { names, indexes },
            None => RequestedTables::Single(TableName::new(first)),
        };
        Ok(Self {
            items: request.transact_items,
            tables,
            return_consumed_capacity: request.return_consumed_capacity,
        })
    }
}

impl TransactGetPlan {
    /// Distinct requested tables in first-occurrence order.
    pub fn table_names(&self) -> &[TableName] {
        match &self.tables {
            RequestedTables::Single(name) => std::slice::from_ref(name),
            RequestedTables::Multiple { names, .. } => names,
        }
    }

    /// Bind one metadata result per [`TransactGetPlan::table_names`] entry,
    /// in that order, then validate member keys in original request order.
    /// Members are walked once in request order: a table resolution failure
    /// surfaces when its first member is walked, a top-level key failure
    /// surfaces at its own member, recorded key reasons collapse after the
    /// walk, and duplicates come last — exactly the manager order this owner
    /// replaces.
    pub fn bind(
        &self,
        mut observations: impl ExactSizeIterator<Item = StorageResult<Arc<BoundTableInfo>>>,
    ) -> StorageResult<PreparedTransactGet<'_>> {
        let names = self.table_names();
        if observations.len() != names.len() {
            return Err(StorageError::internal(
                "transact-get metadata carrier length must match distinct tables",
            ));
        }
        let mut tables = SmallVec::<[_; 1]>::with_capacity(names.len());
        // One or two validated string keys compare directly as maps. Other
        // keys retain canonical numeric and binary equivalence.
        let compare_directly = self.items.len() <= 2
            && self.items.iter().all(|item| {
                item.get
                    .key
                    .iter()
                    .all(|(_, value)| matches!(value, storage_types::AttributeValue::S(_)))
            });
        let mut preflights = SmallVec::<[_; 2]>::with_capacity(self.items.len());
        for (ordinal, member) in self.items.iter().enumerate() {
            let index = self.member_table(ordinal);
            // Indexes are assigned in first-use order. Resolve a table only at
            // its first member so later errors cannot mask an earlier bad key.
            if index == tables.len() {
                let table = observations
                    .next()
                    .ok_or_else(|| StorageError::internal("transact-get table was not observed"))?
                    .map_err(transact_get_table_not_found_as_resource_not_found)?;
                if table.info.table_name != names[index] {
                    return Err(StorageError::internal(
                        "transact-get metadata identity must match the requested table",
                    ));
                }
                tables.push(table);
            }
            let info = &tables[index].info;
            if !info.matches_table_name(&member.get.table_name) {
                return Err(StorageError::table_not_found(&member.get.table_name)
                    .into_data_plane_table_not_found());
            }
            preflights.push(if compare_directly {
                storage_types::validate_transact_get_member_key(member, info)?
            } else {
                storage_types::preflight_transact_get_item_key_with_table_info(member, info)?
            });
        }
        if let Some(error) = storage_types::transaction_canceled_for_preflights(&preflights) {
            return Err(error);
        }
        if compare_directly {
            if let [first, second] = self.items.as_slice()
                && names.len() == 1
                && first.get.key == second.get.key
            {
                return Err(storage_types::duplicate_transact_item_error());
            }
        } else {
            storage_types::validate_no_duplicate_transact_item_keys(&preflights)?;
        }
        Ok(PreparedTransactGet::bound(self, tables))
    }

    pub(super) fn member(&self, ordinal: usize) -> &TransactGetItem {
        &self.items[ordinal]
    }

    pub(super) fn member_table(&self, ordinal: usize) -> usize {
        match &self.tables {
            RequestedTables::Single(_) => 0,
            RequestedTables::Multiple { indexes, .. } => indexes[ordinal],
        }
    }

    pub(super) fn response_table_names(&self) -> impl Iterator<Item = &TableName> {
        self.items.iter().map(|item| &item.get.table_name)
    }

    pub(super) fn len(&self) -> usize {
        self.items.len()
    }

    pub(super) const fn return_consumed_capacity(&self) -> Option<ReturnConsumedCapacity> {
        self.return_consumed_capacity
    }
}

/// Map a failed table resolution to the public not-found contract. Other
/// resolution errors pass through unchanged.
pub(crate) fn transact_get_table_not_found_as_resource_not_found(
    error: StorageError,
) -> StorageError {
    error.into_data_plane_table_not_found()
}
