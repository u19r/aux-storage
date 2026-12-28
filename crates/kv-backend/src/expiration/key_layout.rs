//! Ordered KV TTL index keys used by both RocksDB and FoundationDB.

use storage_common::{TtlIndexKey, ttl::TtlIndexKeyToken};
use storage_provider::maintenance::{ExpirationCandidateCursor, ExpirationIndexLocator};
use storage_types::{BoundTableInfo, StorageError, StorageResult};

use crate::{
    catalog::table_id_from_history,
    range::prefix_upper_bound,
    table_key_layout::{TABLE_KEY_PREFIX_BYTES, TableSubFamily, table_prefix},
};

/// Table key prefix, then the index ID of one TTL policy.
const PREFIX_BYTES: usize = TABLE_KEY_PREFIX_BYTES + 2;

/// The TTL index rows of one hidden index. Each enable creates a new index ID,
/// so retiring an earlier policy never touches the rows of a later one. The
/// rows stay under the table's own prefix.
#[derive(Clone, Copy)]
pub(crate) struct TtlIndexScope {
    pub(crate) table_id: u32,
    pub(crate) index_id: u16,
}

impl TtlIndexScope {
    /// The hidden index that `table` binds; `None` without a TTL policy
    /// that has one. Reads nothing.
    pub(crate) fn for_table(table: &BoundTableInfo) -> StorageResult<Option<Self>> {
        let Some(index) = table
            .binding
            .gsis
            .iter()
            .find(|index| index.name.is_ttl_index())
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            table_id: table_id_from_history(table.history_id)?,
            index_id: index.index_id,
        }))
    }

    pub(crate) fn prefix(self) -> [u8; PREFIX_BYTES] {
        let mut key = [0; PREFIX_BYTES];
        key[..TABLE_KEY_PREFIX_BYTES]
            .copy_from_slice(&table_prefix(self.table_id, TableSubFamily::TtlIndex));
        key[TABLE_KEY_PREFIX_BYTES..].copy_from_slice(&self.index_id.to_be_bytes());
        key
    }
}

/// Flipping the sign bit maps signed seconds to lexicographically ordered
/// bytes. The index prefix also bounds the complete signed range without
/// overflow.
pub(crate) fn encode_index_key(scope: TtlIndexScope, key: &TtlIndexKey) -> StorageResult<Vec<u8>> {
    let token = key.token();
    let count = (PREFIX_BYTES + 8)
        .checked_add(token.len())
        .ok_or(storage_types::AttemptFailure::CAPACITY)?;
    let mut bytes = storage_types::try_vec_with_capacity(count)?;
    bytes.extend_from_slice(&scope.prefix());
    key.append_ordered_bytes(&mut bytes)?;
    Ok(bytes)
}

pub(super) fn scan_begin(
    scope: TtlIndexScope,
    cursor: Option<ExpirationCandidateCursor>,
) -> StorageResult<Vec<u8>> {
    let Some(cursor) = cursor else {
        let mut begin = storage_types::try_vec_with_capacity(PREFIX_BYTES)?;
        begin.extend_from_slice(&scope.prefix());
        return Ok(begin);
    };
    let key = TtlIndexKey::new(
        cursor.expiration_seconds,
        TtlIndexKeyToken::from(cursor.ttl_item_key),
    );
    let mut begin = encode_index_key(scope, &key)?;
    begin
        .try_reserve_exact(1)
        .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
    begin.push(0);
    Ok(begin)
}

pub(super) fn scan_end(scope: TtlIndexScope, cutoff: i64) -> StorageResult<Vec<u8>> {
    let prefix = scope.prefix();
    if cutoff == i64::MAX {
        return prefix_upper_bound(&prefix)
            .ok_or_else(|| StorageError::internal("KV expiration index has no upper bound"));
    }
    let mut end = Vec::new();
    end.try_reserve_exact(PREFIX_BYTES + 8)
        .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
    end.extend_from_slice(&prefix);
    end.extend_from_slice(&TtlIndexKey::encode_ordered_seconds(cutoff + 1));
    Ok(end)
}

pub(super) fn decode_index_key(
    scope: TtlIndexScope,
    key: &[u8],
) -> StorageResult<ExpirationIndexLocator> {
    let suffix = key
        .strip_prefix(scope.prefix().as_slice())
        .ok_or_else(|| StorageError::internal("KV expiration index key has another index"))?;
    let mut owned = storage_types::try_vec_with_capacity(suffix.len())?;
    owned.extend_from_slice(suffix);
    let key = TtlIndexKey::decode_ordered_bytes(owned)?;
    let (seconds, token): (i64, String) = key.into();
    Ok(ExpirationIndexLocator {
        indexed_expiration_seconds: seconds,
        ttl_item_key: token,
    })
}
