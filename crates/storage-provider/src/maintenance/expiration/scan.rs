use std::num::NonZeroUsize;

use storage_common::{TtlMaintenanceCursor, ttl::TtlIndexKeyToken};
use storage_types::{StorageError, StorageResult, StoredTableInfo};

use super::{
    ExpirationIndexLocator, ExpirationPagePlan, ExpirationScannedCandidate,
    models::{encode_expiration_cursor, require_expiration_cursor_key},
};

impl ExpirationPagePlan {
    pub(super) fn try_new(
        rows: Vec<ExpirationIndexLocator>,
        more: bool,
        limit: NonZeroUsize,
        cutoff_seconds: i64,
        table_info: &StoredTableInfo,
    ) -> StorageResult<Self> {
        if rows.len() > limit.get().saturating_add(1) {
            return Err(StorageError::internal(
                "expiration scan exceeded its requested physical page bound",
            ));
        }
        let has_more = more || rows.len() > limit.get();
        let mut candidates = Vec::with_capacity(limit.get().min(rows.len()));
        for row in rows.into_iter().take(limit.get()) {
            if row.indexed_expiration_seconds > cutoff_seconds {
                return Err(StorageError::internal(
                    "expiration scan row is newer than the requested cutoff",
                ));
            }
            require_expiration_cursor_key(&row.ttl_item_key)?;
            let key = TtlIndexKeyToken::decode_key_attributes(&row.ttl_item_key, table_info)?;
            candidates.push(ExpirationScannedCandidate {
                index_locator: row,
                key,
            });
        }
        let next_cursor = if has_more {
            let last = &candidates
                .last()
                .ok_or_else(|| StorageError::internal("expiration scan cannot advance"))?
                .index_locator;
            Some(TtlMaintenanceCursor {
                token: encode_expiration_cursor(
                    last.indexed_expiration_seconds,
                    &last.ttl_item_key,
                ),
            })
        } else {
            None
        };
        Ok(Self {
            candidates,
            next_cursor,
        })
    }
}
