//! Resolve an appended row ID after its native commit.

use serde::{Deserialize, Serialize};
use storage_types::{StorageError, StorageResult, StreamItemId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum StreamAppendAllocation {
    AttemptAllocated(StreamItemId),
    Versionstamped([u8; 2]),
}

impl StreamAppendAllocation {
    pub fn resolve(self, stamp: Option<[u8; 10]>) -> StorageResult<StreamItemId> {
        match self {
            Self::AttemptAllocated(id) => Ok(id),
            Self::Versionstamped(user_bytes) => {
                let stamp = stamp.ok_or_else(|| {
                    StorageError::commit_unknown("stream commit had no versionstamp")
                })?;
                let mut id = [0u8; 12];
                id[..10].copy_from_slice(&stamp);
                id[10..].copy_from_slice(&user_bytes);
                Ok(StreamItemId::from(id))
            }
        }
    }
}
