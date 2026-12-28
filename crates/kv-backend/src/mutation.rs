/// Which concurrent reads must be invalidated by a set of writes.
pub enum KvWriteConflicts {
    /// Register each changed key or range.
    All,
    /// A primary record written in this attempt protects these dependent rows.
    Covered,
    /// The primary keys fill one contiguous, half-open interval.
    Range { begin: Vec<u8>, end: Vec<u8> },
}

/// One staged physical change. Key/value encoding belongs to the KV family.
/// Deliberately lacks `Debug` so key material is not accidentally logged.
pub enum KvMutation {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    /// Either the format never uses chunks or a protected absence check
    /// proved this is a fresh insert. The lowerer enforces the size limit.
    PutUnchunked {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        key: Vec<u8>,
    },
    /// Delete a key whose stored format can never require value chunks.
    /// An observation that a variable-size value is currently small is
    /// insufficient.
    DeleteUnchunked {
        key: Vec<u8>,
    },
    /// Clear an internal value-chunk span before replacing its head.
    DeleteRange {
        begin: Vec<u8>,
        end: Vec<u8>,
    },
    /// Clear exactly these physical keys. For chunkable values the caller
    /// must include a separate range covering all chunks of these heads.
    /// FoundationDB uses one clear per range. RocksDB deletes present keys.
    ClearPhysicalRange {
        begin: Vec<u8>,
        end: Vec<u8>,
    },
}

/// One key whose 10-byte commit versionstamp is inserted after `prefix`.
/// `user_bytes` distinguish writes made by the same native transaction.
/// The driver owns only the native placeholder and commit mechanism.
pub struct KvVersionstampedMutation {
    pub prefix: Vec<u8>,
    pub user_bytes: [u8; 2],
    pub suffix: Vec<u8>,
    pub value: Vec<u8>,
}

impl KvMutation {
    /// A protected absence check proved there are no previous chunks.
    pub(crate) fn insert(key: Vec<u8>, value: Vec<u8>) -> Self {
        if value.len() < crate::constants::KV_CHUNK_BYTES {
            Self::PutUnchunked { key, value }
        } else {
            Self::Put { key, value }
        }
    }

    pub(crate) fn clear_prefix(begin: Vec<u8>) -> storage_types::StorageResult<Self> {
        let end = crate::range::prefix_upper_bound(&begin).ok_or_else(|| {
            storage_types::StorageError::internal("KV clear prefix has no upper bound")
        })?;
        Ok(Self::ClearPhysicalRange { begin, end })
    }

    pub(crate) fn charge_work(
        &self,
        settlement: &storage_types::NativeAttemptSettlement,
    ) -> storage_types::StorageResult<()> {
        let (key, value) = match self {
            Self::Put { key, value } | Self::PutUnchunked { key, value } => {
                (key.len(), value.len())
            }
            Self::Delete { key } | Self::DeleteUnchunked { key } => (key.len(), 0),
            Self::DeleteRange { begin, end } | Self::ClearPhysicalRange { begin, end } => {
                (begin.len(), end.len())
            }
        };
        let bytes = key
            .checked_add(value)
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        settlement.charge_data(bytes)
    }
}

#[cfg(feature = "foundationdb")]
impl KvVersionstampedMutation {
    pub(crate) fn charge_work(
        &self,
        settlement: &storage_types::NativeAttemptSettlement,
    ) -> storage_types::StorageResult<()> {
        let bytes = self
            .prefix
            .len()
            .checked_add(self.suffix.len())
            .and_then(|bytes| bytes.checked_add(self.value.len()))
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        settlement.charge_data(bytes)
    }
}
