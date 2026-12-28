//! Node-local hints of queue catalog rows (W7 P7). In-process state is only a
//! hint: a backend that answers from it reads the row in the same attempt and
//! fails the attempt with a transaction conflict when the row differs.

use std::sync::Arc;

use lru_ttl_cache::{CacheConfig, LruTtlCache};
use storage_types::{StorageError, StorageResult, TimestampMillis};

use crate::QueueCatalogRecord;

/// How long a row read on this node answers later catalog reads.
pub const QUEUE_CATALOG_HINT_MILLIS: i64 = 5_000;
const QUEUE_CATALOG_HINT_ENTRIES: usize = 4_096;

pub struct QueueCatalogHints {
    rows: LruTtlCache<String, (Arc<QueueCatalogRecord>, TimestampMillis)>,
}

impl Default for QueueCatalogHints {
    fn default() -> Self {
        // The attempt clock below controls expiry, including in simulation.
        let config = CacheConfig::new()
            .with_capacity(QUEUE_CATALOG_HINT_ENTRIES)
            .without_expiration();
        Self {
            rows: LruTtlCache::new(config),
        }
    }
}

impl QueueCatalogHints {
    /// The row read at most `QUEUE_CATALOG_HINT_MILLIS` before `now`.
    #[must_use]
    pub fn get(&self, name: &str, now: TimestampMillis) -> Option<Arc<QueueCatalogRecord>> {
        let row = self.rows.get_ref(name)?;
        let (record, read_at) = &*row;
        let age = now
            .timestamp_millis()
            .saturating_sub(read_at.timestamp_millis());
        (0..QUEUE_CATALOG_HINT_MILLIS)
            .contains(&age)
            .then(|| Arc::clone(record))
    }

    /// Records the row that an attempt read at `now`; an absent row removes
    /// the hint.
    pub fn observe(&self, name: &str, record: Option<&QueueCatalogRecord>, now: TimestampMillis) {
        if let Some(record) = record {
            self.rows
                .insert(name.to_owned(), (Arc::new(record.clone()), now));
        } else {
            self.forget(name);
        }
    }

    pub fn forget(&self, name: &str) {
        self.rows.remove(&name.to_owned());
    }
}

/// One attempt can use a cached catalog row while its native reads verify it.
#[derive(Default)]
pub struct QueueCatalogCheck {
    hints: Option<(Arc<QueueCatalogHints>, TimestampMillis)>,
    pending: Option<Arc<QueueCatalogRecord>>,
    /// The attempt itself read the pending row. Only message reads after it
    /// verify it again: an attempt without them acts at its catalog read.
    is_pending_read: bool,
}

impl QueueCatalogCheck {
    pub fn new(hints: Arc<QueueCatalogHints>, now: TimestampMillis) -> Self {
        Self {
            hints: Some((hints, now)),
            pending: None,
            is_pending_read: false,
        }
    }

    /// `recheck`: the message reads of this attempt can see a later snapshot
    /// than `read_snapshot`, so they verify its row like a hinted one.
    pub async fn read_for_messages<
        F: Future<Output = StorageResult<Option<QueueCatalogRecord>>>,
    >(
        &mut self,
        name: &str,
        recheck: bool,
        read_snapshot: impl FnOnce() -> F,
    ) -> StorageResult<Option<QueueCatalogRecord>> {
        if self.pending.is_none()
            && let Some(record) = self.get(name)
        {
            self.is_pending_read = false;
            self.keep_pending(Arc::clone(&record));
            return Ok(Some((*record).clone()));
        }
        let record = read_snapshot().await?;
        self.observe(name, record.as_ref());
        if recheck
            && self.hints.is_some()
            && self.pending.is_none()
            && let Some(record) = &record
        {
            self.is_pending_read = true;
            self.keep_pending(Arc::new(record.clone()));
        }
        Ok(record)
    }

    pub fn get(&self, name: &str) -> Option<Arc<QueueCatalogRecord>> {
        let (hints, now) = self.hints.as_ref()?;
        hints.get(name, *now)
    }

    pub fn observe(&self, name: &str, record: Option<&QueueCatalogRecord>) {
        if let Some((hints, now)) = &self.hints {
            hints.observe(name, record, *now);
        }
    }

    pub fn forget(&self, name: &str) {
        if let Some((hints, _)) = &self.hints {
            hints.forget(name);
        }
    }

    /// An explicit catalog read verifies a pending hint before activation can
    /// replace the row later in the same native transaction.
    pub fn check_explicit_read(
        &mut self,
        name: &str,
        current: Option<&QueueCatalogRecord>,
    ) -> StorageResult<()> {
        if let Some(expected) = self.pending.take_if(|row| row.queue.queue_name == name)
            && current != Some(expected.as_ref())
        {
            self.observe(name, current);
            return Err(stale_queue_catalog());
        }
        Ok(())
    }

    pub fn take_pending(&mut self) -> Option<Arc<QueueCatalogRecord>> {
        self.pending.take()
    }

    /// The row that the end of the attempt must still verify.
    pub fn take_unread(&mut self) -> Option<Arc<QueueCatalogRecord>> {
        self.pending.take().filter(|_| !self.is_pending_read)
    }

    pub fn keep_pending(&mut self, record: Arc<QueueCatalogRecord>) {
        self.pending = Some(record);
    }
}

pub fn finish_queue_catalog_check<R>(
    result: StorageResult<R>,
    checked: StorageResult<bool>,
) -> StorageResult<R> {
    match (result, checked) {
        (_, Ok(false)) => Err(stale_queue_catalog()),
        (Ok(result), Ok(true)) => Ok(result),
        (Ok(_), Err(error)) | (Err(error), _) => Err(error),
    }
}

pub fn stale_queue_catalog() -> StorageError {
    StorageError::logical_conflict("queue catalog hint is stale")
}
