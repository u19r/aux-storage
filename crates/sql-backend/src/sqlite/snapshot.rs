//! Byte images of in-memory test databases. A fixture runner seeds one
//! database, captures it once, and loads a private copy per fixture or worker:
//! loading a 1 MB image takes about 0.15 ms, against about 4.5 ms to build an
//! empty schema (R1 in aux-fn
//! `docs/plans/incomplete/black-box-fixtures-proposal.md`).

use std::sync::Arc;

use rusqlite::MAIN_DB;
use storage_types::{StorageError, StorageResult};

/// Header bytes 18 and 19 hold the file-format read and write versions; 2
/// marks WAL, which an in-memory database cannot open.
const FORMAT_VERSION_BYTES: std::ops::Range<usize> = 18..20;
const ROLLBACK_JOURNAL_FORMAT: u8 = 1;

/// One immutable database image, cheap to clone and share across workers.
#[derive(Clone)]
pub struct SqliteSnapshot(Arc<[u8]>);

impl SqliteSnapshot {
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The image, for a runner that keeps snapshots across processes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// An image an earlier `as_bytes` returned. Loading rejects bytes that
    /// are not a database image.
    #[must_use]
    pub fn from_bytes(image: Vec<u8>) -> Self {
        Self(image.into())
    }
}

/// Captures the writer connection's database between attempts.
#[derive(Clone)]
pub struct SqliteSnapshotSource(pub(super) tokio_rusqlite::Connection);

impl SqliteSnapshotSource {
    /// Capture while no attempt runs. An open transaction is refused so an
    /// uncommitted write never reaches the image.
    pub async fn capture(&self) -> StorageResult<SqliteSnapshot> {
        let image = self
            .0
            .call(|connection| {
                if !connection.is_autocommit() {
                    return Ok(None);
                }
                let mut image = connection.serialize(MAIN_DB)?.to_vec();
                if let Some(versions) = image.get_mut(FORMAT_VERSION_BYTES) {
                    versions.fill(ROLLBACK_JOURNAL_FORMAT);
                }
                Ok(Some(image))
            })
            .await
            .map_err(super::error::map_worker_error)?;
        image
            .map(|image| SqliteSnapshot(image.into()))
            .ok_or_else(|| StorageError::internal("SQLite snapshot taken inside a transaction"))
    }
}

/// Replace the connection's empty main database with a private copy of the
/// image.
pub(super) async fn load_snapshot(
    connection: &tokio_rusqlite::Connection,
    snapshot: &SqliteSnapshot,
) -> StorageResult<()> {
    let image = Arc::clone(&snapshot.0);
    connection
        .call(move |connection| {
            Ok(connection.deserialize_read_exact(MAIN_DB, &image[..], image.len(), false)?)
        })
        .await
        .map_err(super::error::map_worker_error)
}
