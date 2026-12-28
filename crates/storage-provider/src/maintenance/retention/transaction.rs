//! Scheduled retention decisions run entirely inside the caller's native
//! attempt.

use std::{collections::HashSet, future::Future};

use storage_types::{StorageResult, TimestampMillis};
use stream_provider::StreamAttempt;

use super::{StreamDurationTrimStats, StreamTrimDueMarker, StreamTrimPageLimit, StreamTrimState};

/// One bounded marker wave, with at most one marker for each scope.
/// The worker groups repeated scopes into separate waves. The adapter must
/// commit observations, deletes, and progress together, or roll back before
/// retrying.
#[derive(Clone)]
pub struct StreamRetentionWave {
    pub(super) markers: Vec<StreamTrimDueMarker>,
    pub due_before: TimestampMillis,
    pub observed_at: TimestampMillis,
    pub page_limit: StreamTrimPageLimit,
}

/// Protected facts for one exact discovered marker.
pub enum StreamRetentionObservation {
    Absent,
    Present(Option<StreamTrimState>),
}

impl From<(bool, Option<StreamTrimState>)> for StreamRetentionObservation {
    fn from((present, state): (bool, Option<StreamTrimState>)) -> Self {
        if present {
            Self::Present(state)
        } else {
            Self::Absent
        }
    }
}

#[doc(hidden)]
#[macro_export]
macro_rules! stream_retention_attempt_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            fn load_stream_trim_observations(&mut self, markers: &[$crate::StreamTrimDueMarker])
                -> ::storage_types::Exact<$crate::maintenance::StreamRetentionObservation>
                => direct read(native, markers);

            /// Delete each marker when its bytes and any expected state still match.
            /// Return one result per finish, in order.
            fn delete_stream_trim_markers(
                &mut self, finishes: &[$crate::maintenance::PreparedRetentionFinish],
            ) -> ::storage_types::Exact<bool> => direct write(native, finishes);

            fn list_due_stream_trim_markers(
                &mut self, due_before: ::storage_types::TimestampMillis, limit: usize,
            ) -> Vec<$crate::StreamTrimDueMarker> => direct read(native, due_before, limit);

            fn load_stream_trim_states(&mut self, scopes: &[$crate::StreamTrimScope])
                -> Vec<Option<$crate::StreamTrimState>>
                => direct read(native, scopes, ::storage_types::ReadProtection::Snapshot);
        }
    };
}

/// Physical retention I/O joined to the initialized store's native attempt.
pub trait StreamRetentionPort:
    StreamAttempt
    + infrastructure_provider::physical_attempt::PhysicalRecordAttempt
    + crate::CatalogAttempt
    + stream_provider::TableHistoryIndexAttempt
    + stream_provider::StreamEntryDeleteAttempt
    + crate::RegionalProgressAttempt
{
    stream_retention_attempt_methods!([infrastructure_provider::declare_native_attempt_methods]());

    /// Physical store of each state record and its `next_marker`.
    fn store_stream_trim_states(
        &mut self,
        states: Vec<super::RetentionStateWrite>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// Writers request conflict protection; readers use their coherent native
    /// snapshot.
    fn load_table_history_retention(
        &mut self,
        table: &storage_types::BoundTableInfo,
        protection: storage_types::ReadProtection,
    ) -> impl Future<Output = StorageResult<Option<crate::StreamTrimState>>> + Send;

    /// The source page start and a snapshot of the table's retention state.
    /// Neither read depends on the other, so an adapter that can send
    /// concurrent reads joins them in one wave.
    fn read_table_history_start(
        &mut self,
        table: &storage_types::BoundTableInfo,
    ) -> impl Future<
        Output = StorageResult<(
            stream_provider::SystemStreamHistory,
            Option<crate::StreamTrimState>,
        )>,
    > + Send {
        async move {
            let source = self.read_system_page_start().await?;
            let retention = self
                .load_table_history_retention(table, storage_types::ReadProtection::Snapshot)
                .await?;
            Ok((source, retention))
        }
    }
}

impl StreamRetentionWave {
    pub fn try_new(
        markers: Vec<StreamTrimDueMarker>,
        due_before: TimestampMillis,
        observed_at: TimestampMillis,
        page_limit: StreamTrimPageLimit,
    ) -> StorageResult<Self> {
        if markers.len() > crate::constants::TABLE_CLEANUP_PAGE_ROWS {
            return Err(storage_types::StorageError::validation(
                "stream retention wave exceeds its bounded marker count",
            ));
        }
        let mut scopes = HashSet::with_capacity(markers.len());
        if markers
            .iter()
            .any(|marker| !scopes.insert(marker.scope.scope_id.as_str()))
        {
            return Err(storage_types::StorageError::validation(
                "stream retention wave contains duplicate scopes",
            ));
        }
        Ok(Self {
            markers,
            due_before,
            observed_at,
            page_limit,
        })
    }

    /// Read-only markers preserve the one-marker-per-scope construction
    /// invariant.
    pub fn markers(&self) -> &[StreamTrimDueMarker] {
        &self.markers
    }

    pub async fn execute(
        &self,
        transaction: &mut impl StreamRetentionPort,
    ) -> StorageResult<StreamDurationTrimStats> {
        infrastructure_provider::with_physical_record_attempt!(transaction, retention, {
            if self.markers.is_empty() {
                return Ok(StreamDurationTrimStats::default());
            }
            super::cleanup_wave::execute_wave(self, retention).await
        })
    }
}
