//! Native-attempt capabilities lent to shared stream operations.

use std::future::Future;

use futures::future::BoxFuture;
use storage_types::{AttemptRequest, Clock, StorageResult, SystemStreamPosition};

use crate::{
    StreamItem, SystemStreamHistory, SystemStreamSplitOperationId, SystemStreamSplitReceipt,
    SystemStreamTrimPageReceipt, SystemStreamTrimRecord,
};

/// The selected physical stream layout's behavior when a caller requests
/// key-ordered partitioning. A family may normalize the request only when
/// that matches its established public behavior.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StreamPartitioningSupport {
    KeyOrdered,
    NormalizeToSingle,
}

// The two native adapters lower these signatures into direct, awaited, or
// guarded calls. Their partition and topology decisions remain separate.
#[doc(hidden)]
#[macro_export]
macro_rules! stream_attempt_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            fn read_stream_record(&mut self, lookup: $crate::StreamCatalogLookup<'_>)
                -> Option<$crate::Stream>
                => direct stream_catalog(protected, lookup);

            fn insert_stream_record(&mut self, stream: &$crate::Stream) -> ()
                => direct stream_catalog(native, stream);

            fn delete_stream_record(&mut self, stream: &$crate::Stream) -> ()
                => direct stream_catalog(native, stream);

            /// None uses the native commit frontier. A supplied inclusive bound
            /// requires a verified committed prefix of this same incarnation.
            fn read_stream_page(&mut self,
                stream: &::storage_types::StreamName,
                request: &$crate::StreamReadRequest,
                through: Option<::storage_types::StreamItemId>,
            ) -> $crate::StreamRowPage
                => guarded stream_read(catalog, stream, request, through);

            /// Return the exact target or, without a target, the latest visible ID.
            /// Use the same committed prefix as a page without loading its payload.
            fn read_stream_position(&mut self,
                stream: &::storage_types::StreamName,
                mode: $crate::StreamPartitioningMode,
                target: Option<::storage_types::StreamItemId>,
                through: Option<::storage_types::StreamItemId>,
            ) -> Option<::storage_types::StreamItemId>
                => guarded stream_read(catalog, stream, mode, target, through);

            /// Read one addressed Single user row only when its ID is within the
            /// caller's verified inclusive bound; ordinary native frontiers differ.
            fn read_user_item_through(&mut self,
                stream: &::storage_types::StreamName,
                id: ::storage_types::StreamItemId,
                through: ::storage_types::StreamItemId,
            ) -> Option<$crate::StreamItem>
                => guarded stream_read(catalog, stream, id, through);

            /// Persist the shared split decision and all physical topology rows on
            /// this attempt. A partial publication must abort with the attempt.
            fn write_system_split(&mut self, receipt: &$crate::SystemStreamSplitPlan) -> ()
                => direct stream_split::write_split(native, receipt);

            /// Allocate an ID and write its row in this native attempt. Readers must
            /// protect cursors from earlier IDs whose transactions can still commit.
            fn append_stream_row(&mut self, row: $crate::StreamRowValue)
                -> $crate::StreamAppendAllocation
                => direct stream_write(native, row);

            fn cleanup_user_streams(&mut self, request: &$crate::UserStreamCleanupRequest)
                -> $crate::UserStreamCleanupPage
                => direct stream_write(native, request);

            fn read_cursor(&mut self,
                stream: &::storage_types::StreamName,
                cursor_name: &$crate::CursorName,
            ) -> Option<$crate::StreamCursor>
                => direct stream_cursor(protected, stream, cursor_name);

            fn write_cursor(&mut self,
                cursor: $crate::StreamCursor,
                expected_position: Option<::storage_types::StreamItemId>,
            ) -> ()
                => direct stream_cursor(native, cursor, expected_position);

            fn delete_cursor(&mut self,
                stream: &::storage_types::StreamName,
                cursor_name: &$crate::CursorName,
            ) -> ()
                => direct stream_cursor(native, stream, cursor_name);

            fn read_system_history_pages(&mut self, reads: &[$crate::SystemStreamHistoryRead])
                -> Vec<$crate::SystemStreamHistoryReadPage>
                => guarded stream_read(protected, reads);

            /// Load the stored receipts of `operation` at each sequence, in order, in
            /// one protected (conflict) batch. Physical decode only.
            fn load_trim_receipts(&mut self,
                operation: &$crate::SystemStreamTrimOperationId,
                sequences: &[u64],
            ) -> ::storage_types::Exact<Option<$crate::SystemStreamTrimPageReceipt>>
                => direct stream_trim::load_receipts(native, operation, sequences);

            /// Scan the ordered exclusive lower bounds, one per remaining lineage.
            /// Each bound includes its retirement frontier observed in this attempt.
            fn scan_trim_records(&mut self, starts: &[::storage_types::SystemStreamPosition])
                -> (Vec<$crate::SystemStreamTrimRecord>, bool)
                => direct stream_trim::scan_records(native, starts);
        }
    };
}

/// Logical source observations remain in the caller's native attempt.
///
/// The physical family observes and applies one bounded trim page on the
/// caller's native attempt. All authorization and candidate selection stay in
/// this shared executor.
pub trait StreamAttempt:
    Send + infrastructure_provider::physical_attempt::PhysicalRecordAttempt
{
    stream_attempt_methods!([infrastructure_provider::declare_native_attempt_methods]());

    /// Protect the topology and read an optional idempotency receipt in one
    /// native attempt before the shared split decision.
    fn read_system_split_state(
        &mut self,
        parent: &storage_types::SystemStreamLineageId,
        operation_id: &SystemStreamSplitOperationId,
    ) -> impl Future<Output = StorageResult<(SystemStreamHistory, Option<SystemStreamSplitReceipt>)>>
    + Send;

    /// Store the caller's fully addressed row in this native attempt. The
    /// caller owns its ID and a fresh compatible stream generation.
    fn store_user_item(
        &mut self,
        row: StreamItem,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn load_table_history_states(
        &mut self,
        histories: &[storage_types::TableHistoryId],
    ) -> impl Future<Output = StorageResult<Vec<Option<storage_types::TableHistoryState>>>> + Send;

    fn read_system_page_start(
        &mut self,
    ) -> impl Future<Output = StorageResult<SystemStreamHistory>> + Send;

    /// Read the history snapshot for one page without adding the hot sequence
    /// rows to the native write conflict range.
    ///
    /// A page read writes nothing; its resume token carries the frontier. The
    /// sequence rows advance on every ordinary write, so protecting them would
    /// make every concurrent write abort the page read. A snapshot read
    /// observes a consistent frontier and the next page advances from it.
    fn read_system_page_start_snapshot(
        &mut self,
    ) -> impl Future<Output = StorageResult<SystemStreamHistory>> + Send {
        self.read_system_page_start()
    }

    /// A first page starts at each lineage's oldest retained position.
    /// Ordered KV stores can read both bounded ranges concurrently.
    fn read_retained_history(
        &mut self,
    ) -> impl Future<Output = StorageResult<(SystemStreamHistory, Vec<SystemStreamPosition>)>> + Send
    {
        async move {
            let history = self.read_system_page_start_snapshot().await?;
            let origins = history
                .retirement_origins()
                .map_err(|_| storage_types::StorageEnum::HistoryUnavailable)?;
            let retired = self.load_system_retired_frontiers(&origins).await?;
            Ok((history, retired.into_iter().flatten().collect()))
        }
    }

    fn load_system_retired_frontiers(
        &mut self,
        origins: &[SystemStreamPosition],
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<SystemStreamPosition>>>> + Send;

    /// Store lineage floors without a trim receipt. Each is strictly after the
    /// floor observed in this attempt. A backend whose trim owns physical feed
    /// rows drops the ones at or below the floor, because a later trim starts
    /// after it.
    fn store_system_retired_frontiers(
        &mut self,
        frontiers: &[SystemStreamPosition],
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// Raise each lane's floor to its `frontiers` position (one per lane)
    /// unless the stored floor is already higher. An adapter with an atomic
    /// maximum overrides this so that overlapping cleanups neither read nor
    /// conflict.
    fn raise_system_retired_frontiers(
        &mut self,
        frontiers: Vec<SystemStreamPosition>,
    ) -> impl Future<Output = StorageResult<()>> + Send {
        crate::system_stream::compare_and_raise_frontiers(self, frontiers)
    }

    /// Delete or retire `selected`, store each lane's retired frontier from
    /// `frontiers` (one per `(shard_id, lineage_id)`, ordered by that pair,
    /// each strictly after the frontier observed in this attempt), and store
    /// `receipt`, atomically with the attempt.
    fn apply_trim_page(
        &mut self,
        selected: &[SystemStreamTrimRecord],
        frontiers: &[SystemStreamPosition],
        receipt: &SystemStreamTrimPageReceipt,
    ) -> impl Future<Output = StorageResult<()>> + Send;
}

/// One customer stream operation owns one native attempt.
pub trait StreamPort: Clock + storage_types::AttemptDeadlineSource + Send + Sync {
    type Attempt<'native>: StreamAttempt
    where Self: 'native;

    fn partitioning_support(&self) -> StreamPartitioningSupport;

    storage_common::domain_attempt_methods!();

    fn with_committed_stream_attempt<R, F>(
        &self,
        request: AttemptRequest,
        operation: F,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        async move { self.with_committed_attempt(request, operation).await }
    }
}
