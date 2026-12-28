//! Native-attempt capabilities lent to shared queue decisions.

use std::{future::Future, num::NonZeroU32, sync::Arc};

use storage_types::{Clock, ReadProtection, StorageResult, TimestampMillis};

use crate::{
    MessageId, QueueCatalogRecord, QueueDueBatch, QueueDueMark, QueueDueRequest, QueueIncarnation,
    QueueMessageRecord, QueueMessageState, WakeBoard, WakeSlot,
};

#[doc(hidden)]
#[macro_export]
macro_rules! queue_catalog_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            /// The rows of `names` in input order.
            fn read_queues_by_name(&mut self,
                names: Vec<String>,
                protection: ::storage_types::ReadProtection,
            ) -> ::storage_types::Exact<Option<$crate::QueueCatalogRecord>>
                => direct queue_catalog(native, protection, names);

            fn read_queue_page(&mut self, request: &$crate::QueueCatalogRequest)
                -> $crate::QueueCatalogPage
                => direct queue_catalog(native, request);

            fn read_message_cleanup_page(&mut self, request: &$crate::QueueCleanupRequest, protection: ::storage_types::ReadProtection)
                -> $crate::QueueCleanupPage
                => direct queue_message(native, request, protection);
        }
    };
}

macro_rules! declare_queue_catalog_methods {
    (() $(
        $(#[$doc:meta])* fn $name:ident($($args:tt)*) -> $output:ty
            => direct $module:ident($($native_arg:tt)*);
    )*) => {$(
        $(#[$doc])*
        fn $name($($args)*) -> impl Future<Output = StorageResult<$output>> + Send;
    )*};
}

pub trait QueueAttempt: Send {
    queue_catalog_methods!([declare_queue_catalog_methods]());
    /// Message operations read the catalog with `Snapshot`: the incarnation
    /// is their fence. Catalog changes read it with `Conflict`.
    fn read_queue_by_name(
        &mut self,
        name: &str,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<Option<QueueCatalogRecord>>> + Send;

    /// The catalog row of a message operation, read without a lock (decision
    /// D1). A backend may answer from a node-local hint and read the row with
    /// its next message read; it reads the row before the attempt returns and
    /// fails the attempt with a transaction conflict when the row differs
    /// (W7 P7). Only callers inside `retry_native_conflicts` use it.
    fn read_queue_for_messages(
        &mut self,
        name: &str,
    ) -> impl Future<Output = StorageResult<Option<QueueCatalogRecord>>> + Send {
        self.read_queue_by_name(name, ReadProtection::Snapshot)
    }

    fn write_queue_record(
        &mut self,
        record: QueueCatalogRecord,
        expected: Option<QueueIncarnation>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn delete_queue_record(
        &mut self,
        record: QueueCatalogRecord,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn read_queue_name_cooldown(
        &mut self,
        name: &str,
    ) -> impl Future<Output = StorageResult<Option<crate::QueueNameCooldown>>> + Send;
    fn read_queue_name_cooldown_page(
        &mut self,
        limit: NonZeroU32,
    ) -> impl Future<Output = StorageResult<Vec<crate::QueueNameCooldown>>> + Send;
    fn write_queue_name_cooldown(
        &mut self,
        cooldown: crate::QueueNameCooldown,
    ) -> impl Future<Output = StorageResult<()>> + Send;
    fn delete_queue_name_cooldowns(
        &mut self,
        cooldowns: Vec<crate::QueueNameCooldown>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn read_queue_retention_changes(
        &mut self,
        incarnation: QueueIncarnation,
        after_versions: Vec<u64>,
    ) -> impl Future<
        Output = StorageResult<storage_types::Exact<Option<crate::QueueRetentionChange>>>,
    > + Send;
    fn store_queue_retention_change(
        &mut self,
        change: crate::QueueRetentionChange,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    fn read_expired_queue_retention_changes(
        &mut self,
        before: TimestampMillis,
        limit: NonZeroU32,
    ) -> impl Future<Output = StorageResult<Vec<crate::QueueRetentionChange>>> + Send;
    fn delete_queue_retention_changes(
        &mut self,
        changes: Vec<crate::QueueRetentionChange>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// Read the rows that `request` selects with claim protection, in
    /// `(visible_at, id)` order or in any order after a lock re-check, plus
    /// the observations that `request` turns into `drained` and `next_due`.
    fn read_due_messages(
        &mut self,
        request: &QueueDueRequest<'_>,
    ) -> impl Future<Output = StorageResult<QueueDueBatch>> + Send;

    /// The earliest raw time within each lease class. The caller applies
    /// clock skew only to leased messages before taking the minimum.
    fn read_due_head(
        &mut self,
        incarnation: QueueIncarnation,
        has_message_groups: bool,
    ) -> impl Future<Output = StorageResult<Vec<QueueDueMark>>> + Send;

    /// Protected point reads of state and body (publication identity), in
    /// input order, explicit missing rows; one read call.
    fn read_messages_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<QueueMessageRecord>>>> + Send;

    /// Protected state reads in input order. Never fetch separate bodies.
    fn read_message_states_by_id(
        &mut self,
        incarnation: QueueIncarnation,
        ids: Vec<MessageId>,
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<QueueMessageState>>>> + Send;

    /// Writes the body and the state of new messages. Each message must be
    /// absent (a transaction conflict otherwise). A message deleted earlier in
    /// this attempt counts as absent.
    fn insert_messages(
        &mut self,
        records: Vec<QueueMessageRecord>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// `(new, previous)`: replaces each state. `previous` must be a state that
    /// this attempt read with conflict protection (`read_due_messages`,
    /// `read_messages_by_id`,
    /// `read_message_states_by_id`, `read_message_cleanup_page`); a backend may
    /// write without reading again (KV) or compare in its statement (SQL). A
    /// batch must not repeat a message. Keep inline bytes unchanged and
    /// leave separate bodies untouched.
    fn write_message_states(
        &mut self,
        changes: Vec<(QueueMessageState, QueueMessageState)>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// Deletes state and body of each message. Each state must be one that this
    /// attempt read with conflict protection (as for `write_message_states`). A
    /// batch must not repeat a message. The body is not read.
    fn delete_messages(
        &mut self,
        states: Vec<QueueMessageState>,
    ) -> impl Future<Output = StorageResult<()>> + Send;

    /// Count each of the regions `visible_at <= captured_at` and
    /// `visible_at > captured_at` up to `scan_limit` entries.
    fn read_queue_count_records(
        &mut self,
        incarnation: QueueIncarnation,
        has_message_groups: bool,
        captured_at: TimestampMillis,
        scan_limit: crate::QueueCountLimits,
    ) -> impl Future<Output = StorageResult<Vec<crate::QueueMessageCountRecord>>> + Send;

    /// Read the addressed states in order. Claim omits rows held by another
    /// transaction.
    fn read_cleanup_states(
        &mut self,
        addresses: Vec<crate::QueueCleanupCursor>,
        protection: ReadProtection,
    ) -> impl Future<Output = StorageResult<storage_types::Exact<Option<QueueMessageState>>>> + Send;

    /// Stage a wake of `slot` for this attempt; no I/O. A store shared by
    /// processes writes it natively in this attempt (FoundationDB); every
    /// store publishes the staged slots to its board after commit.
    fn stage_queue_wake(&mut self, slot: WakeSlot) -> StorageResult<()>;
}

/// One customer queue operation owns one native attempt.
pub trait QueuePort: Clock + storage_types::AttemptDeadlineSource + Send + Sync {
    type Attempt<'native>: QueueAttempt
    where Self: 'native;

    /// Largest clock difference between the nodes that share this store
    /// (decision D14); a lease ends this much later for a new claim.
    fn max_clock_skew_millis(&self) -> i64 {
        crate::constants::DEFAULT_MAX_CLOCK_SKEW_MILLIS
    }

    /// The clock of this store, for a time that an operation reads inside its
    /// attempt. It gives the same time as `Clock::now`.
    fn shared_clock(&self) -> Arc<dyn Clock>;

    /// The wake board of this store in this process. `None`: waiting
    /// receives probe every probe interval.
    fn queue_wake_board(&self) -> Option<Arc<WakeBoard>> {
        None
    }

    storage_common::domain_attempt_methods!();
}
