//! A read wave and its ordered results stay within one native attempt.

use std::future::Future;

use bytes::Bytes;
use storage_types::{AttemptDeadlineSource, Clock, ReadProtection, ReadVersion, StorageResult};

use crate::{
    execution_id::{EndpointId, ExecutionId, PendingId, Shard},
    limiter::{LimitKey, ObjectAddress},
    namespace::{NamespaceId, NamespaceName},
    service_definition::ServiceName,
};

#[derive(Clone, PartialEq, Eq)]
pub enum ExecutionKey {
    Invocation(NamespaceId, PendingId, ExecutionPart),
    Timer {
        namespace: NamespaceId,
        id: PendingId,
        due_ms: u64,
        kind: u8,
        index: u32,
        /// A purged id can be reused before its old timers fire.
        generation: u64,
    },
    Ready(NamespaceId, Shard, Option<[u8; 12]>),
    Inbound(NamespaceId, ExecutionId, Option<[u8; 12]>),
    Subscriber(crate::execution_address::ExecutionAddress, ExecutionId, u32),
    ShardLease(Shard),
    Heartbeat(Option<crate::execution_id::NodeIncarnation>),
    WorkHint(NamespaceId, Shard),
    State(ObjectAddress, Bytes),
    Promise(ObjectAddress, String),
    PromiseFanoutCount(ObjectAddress),
    PromiseWaiter(ObjectAddress, String, ExecutionId, u32),
    Limiter(LimitKey),
    Waiting(LimitKey, Option<[u8; 12]>),
    NamespaceDeletion(u64, NamespaceId),
    Allocator,
    NamespaceLookup(NamespaceName),
    Namespace(NamespaceId),
    Endpoint(NamespaceId, EndpointId),
    Address(NamespaceId, String),
    Service(NamespaceId, ServiceName),
    Rule(NamespaceId, String),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPart {
    Record,
    Journal(u32),
    Output,
    WaitingStamp,
}

#[derive(Clone)]
pub enum ExecutionRead {
    /// Live and expired heartbeats, each prefixed by its ten-byte incarnation.
    Heartbeats,
    /// Global lease snapshot, each row prefixed by its shard index.
    ShardLeases,
    Record(ExecutionKey, ReadProtection),
    /// Only the caller generation and notification route are used for a
    /// running target. Other phases require the full, current record.
    Caller(crate::execution_address::ExecutionAddress),
    /// Return a contiguous page through CLAIM_JOURNAL_BYTES, always including
    /// the first whole frame.
    JournalPage {
        namespace: NamespaceId,
        id: ExecutionId,
        from: u32,
        limit: u32,
    },
    Journal {
        namespace: NamespaceId,
        id: ExecutionId,
        from: u32,
        limit: u32,
    },
    /// Alternating names and values. An unpaired empty suffix marks a partial
    /// page.
    ObjectState(ObjectAddress),
    StateKeys(ObjectAddress),
    /// Ordered caller id24, big-endian completion index, and generation u64
    /// rows.
    PromiseWaiters(ObjectAddress, String, ReadProtection),
    /// Every promise's waiters under conflict. Each row is a caller id24,
    /// big-endian completion index, generation u64 and the promise name.
    ObjectWaiters(ObjectAddress),
    /// Prefix each encoded waiting entry with its 12-byte ordering stamp.
    WaitingHead(LimitKey),
    ReadyHead(NamespaceId, Shard),
    /// Alternating stamp and value, sorted by stamp.
    Inbound(NamespaceId, ExecutionId, ReadProtection),
    InboundHead(NamespaceId, ExecutionId),
    /// Caller id24, big-endian completion index, kind byte, and generation u64.
    Subscribers(crate::execution_address::ExecutionAddress, ReadProtection),
    /// Each row is a big-endian namespace id.
    Hints {
        shard: Shard,
        after: Option<NamespaceId>,
    },
    /// Each row starts with a stamp followed by an encoded ReadyEntry.
    Ready {
        namespace: NamespaceId,
        shard: Shard,
        limit: u32,
        protection: ReadProtection,
    },
    /// Each row starts with due_ms, id24, kind, index and generation u64,
    /// followed by its value.
    Timers {
        namespace: NamespaceId,
        shard: Shard,
        through_ms: u64,
        limit: u32,
        protection: ReadProtection,
    },
    NamespaceDeletions(u64),
    Endpoints(NamespaceId),
    Rules(NamespaceId, ReadProtection),
    Services(NamespaceId, ReadProtection),
}

#[derive(Clone)]
pub enum ExecutionWrite {
    Put(ExecutionKey, Bytes),
    /// The existing owner remains Running in the same generation. This
    /// writes the record but cannot change how a child result is delivered.
    RunningProgress(crate::execution_address::ExecutionAddress, Bytes),
    Delete(ExecutionKey),
    ClearObjectState(ObjectAddress),
    ClearObject(ObjectAddress),
    ClearInvocation(NamespaceId, ExecutionId),
    ClearNamespace(NamespaceId),
    TouchWake(storage_common::wake::WakeSlot),
}

pub type ExecutionWrites = Vec<ExecutionWrite>;
pub type ReadWave = [ExecutionRead];

/// A point read has zero or one value. Lists contain complete records, with
/// continuation chunks already joined by the physical store.
pub struct WaveObservation(pub Vec<Vec<Bytes>>);

pub trait ExecutionAttempt: Send {
    /// Conflict-only protection for the first owner try at its exact commit
    /// version.
    fn stage_fence(&mut self, namespace: NamespaceId, id: ExecutionId) -> StorageResult<()>;
    fn load_wave(
        &mut self,
        wave: &ReadWave,
    ) -> impl Future<Output = StorageResult<WaveObservation>> + Send;
    fn stage_writes(&mut self, writes: ExecutionWrites) -> StorageResult<()>;
    fn native_read_version(
        &self,
    ) -> impl Future<Output = StorageResult<Option<ReadVersion>>> + Send;
}

pub trait ExecutionPort: Clock + AttemptDeadlineSource + Send + Sync {
    fn ordinary_write_read_version_policy(&self) -> storage_types::ReadVersionPolicy {
        storage_types::ReadVersionPolicy::Fresh
    }

    type Attempt<'native>: ExecutionAttempt
    where Self: 'native;

    fn wake_board(&self) -> Option<std::sync::Arc<storage_common::wake::WakeBoard>> {
        None
    }

    storage_common::domain_attempt_methods!();
}
