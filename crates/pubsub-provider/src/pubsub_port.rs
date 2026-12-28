//! Shared pubsub decisions over one SQL or KV native attempt.

use std::{future::Future, num::NonZeroU32};

use queue_provider::{MessageId, QueueCatalogRecord};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use storage_types::{ReadProtection, StorageError, StorageResult, TimestampMillis};
use uuid::Uuid;

use crate::{
    AcceptedPublication, DeliveryFence, DeliveryRecordId, PayloadRow, PublishIntent, StateRow,
    Subscription, SubscriptionArn, SubscriptionProtocol, Topic, TopicArn,
};

/// Subscriptions bind this identity so deleting and recreating a topic cannot
/// make an old subscription visible under the new topic.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct TopicRecord {
    pub topic: Topic,
    pub incarnation: TopicIncarnation,
    pub filter_count: u32,
    pub revision: u64,
    pub confirmed: u32,
    pub pending: u32,
    #[serde(default)]
    pub deleted_subscriptions: crate::DeletedSubscriptionCount,
}

impl TopicRecord {
    pub fn identity(&self) -> (&TopicArn, TopicIncarnation) {
        (&self.topic.topic_arn, self.incarnation)
    }

    pub fn new(topic: Topic) -> Self {
        Self {
            topic,
            incarnation: TopicIncarnation::new(),
            filter_count: 0,
            revision: 0,
            confirmed: 0,
            pending: 0,
            deleted_subscriptions: Default::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct TopicIncarnation(Uuid);

impl TopicIncarnation {
    fn new() -> Self {
        Self(storage_types::ambient::uuid_now_v7())
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }
}

impl TryFrom<&[u8]> for TopicIncarnation {
    type Error = StorageError;

    fn try_from(bytes: &[u8]) -> StorageResult<Self> {
        Uuid::from_slice(bytes)
            .map(Self)
            .map_err(|_| StorageError::internal("topic incarnation is invalid"))
    }
}

/// A bounded read. The caller must continue when rows were left out.
pub struct Page<T> {
    pub rows: Vec<T>,
    pub more: bool,
}

pub type TopicPage = Page<TopicRecord>;
pub type PublishPage = Page<DueRow<PublishCandidate>>;

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SubscriptionRecord {
    pub subscription: Subscription,
    pub topic_incarnation: TopicIncarnation,
    /// Revision which made these settings visible. Zero while pending.
    pub active_from: u64,
}

pub type SubscriptionPage = Page<SubscriptionRecord>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Audience {
    pub incarnation: TopicIncarnation,
    pub revision: u64,
}

/// One confirmed subscription as it was from start up to, but excluding, until.
#[derive(Clone, Serialize, Deserialize)]
pub struct AudienceMember {
    pub start: u64,
    pub until: Option<u64>,
    pub subscription: Subscription,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AudiencePageRequest {
    pub audience: Audience,
    pub after: u64,
    pub limit: NonZeroU32,
}

pub type AudiencePage = Page<AudienceMember>;

pub struct RetiredAudience {
    /// A revision of zero denotes the entire deleted topic incarnation.
    pub key: Audience,
    pub referenced: bool,
}

pub type RetiredAudiencePage = Page<RetiredAudience>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishCursor {
    pub after: u64,
    /// Confirmed subscriptions left to check, including any that will filter
    /// out.
    pub remaining: u32,
}

pub struct PublishCandidate {
    pub intent: PublishIntent,
    pub cursor: PublishCursor,
    pub due_at: TimestampMillis,
}

/// Only the current position may be consumed or advanced.
pub struct PublishProgress {
    pub message_id: crate::PubsubMessageId,
    pub due_at: TimestampMillis,
    pub audience: Audience,
    pub cursor: PublishCursor,
    pub next: Option<PublishCursor>,
}

/// A due row that the backend could not decode or whose stored columns
/// disagree (review D4): its key and its current due time. No payload, so
/// it can be logged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndecodableRow {
    pub key: String,
    pub due_at: TimestampMillis,
    pub reason: &'static str,
    /// The row itself decodes, and what it refers to does not.
    pub is_decodable: bool,
}

/// One row of a due-index read: a decoded value, or a typed observation of
/// a row that cannot be decoded. The provider owner decides what to do.
pub enum DueRow<T> {
    Decoded(T),
    Undecodable(UndecodableRow),
}

/// One publish-chunk claim read (design 7.2, review D8): SQL ignores the
/// window and slot; an ordered-key store scans `window` due entries at
/// `Snapshot` and reads only the chosen intents with conflict protection.
#[derive(Clone, Copy, Debug)]
pub struct PublishDueRequest {
    pub now: TimestampMillis,
    pub limit: NonZeroU32,
    pub window: NonZeroU32,
    pub slot: storage_types::ClaimSlot,
}

#[derive(PartialEq, Eq)]
pub struct SubscriptionIdentity<'a> {
    pub topic_incarnation: TopicIncarnation,
    pub protocol: SubscriptionProtocol,
    pub endpoint: &'a str,
}

impl SubscriptionIdentity<'_> {
    pub fn endpoint_digest(&self) -> [u8; 32] {
        digest_bytes(self.endpoint.as_bytes())
    }
}

/// Indexed fields of the persisted subscription. SQL columns and KV secondary
/// entries use this mapping; the serialized record remains the value payload.
pub struct SubscriptionRecordFields<'a> {
    pub arn: &'a SubscriptionArn,
    pub topic: &'a TopicArn,
    pub identity: SubscriptionIdentity<'a>,
    pub token: Option<&'a str>,
    pub created_at: TimestampMillis,
}

impl SubscriptionRecord {
    pub fn persisted_fields(&self) -> SubscriptionRecordFields<'_> {
        SubscriptionRecordFields {
            arn: &self.subscription.subscription_arn,
            topic: &self.subscription.topic_arn,
            identity: SubscriptionIdentity {
                topic_incarnation: self.topic_incarnation,
                protocol: self.subscription.protocol,
                endpoint: &self.subscription.endpoint,
            },
            token: self.subscription.confirmation.token(),
            created_at: self.subscription.created_at,
        }
    }
}

pub fn digest_bytes(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

pub struct SubscriptionPageRequest<'a> {
    pub topic: Option<(&'a TopicArn, TopicIncarnation)>,
    pub after: Option<&'a SubscriptionArn>,
    pub limit: NonZeroU32,
}

/// The position of one pending-subscription index entry. The backend defines
/// the bytes (KV: the token-index key after its family prefix; SQL: the token
/// text) and reads the entries after it. Stored in the sweep job checkpoint.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSubscriptionCursor(pub Vec<u8>);

/// One pending subscription as the pending index holds it.
pub struct PendingSubscription {
    pub cursor: PendingSubscriptionCursor,
    pub subscription_arn: SubscriptionArn,
    pub created_at: TimestampMillis,
}

/// At most `limit` entries; `more` when another entry may follow the last.
pub type PendingSubscriptionPage = Page<PendingSubscription>;

/// Independent typed records that one attempt reads in ONE native wave
/// (W3 C8): the backend sends every entry in one round trip (one KV point
/// batch, one SQL pipelined batch or statement batch). Each entry keeps its
/// own protection. An empty entry is not read.
#[derive(Default)]
pub struct RecordReads<'a> {
    /// Delivery states, read with `Conflict`. The answer says, for each
    /// fence in input order, whether the stored state still holds it (R4).
    pub fences: &'a [DeliveryFence],
    /// One queue catalog row by name, read at `Snapshot`: the incarnation
    /// is the fence of every message write (queue decision D1).
    pub queue_name: Option<&'a str>,
    /// Ids of the queue messages this attempt may insert into `queue_name`,
    /// in any order. A backend may read their absence in this wave when it
    /// knows the queue's incarnation in advance (a node-local hint) and use
    /// that answer for its own insert check (W8-E-e). A backend may ignore it.
    pub message_ids: &'a [MessageId],
}

/// The answer of `PubsubAttempt::load_records`.
pub struct RecordObservations {
    /// One entry for each fence of the request, in its order.
    pub held: storage_types::Exact<bool>,
    /// The catalog row of `queue_name`; `None` when it was not asked or is
    /// missing.
    pub queue: Option<QueueCatalogRecord>,
}

// Shared signatures for direct calls into the native record modules.
#[doc(hidden)]
#[macro_export]
macro_rules! pubsub_attempt_methods {
    ([$($emit:tt)+] $fields:tt) => {
        $($emit)+! {
            $fields

            fn read_topics(&mut self,
                arns: Vec<$crate::TopicArn>,
                protection: ::storage_types::ReadProtection,
            ) -> ::storage_types::Exact<Option<$crate::TopicRecord>>
                => direct pubsub_topic(native, protection, arns);

            fn write_topic(&mut self,
                record: $crate::TopicRecord,
                expected: Option<$crate::TopicIncarnation>,
            ) -> () => direct pubsub_topic(native, record, expected);

            fn delete_topic(&mut self, record: $crate::TopicRecord) -> () => direct pubsub_topic(native, record);

            fn read_topic_page(&mut self,
                after: Option<&$crate::TopicArn>,
                limit: ::std::num::NonZeroU32,
            ) -> $crate::TopicPage => direct pubsub_topic(native, after, limit);

            fn load_http_delivery_rows(&mut self, arns: &[$crate::SubscriptionArn])
                -> ::storage_types::Exact<Option<$crate::HttpDeliveryWindow>>
                => direct pubsub_schedule(native, arns);

            /// A snapshot page of runtime windows in subscription ARN order.
            fn read_http_delivery_window_page(&mut self,
                after: Option<&$crate::SubscriptionArn>,
                limit: ::std::num::NonZeroU32,
            ) -> $crate::HttpDeliveryWindowPage => direct pubsub_schedule(native, after, limit);

            /// Delete windows observed with conflict protection in this attempt.
            fn delete_http_delivery_windows(&mut self,
                rows: Vec<($crate::SubscriptionArn, $crate::HttpDeliveryWindow)>,
            ) -> () => direct pubsub_schedule(native, rows);

            fn read_subscriptions(&mut self, arns: &[$crate::SubscriptionArn], protection: ::storage_types::ReadProtection)
                -> ::storage_types::Exact<Option<$crate::SubscriptionRecord>>
                => direct pubsub_subscription(native, protection, arns);

            fn read_subscription(&mut self,
                arn: &$crate::SubscriptionArn,
                protection: ::storage_types::ReadProtection,
            ) -> Option<$crate::SubscriptionRecord> => direct pubsub_subscription(native, protection, arn);

            fn find_subscription_by_identity(&mut self,
                identity: $crate::SubscriptionIdentity<'_>,
            ) -> Option<$crate::SubscriptionRecord>
                => direct pubsub_subscription(protected, identity);

            fn write_subscription(&mut self,
                record: $crate::SubscriptionRecord,
                expected: Option<$crate::SubscriptionRecord>,
            ) -> () => direct pubsub_subscription(native, record, expected);

            fn delete_subscription(&mut self, record: $crate::SubscriptionRecord) -> ()
                => direct pubsub_subscription(native, record);

            fn store_audience_members(&mut self,
                incarnation: $crate::TopicIncarnation,
                members: Vec<$crate::AudienceMember>,
            ) -> () => direct pubsub_publication(native, incarnation, members);

            fn read_publication_members(&mut self,
                requests: &[$crate::AudiencePageRequest],
            ) -> ::storage_types::Exact<Option<$crate::AudiencePage>>
                => direct pubsub_publication(native, requests);

            fn read_retired_audiences(&mut self,
                after: Option<$crate::Audience>,
                limit: ::std::num::NonZeroU32,
            ) -> $crate::RetiredAudiencePage => direct pubsub_publication(native, after, limit);

            fn delete_audience_members(&mut self, keys: Vec<$crate::Audience>) -> ()
                => direct pubsub_publication(native, keys);

            fn read_subscription_page(&mut self,
                request: $crate::SubscriptionPageRequest<'_>,
            ) -> $crate::SubscriptionPage
                => direct pubsub_subscription(native, request);

            /// Pending (unconfirmed) subscriptions after `after` in the backend's
            /// pending-index order, read at `Snapshot`, at most `limit` of them.
            fn read_pending_subscription_page(&mut self,
                after: Option<&$crate::PendingSubscriptionCursor>,
                limit: ::std::num::NonZeroU32,
            ) -> $crate::PendingSubscriptionPage => direct pubsub_subscription(native, after, limit);

            fn read_due_publish_chunks(&mut self,
                request: &$crate::PublishDueRequest,
            ) -> $crate::PublishPage
                => direct pubsub_publication(native, request);

            /// Move the due entry of an undecodable intent from `row.due_at` to
            /// `until`, so later intents are claimed. The intent bytes stay. A
            /// row that is gone, has moved, or was undecodable and now decodes
            /// is left as it is.
            fn move_publish_due(&mut self,
                row: &$crate::UndecodableRow,
                until: ::storage_types::TimestampMillis,
            ) -> () => direct pubsub_publication(native, row, until);

            /// Consume current chunks and advance or remove their due rows.
            fn finish_publish_chunks(&mut self, progress: Vec<$crate::PublishProgress>) -> ()
                => direct pubsub_publication(native, progress);

            /// Insert payload and state rows; an existing id is a conflict (R1).
            fn store_new_deliveries(&mut self,
                rows: Vec<$crate::EncodedDelivery>,
            ) -> () => direct pubsub_schedule(native, rows);

            /// The due rows of each ask with their payloads, read with claim
            /// protection, and a `next_due` hint per ask (one statement batch or
            /// two read waves).
            fn scan_claimable(&mut self, scan: &$crate::ClaimScan)
                -> ::storage_types::Exact<$crate::ClaimRows>
                => direct pubsub_schedule(native, scan);

            /// Write the claimed state of rows that this attempt read with claim
            /// protection: `(previous, next)` pairs.
            fn store_claimed_states(&mut self,
                claims: Vec<($crate::DeliveryState, $crate::DeliveryState)>,
                http_windows: Vec<$crate::HttpDeliveryWindowChange>,
            ) -> () => direct pubsub_schedule(native, claims, http_windows);

            /// Fenced state writes; `false` where the fence does not hold (R4).
            fn store_delivery_states(&mut self, changes: Vec<$crate::StateChange>) -> Vec<bool>
                => direct pubsub_schedule(native, changes);

            /// Fenced terminal deletes of state and payload, in the caller's order;
            /// `false` where the fence does not hold.
            fn delete_deliveries(&mut self, fences: Vec<$crate::DeliveryFence>) -> Vec<bool>
                => direct pubsub_schedule(native, fences);

            /// Move a state whose state or payload does not decode to `until`; the
            /// stored bytes stay.
            fn move_undecodable_state(&mut self,
                locator: &$crate::DeliveryLocator,
                until: ::storage_types::TimestampMillis,
            ) -> () => direct pubsub_schedule(native, locator, until);

            /// Delete the state row at `locator` (it must still be there, else a
            /// conflict) and the record's payload when no state row is left.
            fn delete_state_at(&mut self, locator: &$crate::DeliveryLocator) -> ()
                => direct pubsub_schedule(native, locator);

            /// The oldest record of each destination after the cursor, read-only.
            fn scan_destination_heads(&mut self,
                after: &$crate::SweepCursor,
                limit: ::std::num::NonZeroU32,
            ) -> $crate::SweepPage => direct pubsub_schedule(native, after, limit);

            /// The least due time of the publish-intent due index, read at
            /// `Snapshot`.
            fn read_next_publish_due(&mut self) -> Option<::storage_types::TimestampMillis>
                => direct pubsub_publication(native);
        }
    };
}

macro_rules! declare_pubsub_attempt_methods {
    (() $(
        $(#[$doc:meta])* fn $name:ident($($args:tt)*) -> $output:ty
            => direct $module:ident($($native_arg:tt)*);
    )*) => {$(
        $(#[$doc])*
        fn $name($($args)*) -> impl Future<Output = StorageResult<$output>> + Send;
    )*};
}

pub trait PubsubAttempt: Send {
    pubsub_attempt_methods!([declare_pubsub_attempt_methods]());

    /// The protection that the attempt mode selects: `Conflict` for a write
    /// attempt, `Snapshot` for a read-only one.
    fn default_protection(&self) -> ReadProtection;

    /// Read membership under protection and require new publication IDs.
    /// SQL enforces uniqueness on insert. KV reads the intent keys with the
    /// topic.
    fn read_publish_topic(
        &mut self,
        arn: &TopicArn,
        _messages: &[crate::PublishAcceptanceInput],
    ) -> impl Future<Output = StorageResult<Option<TopicRecord>>> + Send
    where
        Self: Sized,
    {
        read_topic_at(self, arn, ReadProtection::Shared)
    }

    fn stage_publication(&mut self, publication: AcceptedPublication<'_>) -> StorageResult<()>;

    /// Read every entry of `reads` in one native wave (W3 C8).
    fn load_records(
        &mut self,
        reads: RecordReads<'_>,
    ) -> impl Future<Output = StorageResult<RecordObservations>> + Send;

    /// Stage the terminal delete of state and payload for each fence that
    /// `load_records` read as held in THIS attempt. No I/O: the deletes go
    /// with the commit. A fence that no longer holds at commit is a native
    /// conflict (the state row was read with `Conflict`).
    fn stage_delivery_deletes(&mut self, fences: Vec<DeliveryFence>) -> StorageResult<()>;

    /// The state and payload of one delivery. `destination` is its partition
    /// when the caller knows it; without it a backend may search every
    /// partition for a delivery whose payload does not name one (audits).
    fn load_delivery(
        &mut self,
        id: &DeliveryRecordId,
        destination: Option<crate::DestinationId>,
    ) -> impl Future<Output = StorageResult<Option<(StateRow, PayloadRow)>>> + Send;
}

/// One topic with the attempt's own protection.
pub async fn read_topic<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &TopicArn,
) -> StorageResult<Option<TopicRecord>> {
    let protection = attempt.default_protection();
    read_topic_at(attempt, arn, protection).await
}

/// One topic with an explicit protection: a delivery settle reads it at
/// `Snapshot`, so a failing delivery does not lock the topic (design 7.5).
pub async fn read_topic_at<A: PubsubAttempt>(
    attempt: &mut A,
    arn: &TopicArn,
    protection: ReadProtection,
) -> StorageResult<Option<TopicRecord>> {
    let [topic] = attempt
        .read_topics(vec![arn.clone()], protection)
        .await?
        .into_array::<1>()?;
    Ok(topic)
}

/// One attempt can act on pubsub rows and on queue rows of the same store, so
/// an SNS delivery to a local queue is one native transaction (W3 design 5.1).
pub trait PubsubPort:
    storage_types::Clock + storage_types::AttemptDeadlineSource + Send + Sync
{
    type Attempt<'native>: PubsubAttempt + queue_provider::QueueAttempt
    where Self: 'native;

    storage_common::domain_attempt_methods!();
}
