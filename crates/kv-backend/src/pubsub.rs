//! One KV native attempt for shared pubsub decisions.

use std::future::Future;

use futures::future::BoxFuture;
use pubsub_provider::{
    AcceptedPublication, DeliveryFence, DeliveryRecordId, PayloadRow, PubsubAttempt, PubsubPort,
    RecordObservations, RecordReads, StateRow,
};
use storage_types::{AttemptRequest, ReadProtection, StorageResult};

use crate::{
    KvAttempt, KvBackend, KvStore, catalog::KvCatalogAttempt, pubsub_publication, pubsub_schedule,
};

impl<A: KvAttempt> PubsubAttempt for KvCatalogAttempt<'_, A> {
    pubsub_provider::pubsub_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods][crate]
    );

    fn default_protection(&self) -> ReadProtection {
        self.protection
    }

    async fn read_publish_topic(
        &mut self,
        arn: &pubsub_provider::TopicArn,
        messages: &[pubsub_provider::PublishAcceptanceInput],
    ) -> StorageResult<Option<pubsub_provider::TopicRecord>> {
        crate::pubsub_topic::read_publish_topic(self.attempt, arn, messages).await
    }

    fn stage_publication(&mut self, publication: AcceptedPublication<'_>) -> StorageResult<()> {
        pubsub_publication::stage_publication(self.attempt, publication)
    }

    async fn load_records(&mut self, reads: RecordReads<'_>) -> StorageResult<RecordObservations> {
        let queue_name = reads.queue_name;
        let message_ids = reads.message_ids;
        // The hint only chooses extra keys of this wave; the row the
        // operation uses is the one read in it (W8-E-e).
        let hinted = queue_name
            .filter(|_| !message_ids.is_empty())
            .and_then(|name| self.queue_catalog.get(name))
            .map(|record| record.incarnation);
        let (observed, present) =
            pubsub_schedule::load_records(&mut *self.attempt, reads, hinted).await?;
        if let Some(name) = queue_name {
            self.queue_catalog.observe(name, observed.queue.as_ref());
        }
        self.queue_absence = match (hinted, observed.queue.as_ref()) {
            (Some(incarnation), Some(record)) if record.incarnation == incarnation => {
                Some(crate::queue::CheckedAbsence {
                    incarnation,
                    present: message_ids.iter().copied().zip(present).collect(),
                })
            }
            _ => None,
        };
        Ok(observed)
    }

    fn stage_delivery_deletes(&mut self, fences: Vec<DeliveryFence>) -> StorageResult<()> {
        pubsub_schedule::stage_delivery_deletes(self.attempt, fences)
    }

    fn load_delivery(
        &mut self,
        id: &DeliveryRecordId,
        destination: Option<pubsub_provider::DestinationId>,
    ) -> impl Future<Output = StorageResult<Option<(StateRow, PayloadRow)>>> + Send {
        pubsub_schedule::load_delivery(self.attempt, self.protection, id, destination)
    }
}

impl<B: KvBackend + 'static> PubsubPort for KvStore<B> {
    type Attempt<'native>
        = KvCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

    fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<(R, storage_types::NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        queue_provider::QueuePort::with_committed_attempt(self, request, step)
    }

    fn with_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<R>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        queue_provider::QueuePort::with_attempt(self, request, step)
    }
}
