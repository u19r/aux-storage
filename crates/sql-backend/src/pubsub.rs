//! One SQL native attempt for shared pubsub decisions.

use std::future::Future;

use futures::future::BoxFuture;
use pubsub_provider::{
    AcceptedPublication, DeliveryFence, DeliveryRecordId, PayloadRow, PubsubAttempt, PubsubPort,
    RecordObservations, RecordReads, StateRow,
};
use storage_types::{AttemptRequest, ReadProtection, StorageResult};

use crate::{
    SqlAttempt, SqlBackend, SqlLayout, SqlStore,
    catalog::{SqlCatalogAttempt, SqlDynamoCount},
    pubsub_publication, pubsub_schedule,
};

impl<A: SqlAttempt, L: SqlLayout> PubsubAttempt for SqlCatalogAttempt<'_, A, L> {
    pubsub_provider::pubsub_attempt_methods!(
        [infrastructure_provider::impl_native_attempt_methods] [crate, engine]
    );

    fn default_protection(&self) -> ReadProtection {
        self.protection
    }

    fn stage_publication(&mut self, publication: AcceptedPublication<'_>) -> StorageResult<()> {
        for statement in pubsub_publication::publication_statements(self.engine, publication)? {
            self.stage_pubsub_write(statement, SqlDynamoCount::ExactlyOne)?;
        }
        Ok(())
    }

    fn load_records(
        &mut self,
        reads: RecordReads<'_>,
    ) -> impl Future<Output = StorageResult<RecordObservations>> + Send {
        pubsub_schedule::load_records(self.attempt, self.engine, reads)
    }

    fn stage_delivery_deletes(&mut self, fences: Vec<DeliveryFence>) -> StorageResult<()> {
        for fence in &fences {
            let [state, payload] = pubsub_schedule::delivery_delete_statements(self.engine, fence)?;
            self.stage_pubsub_write(state, SqlDynamoCount::ExactlyOne)?;
            // The payload goes only when no state row of the record is left.
            self.stage_pubsub_write(payload, SqlDynamoCount::AtMostRows(1))?;
        }
        Ok(())
    }

    fn load_delivery(
        &mut self,
        id: &DeliveryRecordId,
        _destination: Option<pubsub_provider::DestinationId>,
    ) -> impl Future<Output = StorageResult<Option<(StateRow, PayloadRow)>>> + Send {
        pubsub_schedule::load_delivery(self.attempt, self.engine, id)
    }
}

impl<B: SqlBackend + 'static> PubsubPort for SqlStore<B> {
    type Attempt<'native>
        = SqlCatalogAttempt<'native, B::Attempt>
    where Self: 'native;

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
        self.with_queue_wake_attempt(request, move |native, engine, staged| {
            Box::pin(async move {
                let mut attempt = SqlCatalogAttempt::new_complete_write(native, engine, request);
                let result = step(&mut attempt).await?;
                // The finish below can commit and then report an unknown
                // outcome: hand over the wakes first.
                staged.store(attempt.queue_wakes.take());
                // Stage pubsub and queue writes with COMMIT on Postgres.
                if !attempt.dynamo_writes.is_empty() {
                    attempt.finish_dynamo_statements().await?;
                }
                Ok(result)
            })
        })
    }
}
