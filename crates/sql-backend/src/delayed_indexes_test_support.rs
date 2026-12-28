//! Deterministic publication of real secondary-index writes in native fixtures.

use std::sync::Arc;

use futures::lock::Mutex;
use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, StorageResult};

use crate::{SqlBackend, SqlStore, ordered_index::OrderedWrite};

#[derive(Default)]
pub(crate) struct DelayedIndexWrites {
    pub(crate) is_paused: bool,
    pub(crate) batches: Vec<Vec<OrderedWrite>>,
}

/// Controls one opted-in store. Ordinary stores never acquire this lock.
/// Base rows commit normally; secondary-index mutations wait until `release`.
pub struct DelayedIndexes<B> {
    backend: Arc<B>,
    state: Arc<Mutex<DelayedIndexWrites>>,
}

impl<B: SqlBackend> SqlStore<B> {
    /// Attach a fixture-local controller before sharing the initialized store.
    pub fn with_delayed_indexes(mut self) -> (Self, DelayedIndexes<B>) {
        let state = Arc::new(Mutex::new(DelayedIndexWrites::default()));
        let controller = DelayedIndexes {
            backend: self.backend.clone(),
            state: state.clone(),
        };
        self.delayed_indexes = Some(state);
        (self, controller)
    }
}

impl<B: SqlBackend> DelayedIndexes<B> {
    /// Hold subsequent committed index changes until the test releases them.
    pub async fn pause(&self) {
        self.state.lock().await.is_paused = true;
    }

    /// Publish committed changes in order, then restore immediate publication.
    /// A failed native transaction keeps every queued change for another
    /// release.
    pub async fn release(&self) -> StorageResult<()> {
        let mut state = self.state.lock().await;
        if !state.batches.is_empty() {
            let batches = state.batches.clone();
            let engine = self.backend.engine();
            let request = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write)
                .start(self.backend.attempt_deadlines());
            self.backend
                .with_attempt(request, move |attempt| {
                    Box::pin(async move {
                        for batch in batches {
                            crate::ordered_index::write_rows(attempt, engine, batch).await?;
                        }
                        Ok(())
                    })
                })
                .await?;
            state.batches.clear();
        }
        state.is_paused = false;
        Ok(())
    }
}
