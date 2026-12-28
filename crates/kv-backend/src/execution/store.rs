use std::{future::Future, sync::Arc};

use execution_provider::execution_port::ExecutionPort;
use futures::future::BoxFuture;
use storage_types::{AttemptRequest, NativeCommit, StorageResult};

use super::attempt::KvExecutionAttempt;
use crate::{KvBackend, KvStore};

impl<B: KvBackend + 'static> ExecutionPort for KvStore<B> {
    fn wake_board(&self) -> Option<Arc<storage_common::wake::WakeBoard>> {
        self.backend
            .wake_board(storage_types::WakeFamily::Execution)
    }

    fn ordinary_write_read_version_policy(&self) -> storage_types::ReadVersionPolicy {
        self.backend.ordinary_write_read_version_policy()
    }

    type Attempt<'native>
        = KvExecutionAttempt<'native, B::Attempt>
    where Self: 'native;

    async fn with_attempt<R, F>(&self, request: AttemptRequest, step: F) -> StorageResult<R>
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        self.with_committed_attempt(request, step)
            .await
            .map(|(result, _)| result)
    }

    fn with_committed_attempt<R, F>(
        &self,
        request: AttemptRequest,
        step: F,
    ) -> impl Future<Output = StorageResult<(R, NativeCommit)>> + Send
    where
        R: Send + 'static,
        F: for<'native, 'borrow> FnOnce(
                &'borrow mut Self::Attempt<'native>,
            ) -> BoxFuture<'borrow, StorageResult<R>>
            + Send
            + 'static,
    {
        let backend = Arc::clone(&self.backend);
        let board = if backend.topology() == crate::KvTopology::Local {
            backend.wake_board(storage_types::WakeFamily::Execution)
        } else {
            None
        };
        let staged = storage_common::wake::StagedWakes::default();
        let body_staged = staged.clone();
        self.admission.settle(
            request,
            staged.publish_after(
                board,
                true,
                |_| storage_types::StorageError::internal("execution attempt task stopped"),
                async move {
                    backend
                        .with_committed_attempt(request, move |native| {
                            Box::pin(async move {
                                let mut attempt = KvExecutionAttempt {
                                    native,
                                    stamp_reserved: false,
                                    wakes: Vec::new(),
                                };
                                let result = step(&mut attempt).await;
                                body_staged.store(attempt.wakes);
                                result
                            })
                        })
                        .await
                },
            ),
        )
    }
}
