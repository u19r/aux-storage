//! Public stream operations share catalog and page decisions across backends.

use std::sync::Arc;

use async_trait::async_trait;
use storage_types::{
    DurationSeconds, StorageResult, StreamItemId, StreamName, SystemStreamScope, TimestampMillis,
    UserStreamName,
};

use crate::{
    CursorName, CursorPage, CursorPosition, ReadDirection, Stream, StreamAddress, StreamAttempt,
    StreamCursor, StreamCursorOperation, StreamError, StreamPage, StreamPartitioningMode,
    StreamPort, StreamResult, SystemStreamHistory, SystemStreamLineage, SystemStreamPage,
    SystemStreamPageRequest, SystemStreamSplitRequest, SystemStreamSplitResult,
    constants::{CURSOR_PAGE_READ, STREAM_POINT_READ, STREAM_WRITE},
};

pub struct UserStreamCleanupRequest {
    pub now: TimestampMillis,
    pub after: Option<StreamName>,
}

pub enum UserStreamCleanupPage {
    Complete,
    Continue(Option<StreamName>),
}

#[async_trait]
pub trait StreamOperations: Send + Sync {
    async fn cleanup_user_streams(
        &self,
        request: UserStreamCleanupRequest,
    ) -> StorageResult<UserStreamCleanupPage>;

    async fn create_stream(
        &self,
        name: UserStreamName,
        ttl_seconds: Option<DurationSeconds>,
        partitioning_mode: StreamPartitioningMode,
    ) -> StreamResult<StreamName>;

    async fn get_stream(&self, name: UserStreamName) -> StreamResult<Option<Stream>>;

    async fn delete_stream(&self, name: UserStreamName) -> StreamResult<()>;

    async fn append_item(
        &self,
        name: UserStreamName,
        item_data: Vec<u8>,
        partition_key: Option<&str>,
    ) -> StreamResult<StreamItemId>;

    async fn create_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        position: CursorPosition,
    ) -> StreamResult<()>;

    async fn get_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
    ) -> StreamResult<Option<StreamCursor>>;

    async fn delete_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
    ) -> StreamResult<()>;

    async fn advance_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        to_item_id: StreamItemId,
    ) -> StreamResult<()>;

    async fn read_from_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        limit: u32,
    ) -> StreamResult<CursorPage>;

    async fn read_forward(
        &self,
        stream: StreamAddress,
        exclusive_start: Option<StreamItemId>,
        limit: u32,
    ) -> StreamResult<StreamPage>;

    async fn read_backward(
        &self,
        stream: StreamAddress,
        exclusive_start: Option<StreamItemId>,
        limit: u32,
    ) -> StreamResult<StreamPage>;

    /// Logical history has lineage and checkpoint state that ordinary stream
    /// pages do not carry.
    async fn system_stream_scope(&self) -> StreamResult<SystemStreamScope>;

    async fn system_stream_lineage_catalog(
        &self,
        source_scope: SystemStreamScope,
    ) -> StreamResult<Vec<SystemStreamLineage>>;

    async fn get_system_stream_page(
        &self,
        request: SystemStreamPageRequest,
    ) -> StreamResult<SystemStreamPage>;

    async fn split_system_stream(
        &self,
        request: SystemStreamSplitRequest,
    ) -> StreamResult<SystemStreamSplitResult>;
}

/// A backend read context provides one coherent logical authority snapshot.
async fn load_system_stream_history<P: StreamPort>(port: &P) -> StreamResult<SystemStreamHistory> {
    port.with_attempt(
        crate::constants::STREAM_RANGE_READ.start(port.attempt_deadlines()),
        move |attempt| Box::pin(async move { attempt.read_system_page_start_snapshot().await }),
    )
    .await
    .map_err(StreamError::from_storage_error)
}

#[async_trait]
impl<P: StreamPort> StreamOperations for P {
    async fn cleanup_user_streams(
        &self,
        request: UserStreamCleanupRequest,
    ) -> StorageResult<UserStreamCleanupPage> {
        self.run(STREAM_WRITE, Arc::new(request), |attempt, request, _| {
            Box::pin(async move { attempt.cleanup_user_streams(request).await })
        })
        .await
    }

    async fn create_stream(
        &self,
        name: UserStreamName,
        ttl_seconds: Option<DurationSeconds>,
        partitioning_mode: StreamPartitioningMode,
    ) -> StreamResult<StreamName> {
        crate::stream_catalog::create_stream(self, name, ttl_seconds, partitioning_mode).await
    }

    async fn get_stream(&self, name: UserStreamName) -> StreamResult<Option<Stream>> {
        crate::stream_catalog::get_stream(self, name).await
    }

    async fn delete_stream(&self, name: UserStreamName) -> StreamResult<()> {
        crate::stream_catalog::delete_stream(self, name).await
    }

    async fn append_item(
        &self,
        name: UserStreamName,
        item_data: Vec<u8>,
        partition_key: Option<&str>,
    ) -> StreamResult<StreamItemId> {
        crate::stream_append::append_item(self, name, item_data, partition_key).await
    }

    async fn create_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        position: CursorPosition,
    ) -> StreamResult<()> {
        crate::validation::validate_cursor_name(&cursor_name)?;
        let input = Arc::new((stream, cursor_name, position, self.now()));
        self.run(
            STREAM_WRITE,
            input,
            |attempt, (stream, name, position, now), _| {
                Box::pin(async move {
                    StreamCursorOperation::load(attempt, stream.clone())
                        .await?
                        .create(name.clone(), *position, *now)
                        .await?
                        .into_result()
                })
            },
        )
        .await
        .map_err(StreamError::from_storage_error)
    }

    async fn get_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
    ) -> StreamResult<Option<StreamCursor>> {
        self.with_attempt(
            STREAM_POINT_READ.start(self.attempt_deadlines()),
            move |attempt| {
                Box::pin(async move {
                    let (stream, _) = crate::stream_kind::resolve_stream(attempt, &stream).await?;
                    attempt.read_cursor(&stream, &cursor_name).await
                })
            },
        )
        .await
        .map_err(StreamError::from_storage_error)
    }

    async fn delete_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
    ) -> StreamResult<()> {
        let input = Arc::new((stream, cursor_name));
        self.run(STREAM_WRITE, input, |attempt, (stream, name), _| {
            Box::pin(async move {
                StreamCursorOperation::load(attempt, stream.clone())
                    .await?
                    .delete(name)
                    .await?
                    .into_result()
            })
        })
        .await
        .map_err(StreamError::from_storage_error)
    }

    async fn advance_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        to_item_id: StreamItemId,
    ) -> StreamResult<()> {
        let input = Arc::new((stream, cursor_name, to_item_id));
        self.run(STREAM_WRITE, input, |attempt, (stream, name, target), _| {
            Box::pin(async move {
                StreamCursorOperation::load(attempt, stream.clone())
                    .await?
                    .advance(name, *target)
                    .await?
                    .into_result()
            })
        })
        .await
        .map_err(StreamError::from_storage_error)
    }

    async fn read_from_cursor(
        &self,
        stream: StreamAddress,
        cursor_name: CursorName,
        limit: u32,
    ) -> StreamResult<CursorPage> {
        let limit = crate::validate_limit(limit)?;
        let input = Arc::new((stream, cursor_name, limit));
        self.run(
            CURSOR_PAGE_READ,
            input,
            |attempt, (stream, name, limit), _| {
                Box::pin(async move {
                    StreamCursorOperation::load(attempt, stream.clone())
                        .await?
                        .read(name, *limit)
                        .await?
                        .into_result()
                })
            },
        )
        .await
        .map_err(StreamError::from_storage_error)
    }

    async fn read_forward(
        &self,
        stream: StreamAddress,
        exclusive_start: Option<StreamItemId>,
        limit: u32,
    ) -> StreamResult<StreamPage> {
        crate::stream_read::read(self, stream, exclusive_start, ReadDirection::Forward, limit).await
    }

    async fn read_backward(
        &self,
        stream: StreamAddress,
        exclusive_start: Option<StreamItemId>,
        limit: u32,
    ) -> StreamResult<StreamPage> {
        crate::stream_read::read(
            self,
            stream,
            exclusive_start,
            ReadDirection::Backward,
            limit,
        )
        .await
    }

    async fn system_stream_scope(&self) -> StreamResult<SystemStreamScope> {
        let history = load_system_stream_history(self).await?;
        Ok(history.as_ref().source_scope().clone())
    }

    async fn system_stream_lineage_catalog(
        &self,
        source_scope: SystemStreamScope,
    ) -> StreamResult<Vec<SystemStreamLineage>> {
        let history = load_system_stream_history(self).await?;
        history
            .as_ref()
            .validate_scope(&source_scope)
            .map_err(|error| crate::StreamError::validation(error.to_string()))?;
        Ok(history.as_ref().entries().to_vec())
    }

    async fn get_system_stream_page(
        &self,
        request: SystemStreamPageRequest,
    ) -> StreamResult<SystemStreamPage> {
        crate::system_stream::read::get_system_stream_page(self, request).await
    }

    async fn split_system_stream(
        &self,
        request: SystemStreamSplitRequest,
    ) -> StreamResult<SystemStreamSplitResult> {
        storage_common::retry::retry_tries(
            self,
            self.attempt_deadlines(),
            crate::constants::STREAM_CATALOG_WRITE,
            |attempt_request, _| {
                let request = request.clone();
                self.with_attempt(
                    attempt_request.scoped(storage_types::AttemptScope::Topology),
                    move |attempt| {
                        Box::pin(async move {
                            let (history, prior) = attempt
                                .read_system_split_state(
                                    request.parent().lineage_id(),
                                    request.operation_id(),
                                )
                                .await?;
                            if let Some(prior) = prior {
                                return history.replay_split(&request, &prior).map_err(|error| {
                                    storage_types::StorageError::validation(error.to_string())
                                });
                            }
                            let receipt = history.plan_split(&request).map_err(|error| {
                                storage_types::StorageError::validation(error.to_string())
                            })?;
                            attempt.write_system_split(&receipt).await?;
                            Ok(receipt.into_result())
                        })
                    },
                )
            },
        )
        .await
        .map_err(StreamError::from_storage_error)
    }
}
