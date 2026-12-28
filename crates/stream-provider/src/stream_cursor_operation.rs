//! Cursor writes consume one protected stream observation on one native
//! attempt.

use std::num::NonZeroU32;

use infrastructure_provider::physical_attempt::PhysicalRecordOperation;
use storage_types::{SemanticDecision, StorageError, StorageResult, StreamItemId, TimestampMillis};

use crate::{
    CursorName, CursorPage, CursorPosition, ReadDirection, Stream, StreamAddress, StreamAttempt,
    StreamCursor, StreamError, StreamPartitioningMode, StreamReadRequest, StreamValidationKind,
};

/// This is a short-lived borrow, not a transaction opener or durable owner.
/// Consuming methods keep the selected stream, layout and native attempt
/// together. A cursor operation cannot accidentally read another stream.
pub struct StreamCursorOperation<'native, A> {
    attempt: &'native mut A,
    stream: storage_types::StreamName,
    partitioning_mode: StreamPartitioningMode,
    through: Option<StreamItemId>,
}

impl<'native, A: StreamAttempt> StreamCursorOperation<'native, A> {
    /// Ordinary callers resolve the addressed stream once on this native
    /// attempt.
    pub async fn load(attempt: &'native mut A, address: StreamAddress) -> StorageResult<Self> {
        let (stream, partitioning_mode) = {
            let mut settlement = PhysicalRecordOperation::new(attempt);
            let result = crate::stream_kind::resolve_stream(settlement.as_mut(), &address).await;
            settlement.complete(result)?
        };
        Ok(Self {
            attempt,
            stream,
            partitioning_mode,
            through: None,
        })
    }

    /// The caller must bind the original user catalog and its complete
    /// committed application snapshot on this same native attempt.
    pub fn from_committed_stream(attempt: &'native mut A, stream: Stream) -> Self {
        Self {
            attempt,
            stream: stream.internal_id,
            partitioning_mode: stream.partitioning_mode,
            through: Some(StreamItemId::MAX),
        }
    }
}

impl<A: StreamAttempt> StreamCursorOperation<'_, A> {
    pub async fn create(
        self,
        name: CursorName,
        position: CursorPosition,
        captured_at: TimestampMillis,
    ) -> StorageResult<SemanticDecision<()>> {
        let mut settlement = PhysicalRecordOperation::new(self.attempt);
        let attempt = settlement.as_mut();
        let result = async {
            if attempt.read_cursor(&self.stream, &name).await?.is_some() {
                return Ok(SemanticDecision::Rejected(
                    StreamError::cursor_already_exists(name.as_str()).into_storage_error(),
                ));
            }
            let position = match position {
                CursorPosition::Head => StreamItemId::default(),
                CursorPosition::Tail => attempt
                    .read_stream_position(&self.stream, self.partitioning_mode, None, self.through)
                    .await?
                    .unwrap_or_default(),
            };
            attempt
                .write_cursor(
                    StreamCursor {
                        name,
                        stream_name: self.stream,
                        position,
                        created_at: captured_at,
                    },
                    None,
                )
                .await?;
            Ok(SemanticDecision::Accepted(()))
        }
        .await;
        settlement.complete(result)
    }

    pub async fn delete(self, name: &CursorName) -> StorageResult<SemanticDecision<()>> {
        let mut settlement = PhysicalRecordOperation::new(self.attempt);
        let attempt = settlement.as_mut();
        let result = async {
            if attempt.read_cursor(&self.stream, name).await?.is_none() {
                return Ok(missing_cursor(name));
            }
            attempt.delete_cursor(&self.stream, name).await?;
            Ok(SemanticDecision::Accepted(()))
        }
        .await;
        settlement.complete(result)
    }

    pub async fn advance(
        self,
        name: &CursorName,
        to_item_id: StreamItemId,
    ) -> StorageResult<SemanticDecision<()>> {
        let mut settlement = PhysicalRecordOperation::new(self.attempt);
        let attempt = settlement.as_mut();
        let result = async {
            let Some(mut cursor) = attempt.read_cursor(&self.stream, name).await? else {
                return Ok(missing_cursor(name));
            };
            let previous = cursor.position;
            if to_item_id < previous {
                return Ok(SemanticDecision::Rejected(StorageError::validation(
                    "cursor position cannot move backward",
                )));
            }
            if to_item_id == previous {
                return Ok(SemanticDecision::Accepted(()));
            }
            let target = attempt
                .read_stream_position(
                    &self.stream,
                    self.partitioning_mode,
                    Some(to_item_id),
                    self.through,
                )
                .await?;
            if target != Some(to_item_id) {
                return Ok(SemanticDecision::Rejected(
                    StreamError::validation(StreamValidationKind::TargetItemNotFound)
                        .into_storage_error(),
                ));
            }
            cursor.position = to_item_id;
            attempt.write_cursor(cursor, Some(previous)).await?;
            Ok(SemanticDecision::Accepted(()))
        }
        .await;
        settlement.complete(result)
    }

    pub async fn read(
        self,
        name: &CursorName,
        limit: NonZeroU32,
    ) -> StorageResult<SemanticDecision<CursorPage>> {
        let mut settlement = PhysicalRecordOperation::new(self.attempt);
        let attempt = settlement.as_mut();
        let result = async {
            let Some(mut cursor) = attempt.read_cursor(&self.stream, name).await? else {
                return Ok(missing_cursor(name));
            };
            let request = StreamReadRequest {
                partitioning_mode: self.partitioning_mode,
                exclusive_start: Some(cursor.position),
                direction: ReadDirection::Forward,
                limit,
            };
            let page = attempt
                .read_stream_page(&self.stream, &request, self.through)
                .await?
                .finish(&request, &self.stream)?;
            let previous = cursor.position;
            let position = page.items.last().map_or(previous, |item| item.id);
            if !page.items.is_empty() {
                cursor.position = position;
                attempt.write_cursor(cursor, Some(previous)).await?;
            }
            Ok(SemanticDecision::Accepted(CursorPage {
                items: page.items,
                cursor_position: position,
                has_more: page.has_more,
            }))
        }
        .await;
        settlement.complete(result)
    }
}

fn missing_cursor<T>(name: &CursorName) -> SemanticDecision<T> {
    SemanticDecision::Rejected(StreamError::cursor_not_found(name.as_str()).into_storage_error())
}
