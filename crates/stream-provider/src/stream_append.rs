//! A user-stream append decides its mode inside one native write attempt.

use std::sync::Arc;

use infrastructure_provider::physical_attempt::PhysicalRecordOperation;
use sha2::{Digest, Sha256};
use storage_types::{StorageResult, StreamItemId, StreamName, TimestampMillis, UserStreamName};

use crate::{
    Stream, StreamAppendAllocation, StreamAttempt, StreamDataType, StreamError,
    StreamPartitioningMode, StreamPort, StreamResult, StreamRowValue, StreamValidationKind,
    constants::STREAM_WRITE,
};

/// Validated append payload and request timestamp.
#[derive(Clone)]
pub struct UserStreamAppend {
    // Native attempt callbacks own their input; retries share the unchanged
    // payload.
    data: Arc<Vec<u8>>,
    bucket: Option<u8>,
    captured_at: TimestampMillis,
}

impl UserStreamAppend {
    pub fn validate_data(item_data: &[u8]) -> StreamResult<()> {
        if item_data.is_empty() {
            return Err(StreamError::validation(StreamValidationKind::ItemDataEmpty));
        }
        if item_data.len() > crate::MAX_STREAM_ITEM_DATA_BYTES {
            return Err(StreamError::validation(
                StreamValidationKind::ItemDataTooLarge,
            ));
        }
        Ok(())
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    pub fn captured_at(&self) -> TimestampMillis {
        self.captured_at
    }

    pub fn try_new(
        data: Vec<u8>,
        partition_key: Option<&str>,
        captured_at: TimestampMillis,
    ) -> StreamResult<Self> {
        Self::validate_data(&data)?;
        Ok(Self {
            data: Arc::new(data),
            bucket: partition_key
                .filter(|key| !key.is_empty())
                .map(|key| Sha256::digest(key)[0]),
            captured_at,
        })
    }

    pub fn into_row(self, name: StreamName) -> StreamRowValue {
        StreamRowValue::new(name, self.data, StreamDataType::Text, self.captured_at)
    }
}

pub(crate) async fn append_item<P: StreamPort>(
    port: &P,
    name: UserStreamName,
    item_data: Vec<u8>,
    partition_key: Option<&str>,
) -> StreamResult<StreamItemId> {
    let input = UserStreamAppend::try_new(item_data, partition_key, port.now())?;
    let (staged, stamp) = storage_common::retry::retry_tries(
        port,
        port.attempt_deadlines(),
        STREAM_WRITE,
        |attempt_request, _| {
            let input = input.clone();
            let name = name.clone();
            port.with_committed_stream_attempt(attempt_request, move |attempt| {
                Box::pin(async move {
                    let stream = crate::stream_catalog::load_user_stream_in_attempt(attempt, &name)
                        .await?
                        .into_result()?;
                    append_user_row(attempt, stream, input).await
                })
            })
        },
    )
    .await
    .map_err(StreamError::from_storage_error)?;
    staged
        .resolve(stamp.versionstamp)
        .map_err(StreamError::from_storage_error)
}

async fn append_user_row<A: StreamAttempt>(
    attempt: &mut A,
    stream: Stream,
    input: UserStreamAppend,
) -> StorageResult<StreamAppendAllocation> {
    let bucket = match stream.partitioning_mode {
        StreamPartitioningMode::Single => None,
        StreamPartitioningMode::KeyOrdered => Some(input.bucket.ok_or_else(|| {
            StreamError::validation(StreamValidationKind::MissingPartitionKey).into_storage_error()
        })?),
    };
    let expires_at = stream.ttl_seconds.map(|ttl| input.captured_at + ttl);
    let mut row = input.into_row(stream.internal_id);
    row.bucket = bucket;
    row.expires_at = expires_at;
    let mut operation = PhysicalRecordOperation::new(attempt);
    let result = operation.as_mut().append_stream_row(row).await;
    operation.complete(result)
}
