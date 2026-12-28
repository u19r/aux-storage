//! User-stream catalog decisions shared by the SQL and KV stores.

use std::sync::Arc;

use infrastructure_provider::physical_attempt::PhysicalRecordOperation;
use storage_types::{DurationSeconds, SemanticDecision, StorageResult, StreamName, UserStreamName};

use crate::{
    Stream, StreamAttempt, StreamError, StreamPartitioningMode, StreamPartitioningSupport,
    StreamPort, StreamResult,
    constants::{STREAM_CATALOG_WRITE, STREAM_POINT_READ, USER_STREAM_PREFIX},
};

#[derive(Clone, Copy)]
pub enum StreamCatalogLookup<'a> {
    Name(&'a str),
    Id(&'a StreamName),
}

impl StreamCatalogLookup<'_> {
    #[must_use]
    pub fn matches(self, record: &Stream) -> bool {
        match self {
            Self::Name(name) => record.name.as_str() == name,
            Self::Id(id) => record.internal_id == *id,
        }
    }
}

pub(crate) async fn create_stream<P: StreamPort>(
    port: &P,
    name: UserStreamName,
    ttl_seconds: Option<DurationSeconds>,
    partitioning_mode: StreamPartitioningMode,
) -> StreamResult<StreamName> {
    crate::validation::validate_user_stream_name(&name)?;
    if let Some(ttl_seconds) = ttl_seconds {
        crate::validation::validate_ttl_seconds(*ttl_seconds)?;
    }
    let partitioning_mode = match (partitioning_mode, port.partitioning_support()) {
        (StreamPartitioningMode::KeyOrdered, StreamPartitioningSupport::NormalizeToSingle) => {
            StreamPartitioningMode::Single
        }
        (StreamPartitioningMode::KeyOrdered, StreamPartitioningSupport::KeyOrdered) => {
            StreamPartitioningMode::KeyOrdered
        }
        (StreamPartitioningMode::Single, _) => StreamPartitioningMode::Single,
    };
    let internal_id = new_stream_id();
    let stream = Stream {
        name,
        internal_id: internal_id.clone(),
        ttl_seconds,
        partitioning_mode,
        created_at: port.now(),
    };
    let decision = port
        .run(
            STREAM_CATALOG_WRITE,
            Arc::new(stream),
            |attempt, stream, _| Box::pin(create_stream_in_attempt(attempt, stream)),
        )
        .await
        .map_err(StreamError::from_storage_error)?;
    decision
        .into_result()
        .map_err(StreamError::from_storage_error)?;
    Ok(internal_id)
}

async fn create_stream_in_attempt<A: StreamAttempt>(
    attempt: &mut A,
    stream: &Stream,
) -> StorageResult<SemanticDecision<()>> {
    let mut settlement = PhysicalRecordOperation::new(attempt);
    let attempt = settlement.as_mut();
    let result = async {
        let name = stream.name.as_str();
        if attempt
            .read_stream_record(StreamCatalogLookup::Name(name))
            .await?
            .is_some()
        {
            return Ok(SemanticDecision::Rejected(
                StreamError::stream_already_exists(name).into_storage_error(),
            ));
        }
        attempt.insert_stream_record(stream).await?;
        Ok(SemanticDecision::Accepted(()))
    }
    .await;
    settlement.complete(result)
}

pub(crate) async fn load_user_stream_in_attempt<A: StreamAttempt>(
    attempt: &mut A,
    name: &UserStreamName,
) -> StorageResult<SemanticDecision<Stream>> {
    let mut settlement = PhysicalRecordOperation::new(attempt);
    let attempt = settlement.as_mut();
    let result = async {
        Ok(attempt
            .read_stream_record(StreamCatalogLookup::Name(name.as_str()))
            .await?
            .map(SemanticDecision::Accepted)
            .unwrap_or_else(|| {
                SemanticDecision::Rejected(
                    StreamError::stream_not_found(name.as_str()).into_storage_error(),
                )
            }))
    }
    .await;
    settlement.complete(result)
}

pub(crate) async fn get_stream<P: StreamPort>(
    port: &P,
    name: UserStreamName,
) -> StreamResult<Option<Stream>> {
    port.with_attempt(
        STREAM_POINT_READ.start(port.attempt_deadlines()),
        move |attempt| {
            Box::pin(async move {
                attempt
                    .read_stream_record(StreamCatalogLookup::Name(name.as_str()))
                    .await
            })
        },
    )
    .await
    .map_err(StreamError::from_storage_error)
}

pub(crate) async fn delete_stream<P: StreamPort>(
    port: &P,
    name: UserStreamName,
) -> StreamResult<()> {
    let decision = port
        .run(STREAM_CATALOG_WRITE, Arc::new(name), |attempt, name, _| {
            Box::pin(delete_in_attempt(attempt, name))
        })
        .await
        .map_err(StreamError::from_storage_error)?;
    decision
        .into_result()
        .map_err(StreamError::from_storage_error)
}

/// One try: load the live catalog row, then delete it.
async fn delete_in_attempt<A: StreamAttempt>(
    attempt: &mut A,
    name: &UserStreamName,
) -> StorageResult<SemanticDecision<()>> {
    match load_user_stream_in_attempt(attempt, name).await? {
        SemanticDecision::Accepted(stream) => {
            let mut settlement = PhysicalRecordOperation::new(attempt);
            let result = settlement.as_mut().delete_stream_record(&stream).await;
            settlement.complete(result)?;
            Ok(SemanticDecision::Accepted(()))
        }
        SemanticDecision::Rejected(error) => Ok(SemanticDecision::Rejected(error)),
    }
}

fn new_stream_id() -> StreamName {
    let mut id = USER_STREAM_PREFIX.to_vec();
    id.extend_from_slice(storage_types::ambient::uuid_now_v7().as_bytes());
    StreamName::from(id)
}
