use storage_types::{
    BoundTableInfo, GetRecordsRequest, GetRecordsResponse, GetStreamRecordsRequest, StorageEnum,
    StorageError, StorageResult, TableHistoryTarget, TableName, stream_arn_table_name,
    stream_identity,
};

use super::{
    iterator::{StreamIterator, invalid_shard_iterator, validate_streams_page_limit},
    record::dynamodb_stream_record,
};
use crate::{
    DynamoPort, StreamRetentionPort,
    dynamo_table_stream::{
        TableStreamImageSelection, TableStreamReadOptions, read_table_stream_page,
    },
};

pub trait DynamoStreamRead: Send + Sync + 'static {
    type Response: Send + 'static;
    fn table_name(&self) -> &TableName;
    fn stream_arn(&self) -> &str;
    /// The error for a stream the request names but the table does not have.
    fn stream_missing(&self) -> StorageError {
        stream_not_found()
    }
    fn validate_time(&self, _now: storage_types::TimestampMillis) -> StorageResult<()> {
        Ok(())
    }
    fn read<A: StreamRetentionPort>(
        &self,
        attempt: &mut A,
        table: &BoundTableInfo,
        stream: &crate::PublicStreamHistory,
        now: storage_types::TimestampMillis,
    ) -> impl Future<Output = StorageResult<Self::Response>> + Send;
}

pub(crate) async fn read_dynamo_stream<P: DynamoPort, S: DynamoStreamRead>(
    port: &P,
    request: S,
) -> StorageResult<S::Response> {
    let now = port.now();
    request.validate_time(now)?;
    let state = std::sync::Arc::new(request);
    crate::dynamo_operation_port::read_operation(
        port,
        crate::constants::RANGE_READ,
        move |attempt, session| {
            Box::pin(async move {
                let request = state.as_ref();
                // An internal table's stream is as unknown to a customer as
                // one that never existed.
                if !crate::dynamo_list_tables::is_public_table_name(request.table_name()) {
                    return Err(request.stream_missing());
                }
                let stream = crate::public_stream_history::find(attempt, request.stream_arn(), now)
                    .await?
                    .ok_or_else(|| request.stream_missing())?;
                let publication = if stream.closed.is_none() {
                    let (current, publication) =
                        session.resolve_table(attempt, request.table_name()).await?;
                    current.require_data_readable()?;
                    require_stream_table(&current, request.table_name(), request.stream_arn())
                        .map_err(|_| request.stream_missing())?;
                    publication
                } else {
                    None
                };
                let table = stream.bound();
                let response = request.read(attempt, &table, &stream, now).await?;
                Ok((response, publication))
            })
        },
    )
    .await
}

fn require_stream_table(
    table: &BoundTableInfo,
    table_name: &TableName,
    arn: &str,
) -> StorageResult<()> {
    if &table.info.table_name != table_name
        || !table.info.has_enabled_stream()
        || table
            .stream_identity()
            .is_none_or(|identity| stream_identity(&table.info.table_name, identity).0 != arn)
    {
        return Err(stream_not_found());
    }
    Ok(())
}

/// An unknown shard of an existing stream.
pub(crate) fn shard_not_found() -> StorageError {
    StorageEnum::ResourceNotFound {
        resource_type: "shard",
        resource_id: String::new(),
    }
    .into()
}

/// A stream ARN naming no stream, reported with the ARN as DescribeStream does.
pub(crate) fn stream_arn_not_found(arn: &str) -> StorageError {
    StorageEnum::ResourceNotFound {
        resource_type: "stream",
        resource_id: arn.to_owned(),
    }
    .into()
}

pub(crate) fn stream_not_found() -> StorageError {
    StorageEnum::ResourceNotFound {
        resource_type: "stream",
        resource_id: String::new(),
    }
    .into()
}

pub struct GetDynamoStreamRecords {
    iterator: StreamIterator,
    table_name: TableName,
    limit: u32,
}

impl TryFrom<GetRecordsRequest> for GetDynamoStreamRecords {
    type Error = StorageError;
    fn try_from(request: GetRecordsRequest) -> StorageResult<Self> {
        validate_streams_page_limit(request.limit, 1_000)?;
        let iterator = StreamIterator::decode(&request.shard_iterator)?;
        let table_name = stream_arn_table_name(iterator.stream_arn.as_str())?;
        Ok(Self {
            iterator,
            table_name,
            limit: request.limit.unwrap_or(1_000),
        })
    }
}

impl DynamoStreamRead for GetDynamoStreamRecords {
    type Response = GetRecordsResponse;
    fn table_name(&self) -> &TableName {
        &self.table_name
    }
    fn stream_arn(&self) -> &str {
        &self.iterator.stream_arn
    }
    fn validate_time(&self, now: storage_types::TimestampMillis) -> StorageResult<()> {
        self.iterator.validate_time(now)
    }
    async fn read<A: StreamRetentionPort>(
        &self,
        attempt: &mut A,
        table: &BoundTableInfo,
        stream: &crate::PublicStreamHistory,
        now: storage_types::TimestampMillis,
    ) -> StorageResult<Self::Response> {
        let start = self.iterator.page_token.clone();
        if let Some(start) = &start {
            // This API never issued a token it cannot decode. A decodable one
            // of another incarnation, scope or lane names history that this
            // stream no longer has.
            let checkpoint = start
                .parse::<storage_types::TableStreamCheckpoint>()
                .map_err(|_| invalid_shard_iterator())?;
            if checkpoint.history_id() != table.history_id {
                return Err(StorageEnum::TrimmedDataAccess.into());
            }
        }
        let response = read_table_stream_page(
            attempt,
            table,
            &GetStreamRecordsRequest::table_at_incarnation(
                TableHistoryTarget::from(table),
                start,
                Some(self.limit),
            ),
            TableStreamReadOptions {
                now,
                selection: TableStreamImageSelection::DynamoDbImages,
                shard_id: Some(&self.iterator.shard_id),
                public_stream: Some(stream),
            },
        )
        .await
        .map_err(|error| match error.as_ref() {
            StorageEnum::HistoryUnavailable => StorageEnum::TrimmedDataAccess.into(),
            StorageEnum::ResourceNotFound { resource_type, .. } if *resource_type == "shard" => {
                invalid_shard_iterator()
            }
            _ => error,
        })?;
        let view = table
            .info
            .stream_specification
            .as_ref()
            .and_then(storage_types::StreamSpecification::effective_view)
            .ok_or_else(stream_not_found)?;
        let stream_arn = &self.iterator.stream_arn;
        let owner = table
            .info
            .dynamodb_identity
            .as_deref()
            .unwrap_or_else(|| storage_types::MessagingIdentity::dynamodb_default());
        Ok(GetRecordsResponse {
            next_shard_iterator: (!response.sealed_end).then(|| {
                StreamIterator::new(
                    self.iterator.stream_arn.clone(),
                    self.iterator.shard_id.clone(),
                    now,
                )
                .with_page_token(Some(response.checkpoint))
                .encode()
            }),
            records: response
                .records
                .into_iter()
                .map(|record| {
                    dynamodb_stream_record(record, view.clone(), stream_arn, &owner.region)
                })
                .collect(),
        })
    }
}
