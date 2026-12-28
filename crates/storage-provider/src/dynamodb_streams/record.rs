use storage_types::{
    AttributeMap, DynamoDbStreamsRecord, KeyAttributes, StreamRecord, StreamRecordDetails,
    StreamUserIdentity, StreamViewType, TableName, TimestampMillis, TimestampSecondsFractional,
};

/// Image pairs belong exclusively to the standard DynamoDB Streams adapter.
pub(crate) struct DynamoStreamRecord {
    pub size_bytes: u64,
    pub change: stream_provider::StreamChange,
    /// Set only for a `Snapshot` page.
    pub cursor: Option<String>,
    pub source_table_name: Option<TableName>,
    pub keys: KeyAttributes,
    pub sequence_number: storage_types::TableStreamSequence,
    pub created_at: TimestampMillis,
    pub user_identity: Option<StreamUserIdentity>,
    pub old_image: Option<AttributeMap>,
    pub new_image: Option<AttributeMap>,
}

impl From<DynamoStreamRecord> for StreamRecord {
    fn from(record: DynamoStreamRecord) -> Self {
        Self {
            cursor: record.cursor,
            source_table_name: record.source_table_name,
            keys: record.keys,
            sequence_number: record.sequence_number.to_string(),
            item: record.new_image,
            system_position: None,
        }
    }
}

pub(super) fn dynamodb_stream_record(
    record: DynamoStreamRecord,
    view: StreamViewType,
    stream_arn: &str,
    region: &str,
) -> DynamoDbStreamsRecord {
    let event_name = match record.change {
        stream_provider::StreamChange::Insert => "INSERT",
        stream_provider::StreamChange::Modify => "MODIFY",
        stream_provider::StreamChange::Remove => "REMOVE",
    }
    .to_string();
    let sequence_number = crate::public_stream_history::encode_sequence(record.sequence_number);
    DynamoDbStreamsRecord {
        event_id: sequence_number.clone(),
        event_name,
        event_version: "1.1".to_string(),
        event_source: "aws:dynamodb".to_string(),
        aws_region: region.to_owned(),
        event_source_arn: stream_arn.to_string(),
        user_identity: record.user_identity,
        dynamodb: StreamRecordDetails {
            // AWS rounds the creation time down to the second.
            approximate_creation_date_time: Some(TimestampSecondsFractional::from_seconds(
                TimestampSecondsFractional::from(record.created_at)
                    .as_seconds()
                    .floor(),
            )),
            keys: record.keys,
            sequence_number,
            stream_view_type: view,
            size_bytes: record.size_bytes,
            old_image: record.old_image,
            new_image: record.new_image,
        },
    }
}
