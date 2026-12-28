use storage_types::{
    DYNAMODB_STREAM_RECORDS_LIMIT_MAX, DYNAMODB_STREAM_RECORDS_LIMIT_MESSAGE,
    DYNAMODB_STREAM_RECORDS_LIMIT_MIN, StorageError, StorageResult, TableStreamSequence,
};

use crate::{
    constants::DYNAMODB_STREAM_ITERATOR_VERSION, public_stream_history::PUBLIC_SEQUENCE_BASE,
};

const INVALID_SEQUENCE_MESSAGE: &str = "Invalid SequenceNumber for the shard";
const SEQUENCE_NUMBER_NULL_MESSAGE: &str =
    "One or more parameter values were invalid: SequenceNumber cannot be null";

/// A shard iterator the stream never issued: malformed, or naming no shard.
pub(super) fn invalid_shard_iterator() -> StorageError {
    StorageError::raw_validation("Invalid ShardIterator")
}

pub(super) struct StreamIterator {
    pub stream_arn: String,
    pub shard_id: String,
    pub(super) page_token: Option<String>,
    expires_at: storage_types::TimestampMillis,
}

impl StreamIterator {
    pub(super) fn new(
        stream_arn: String,
        shard_id: String,
        now: storage_types::TimestampMillis,
    ) -> Self {
        Self {
            stream_arn,
            shard_id,
            page_token: None,
            expires_at: storage_types::TimestampMillis::from_timestamp(
                now.timestamp_millis().saturating_add(15 * 60 * 1_000),
            ),
        }
    }

    pub(super) fn with_page_token(mut self, page_token: Option<String>) -> Self {
        self.page_token = page_token;
        self
    }

    pub(super) fn validate_time(&self, now: storage_types::TimestampMillis) -> StorageResult<()> {
        if now >= self.expires_at {
            return Err(storage_types::StorageEnum::ExpiredIterator.into());
        }
        Ok(())
    }

    pub(super) fn encode(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}",
            DYNAMODB_STREAM_ITERATOR_VERSION,
            self.stream_arn,
            self.shard_id,
            self.expires_at.timestamp_millis(),
            self.page_token.as_deref().unwrap_or("")
        )
    }

    pub(super) fn decode(value: &str) -> StorageResult<Self> {
        let parts = value.split('|').collect::<Vec<_>>();
        if parts.len() != 5 || parts[0] != DYNAMODB_STREAM_ITERATOR_VERSION {
            return Err(invalid_shard_iterator());
        }
        Ok(Self {
            stream_arn: parts[1].to_string(),
            shard_id: parts[2].to_string(),
            expires_at: storage_types::TimestampMillis::from_timestamp(
                parts[3].parse().map_err(|_| invalid_shard_iterator())?,
            ),
            page_token: (!parts[4].is_empty()).then(|| parts[4].to_string()),
        })
    }
}

pub(super) fn validate_streams_page_limit(limit: Option<u32>, max: u32) -> StorageResult<()> {
    if let Some(limit) = limit
        && !(DYNAMODB_STREAM_RECORDS_LIMIT_MIN..=max).contains(&limit)
    {
        let message = if max == DYNAMODB_STREAM_RECORDS_LIMIT_MAX {
            DYNAMODB_STREAM_RECORDS_LIMIT_MESSAGE.to_string()
        } else {
            format!("Limit must be between 1 and {max}")
        };
        return Err(StorageError::raw_validation(message));
    }
    Ok(())
}

pub struct GetDynamoShardIterator {
    stream_arn: String,
    shard_id: String,
    table_name: storage_types::TableName,
    start: IteratorStart,
}

enum IteratorStart {
    TrimHorizon,
    Latest,
    Sequence { number: u128, after: bool },
}

impl TryFrom<storage_types::GetShardIteratorRequest> for GetDynamoShardIterator {
    type Error = StorageError;
    fn try_from(request: storage_types::GetShardIteratorRequest) -> StorageResult<Self> {
        let table_name = storage_types::stream_arn_table_name(request.stream_arn.as_str())?;
        let start = match request.shard_iterator_type.as_str() {
            "TRIM_HORIZON" => IteratorStart::TrimHorizon,
            "LATEST" => IteratorStart::Latest,
            "AT_SEQUENCE_NUMBER" | "AFTER_SEQUENCE_NUMBER" => {
                let sequence = request
                    .sequence_number
                    .as_deref()
                    .ok_or_else(|| StorageError::raw_validation(SEQUENCE_NUMBER_NULL_MESSAGE))?;
                if !(21..=40).contains(&sequence.len())
                    || !sequence.bytes().all(|byte| byte.is_ascii_digit())
                {
                    return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE));
                }
                let number = sequence
                    .parse()
                    .map_err(|_| StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE))?;
                IteratorStart::Sequence {
                    number,
                    after: request.shard_iterator_type == "AFTER_SEQUENCE_NUMBER",
                }
            }
            _ => {
                return Err(StorageError::raw_validation(
                    "ShardIteratorType must be TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER or \
                     AFTER_SEQUENCE_NUMBER",
                ));
            }
        };
        Ok(Self {
            stream_arn: request.stream_arn,
            shard_id: request.shard_id,
            start,
            table_name,
        })
    }
}

impl super::DynamoStreamRead for GetDynamoShardIterator {
    type Response = storage_types::GetShardIteratorResponse;
    fn table_name(&self) -> &storage_types::TableName {
        &self.table_name
    }
    fn stream_arn(&self) -> &str {
        &self.stream_arn
    }
    async fn read<A: crate::maintenance::StreamRetentionPort>(
        &self,
        attempt: &mut A,
        table: &storage_types::BoundTableInfo,
        stream: &crate::PublicStreamHistory,
        now: storage_types::TimestampMillis,
    ) -> StorageResult<Self::Response> {
        let state =
            crate::table_history_read::TableHistoryReadState::load_public(attempt, table, stream)
                .await?;
        let lane = state.select_lanes(Some(&self.shard_id))?[0];
        let iterator = StreamIterator::new(self.stream_arn.clone(), self.shard_id.clone(), now);
        let position = match self.start {
            IteratorStart::TrimHorizon => None,
            IteratorStart::Latest => Some(lane.through.clone()),
            IteratorStart::Sequence { number, after } => {
                Some(sequence_position(lane, number, after)?)
            }
        };
        let iterator = if let Some(position) = position {
            let checkpoint = storage_types::TableStreamCheckpoint::try_new(
                table.history_id,
                state.source_scope,
                vec![position],
                storage_types::TableStreamReadProgress {
                    next_lane: 0,
                    initial_visibility_cutoff: None,
                },
            )?;
            iterator.with_page_token(Some(checkpoint.to_string()))
        } else {
            iterator
        };
        Ok(storage_types::GetShardIteratorResponse {
            shard_iterator: iterator.encode(),
        })
    }
}

/// The exclusive start of a requested sequence. A number inside the lane that
/// names no record of it (another table's record, or a gap) cannot be told
/// from a trimmed or skipped one without a history read, so the iterator
/// starts at the next record at or after that number. A number beyond the
/// lane's published bound was never issued for this shard.
fn sequence_position(
    lane: &crate::table_history_read::TableHistoryReadLane,
    number: u128,
    after: bool,
) -> StorageResult<storage_types::SystemStreamPosition> {
    let origin =
        TableStreamSequence::try_from(lane.origin.offset())?.number() + PUBLIC_SEQUENCE_BASE;
    if number == 0 {
        return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE));
    }
    // A read just before or at the exclusive origin starts with the first
    // record. Earlier positions cannot address a previous enable's records.
    if number <= origin {
        if number == origin || number.checked_add(1) == Some(origin) {
            return Ok(lane.origin.clone());
        }
        return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE));
    }
    let through =
        TableStreamSequence::try_from(lane.through.offset())?.number() + PUBLIC_SEQUENCE_BASE;
    if number > through {
        return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE));
    }
    let sequence = TableStreamSequence::from_number(number - PUBLIC_SEQUENCE_BASE)
        .map_err(|_| StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE))?;
    let key = if after {
        Some(sequence.native_key())
    } else {
        sequence.native_key().predecessor()
    };
    let offset = match key {
        // No record sits at or before the zero sequence, so it is not this
        // shard's.
        None => return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE)),
        Some(key) if lane.through.offset().versionstamp().is_some() => lane
            .origin
            .with_versionstamp(*key.as_bytes())
            .map_err(|_| StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE))?
            .offset()
            .clone(),
        Some(key) => {
            if key.as_bytes()[..4] != [0; 4] {
                return Err(StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE));
            }
            let mut bytes = [0; 8];
            bytes.copy_from_slice(&key.as_bytes()[4..]);
            storage_types::SystemStreamOffset::try_new(u64::from_be_bytes(bytes).to_string())
                .map_err(|_| StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE))?
        }
    };
    let position = storage_types::SystemStreamPosition::try_new(
        lane.lane.shard_id().as_str(),
        lane.lane.lineage_id().as_str(),
        offset.as_str(),
    )
    .map_err(|_| StorageError::raw_validation(INVALID_SEQUENCE_MESSAGE))?;
    Ok(position)
}
