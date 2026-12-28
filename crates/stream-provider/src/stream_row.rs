//! Binary stream envelope shared by every physical store.

use std::sync::Arc;

use storage_types::{StorageError, StorageResult, StreamItemId, StreamName, TimestampMillis};

use crate::{
    StreamDataType, StreamItem,
    constants::{STREAM_ROW_HEADER_BYTES, STREAM_ROW_PREFIX},
};

/// Durable row payload. The physical address owns the stream and item ID.
/// Stream identity is retained here only to choose the write address.
#[derive(Clone)]
pub struct StreamRowValue {
    stream_name: Option<StreamName>,
    data: Arc<Vec<u8>>,
    data_type: StreamDataType,
    created_at: TimestampMillis,
    // The physical index, not the payload, stores placement and expiry.
    pub(crate) bucket: Option<u8>,
    pub(crate) expires_at: Option<TimestampMillis>,
}

impl StreamRowValue {
    #[must_use]
    pub fn new(
        stream_name: StreamName,
        data: impl Into<Arc<Vec<u8>>>,
        data_type: StreamDataType,
        created_at: TimestampMillis,
    ) -> Self {
        Self {
            stream_name: Some(stream_name),
            data: data.into(),
            data_type,
            created_at,
            bucket: None,
            expires_at: None,
        }
    }

    #[must_use]
    pub fn bucket(&self) -> Option<u8> {
        self.bucket
    }

    #[must_use]
    pub fn expires_at(&self) -> Option<TimestampMillis> {
        self.expires_at
    }

    /// Maximum size of the row header and user payload.
    #[must_use]
    pub fn maximum_user_bytes() -> usize {
        STREAM_ROW_HEADER_BYTES + crate::MAX_STREAM_ITEM_DATA_BYTES
    }

    /// Encode the envelope once; the payload is already serialized bytes.
    pub fn to_bytes(&self) -> StorageResult<Vec<u8>> {
        let data_len = u32::try_from(self.data.len())
            .map_err(|_| StorageError::internal("stream row payload is too large"))?;
        let mut bytes = Vec::with_capacity(STREAM_ROW_HEADER_BYTES + self.data.len());
        bytes.extend_from_slice(STREAM_ROW_PREFIX);
        bytes.push(self.data_type as u8);
        bytes.extend_from_slice(&self.created_at.timestamp_millis().to_be_bytes());
        bytes.extend_from_slice(&data_len.to_be_bytes());
        bytes.extend_from_slice(&self.data);
        Ok(bytes)
    }

    #[must_use]
    pub fn stream_name(&self) -> Option<&StreamName> {
        self.stream_name.as_ref()
    }

    #[must_use]
    pub fn created_at(&self) -> TimestampMillis {
        self.created_at
    }
}

impl From<StreamItem> for StreamRowValue {
    fn from(item: StreamItem) -> Self {
        Self {
            stream_name: item.stream_name,
            data: Arc::new(item.data),
            data_type: item.data_type,
            created_at: item.created_at,
            bucket: None,
            expires_at: None,
        }
    }
}

/// The verified physical address supplies the stream and ID.
pub fn decode_stream_item_row(
    stream: &StreamName,
    id: StreamItemId,
    bytes: &[u8],
) -> StorageResult<StreamItem> {
    let (header, body) = bytes
        .split_first_chunk::<STREAM_ROW_HEADER_BYTES>()
        .ok_or_else(|| StorageError::internal("truncated stream row header"))?;
    if &header[..4] != STREAM_ROW_PREFIX {
        return Err(StorageError::internal("invalid stream row format"));
    }
    let header = StreamRowHeader::parse(header)?;
    let data = body;
    if data.len() != header.data_len as usize {
        return Err(StorageError::internal("invalid stream row payload length"));
    }
    Ok(StreamItem {
        id,
        stream_name: Some(stream.clone()),
        data: data.to_vec(),
        data_type: header.data_type,
        created_at: header.created_at,
    })
}

impl StreamItem {
    pub fn require_address(&self, stream: &StreamName, id: StreamItemId) -> StorageResult<()> {
        if self.id != id || self.stream_name.as_ref() != Some(stream) {
            return Err(StorageError::internal(
                "Stream row address differs from its physical key",
            ));
        }
        Ok(())
    }
}

struct StreamRowHeader {
    data_type: StreamDataType,
    created_at: TimestampMillis,
    data_len: u32,
}

impl StreamRowHeader {
    fn parse(header: &[u8; STREAM_ROW_HEADER_BYTES]) -> StorageResult<Self> {
        let data_type = decode_data_type(header[4])?;
        let timestamp = i64::from_be_bytes(
            header[5..13]
                .try_into()
                .map_err(|_| StorageError::internal("invalid stream row timestamp"))?,
        );
        let data_len = u32::from_be_bytes(
            header[13..17]
                .try_into()
                .map_err(|_| StorageError::internal("invalid stream row payload length"))?,
        );
        Ok(Self {
            data_type,
            created_at: TimestampMillis::from_timestamp(timestamp),
            data_len,
        })
    }
}

fn decode_data_type(tag: u8) -> StorageResult<StreamDataType> {
    Ok(match tag {
        0 => StreamDataType::Binary,
        1 => StreamDataType::Json,
        2 => StreamDataType::Text,
        3 => StreamDataType::DynamoDbJson,
        4 => StreamDataType::DeleteMarker,
        5 => StreamDataType::StreamPointer,
        _ => return Err(StorageError::internal("invalid stream row data type")),
    })
}
