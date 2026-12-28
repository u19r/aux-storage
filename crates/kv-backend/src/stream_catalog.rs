//! Immutable stream metadata is addressed by either name or internal ID.
//! Both copies and all data for the ID are removed in one native attempt.

use storage_common::diagnostics::NativeEngine;
use storage_types::{StorageError, StorageResult, StreamItemId, storage_serde};
use stream_provider::{Stream, StreamCatalogLookup, StreamPartitioningMode};

use crate::{
    KvAttempt, KvMutation, ReadProtection,
    constants::{
        STREAM_CATALOG_PREFIX, STREAM_EXPIRY_PREFIX, STREAM_ID_PREFIX, STREAM_ORDER_PREFIX,
        STREAM_PAYLOAD_PREFIX,
    },
    stream_cursor::cursor_stream_prefix,
    stream_write::{
        counter::user_stream_sequence_key,
        key_layout::{item_row_prefix, stream_prefix},
    },
};

fn catalog_key(lookup: StreamCatalogLookup<'_>) -> Vec<u8> {
    match lookup {
        StreamCatalogLookup::Name(name) => [STREAM_CATALOG_PREFIX, name.as_bytes()].concat(),
        StreamCatalogLookup::Id(id) => [STREAM_ID_PREFIX, id.as_ref()].concat(),
    }
}

pub(crate) async fn read_stream_record<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    lookup: StreamCatalogLookup<'_>,
) -> StorageResult<Option<Stream>> {
    let Some(bytes) = native.get(&catalog_key(lookup), protection).await? else {
        return Ok(None);
    };
    let stream = storage_serde::from_bytes(&bytes)?;
    if !lookup.matches(&stream) {
        return Err(StorageError::internal("KV stream catalog identity differs"));
    }
    Ok(Some(stream))
}

pub(crate) async fn insert_stream_record<A: KvAttempt>(
    native: &mut A,
    stream: &Stream,
) -> StorageResult<()> {
    let id = &stream.internal_id;
    let value = storage_serde::to_bytes(stream)?;
    let mut changes = vec![
        KvMutation::PutUnchunked {
            key: catalog_key(StreamCatalogLookup::Name(stream.name.as_str())),
            value: value.clone(),
        },
        KvMutation::PutUnchunked {
            key: catalog_key(StreamCatalogLookup::Id(id)),
            value,
        },
    ];
    // FoundationDB assigns the item ID at commit. Only RocksDB counts appends.
    if matches!(native.backend_engine(), NativeEngine::RocksDb) {
        changes.push(KvMutation::PutUnchunked {
            key: user_stream_sequence_key(id)?,
            value: 1u64.to_be_bytes().to_vec(),
        });
    }
    native.stage(changes)
}

pub(crate) async fn delete_stream_record<A: KvAttempt>(
    native: &mut A,
    stream: &Stream,
) -> StorageResult<()> {
    let id = &stream.internal_id;
    let mut changes = vec![
        KvMutation::DeleteUnchunked {
            key: catalog_key(StreamCatalogLookup::Name(stream.name.as_str())),
        },
        KvMutation::DeleteUnchunked {
            key: catalog_key(StreamCatalogLookup::Id(id)),
        },
        KvMutation::clear_prefix(cursor_stream_prefix(id)?)?,
    ];
    if matches!(native.backend_engine(), NativeEngine::RocksDb) {
        changes.push(KvMutation::DeleteUnchunked {
            key: user_stream_sequence_key(id)?,
        });
    }
    if stream.ttl_seconds.is_some() {
        changes.push(KvMutation::clear_prefix(stream_prefix(
            STREAM_EXPIRY_PREFIX,
            id,
        )?)?);
    }
    let (rows, routing_bytes) = match stream.partitioning_mode {
        StreamPartitioningMode::Single => (item_row_prefix(id)?, 0),
        StreamPartitioningMode::KeyOrdered => {
            changes.push(KvMutation::clear_prefix(stream_prefix(
                STREAM_ORDER_PREFIX,
                id,
            )?)?);
            (stream_prefix(STREAM_PAYLOAD_PREFIX, id)?, 1)
        }
    };
    let key_len = rows.len() + routing_bytes + StreamItemId::MAX.as_bytes().len();
    let chunks = crate::table_key_layout::chunk_prefix(&rows, key_len)?;
    changes.push(KvMutation::clear_prefix(chunks)?);
    changes.push(KvMutation::clear_prefix(rows)?);
    native.stage(changes)
}
