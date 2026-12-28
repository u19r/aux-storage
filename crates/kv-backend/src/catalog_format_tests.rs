use serde::{Deserialize, Serialize};
use storage_types::{IndexName, storage_serde};

use super::catalog::{KvIndexIdentity, KvIndexKind};

/// The index identity accepted by binaries before multi-attribute keys.
#[derive(Deserialize, Serialize)]
enum PreviousIndexKind {
    UserGsi,
    HiddenTtl,
}

#[derive(Deserialize, Serialize)]
struct PreviousIndexIdentity {
    index_id: u16,
    index_name: IndexName,
    index_kind: PreviousIndexKind,
}

#[test]
fn given_scalar_catalog_identity_when_current_and_previous_readers_exchange_it_then_bytes_are_unchanged()
 {
    let identity = KvIndexIdentity {
        index_id: 7,
        index_name: IndexName::new("by-scalar"),
        index_kind: KvIndexKind::UserGsi,
    };
    let bytes = storage_serde::to_bytes(&identity).unwrap();
    let previous: PreviousIndexIdentity = storage_serde::from_bytes(&bytes).unwrap();
    assert!(matches!(previous.index_kind, PreviousIndexKind::UserGsi));
    assert_eq!(storage_serde::to_bytes(&previous).unwrap(), bytes);
    let current: KvIndexIdentity =
        storage_serde::from_bytes(&storage_serde::to_bytes(&previous).unwrap()).unwrap();
    assert!(current.index_kind == KvIndexKind::UserGsi);
    assert_eq!(current.index_id, identity.index_id);
    assert_eq!(current.index_name, identity.index_name);
}

#[test]
fn given_tuple_catalog_identity_when_previous_reader_loads_it_then_scalar_key_codec_cannot_run() {
    let identity = KvIndexIdentity {
        index_id: 8,
        index_name: IndexName::new("by-tuple"),
        index_kind: KvIndexKind::MultiAttributeGsi,
    };
    let bytes = storage_serde::to_bytes(&identity).unwrap();
    assert!(storage_serde::from_bytes::<PreviousIndexIdentity>(&bytes).is_err());
    let current: KvIndexIdentity = storage_serde::from_bytes(&bytes).unwrap();
    assert!(current.index_kind == KvIndexKind::MultiAttributeGsi);
    assert!(current.index_kind.is_user_gsi());
}

#[test]
fn given_previous_table_identity_when_loaded_then_public_identity_is_preserved() {
    let previous = serde_json::json!({
        "table_id": 7, "revision": 1, "table_name": "previous-table", "indexes": [],
        "index_id_high_water": 0, "deleted": false, "external_cleanup_required": false
    });
    let bytes = storage_serde::to_bytes(&previous).unwrap();
    let identity: super::catalog::KvTableIdentity = storage_serde::from_bytes(&bytes).unwrap();
    assert_eq!(
        identity.history_id(),
        storage_types::TableHistoryId::from(7_u32)
    );
    let encoded = storage_serde::to_bytes(&identity).unwrap();
    let reopened: super::catalog::KvTableIdentity = storage_serde::from_bytes(&encoded).unwrap();
    assert_eq!(reopened.history_id(), identity.history_id());
}

#[test]
fn given_stream_catalog_values_when_read_then_previous_and_full_table_ids_survive() {
    use super::catalog::{decode_stream_identity, encode_stream_identity};
    let table: storage_types::StoredTableInfo = serde_json::from_value(serde_json::json!({
        "table_name": "catalog-test", "key_schema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "attribute_definitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "table_status": "ACTIVE", "created_at": 123, "max_indexers": 20,
        "table_size_bytes": 0, "item_count": 0
    }))
    .expect("stored table fixture");
    let mut table = table;
    table.stream_enabled_at = Some(storage_types::TimestampMillis::from_timestamp(1234));
    let mut bytes = [9; 16];
    bytes[12..].copy_from_slice(&7_u32.to_be_bytes());
    let history = storage_types::TableHistoryId::from(bytes);
    let encoded = encode_stream_identity(history, &table).unwrap();
    let decoded = decode_stream_identity(&encoded).unwrap();
    assert_eq!(decoded.history_id, history);
    assert_eq!(decoded.enabled_at, table.stream_enabled_at.unwrap());
    let previous = [&7_u32.to_be_bytes()[..], &1234_i64.to_be_bytes()[..]].concat();
    assert_eq!(
        decode_stream_identity(&previous).unwrap().history_id,
        storage_types::TableHistoryId::from(7_u32)
    );
}

#[test]
fn given_same_physical_table_number_when_history_prefix_differs_then_catalog_is_absent() {
    let mut identity: super::catalog::KvTableIdentity = serde_json::from_value(serde_json::json!({
        "table_id": 7, "identity_prefix": [9,9,9,9,9,9,9,9,9,9,9,9], "revision": 1,
        "table_name": "catalog-test", "indexes": [], "index_id_high_water": 0,
        "deleted": false, "external_cleanup_required": false
    }))
    .unwrap();
    let bytes = super::catalog::encode_table_history_state(&identity).unwrap();
    assert!(matches!(
        super::catalog::decode_table_history_state(&bytes, identity.history_id()).unwrap(),
        Some(storage_types::TableHistoryState::Active(_))
    ));
    assert!(
        super::catalog::decode_table_history_state(
            &bytes,
            storage_types::TableHistoryId::from(7_u32)
        )
        .unwrap()
        .is_none()
    );
    identity.deleted = true;
    let deleted = super::catalog::encode_table_history_state(&identity).unwrap();
    assert_eq!(
        super::catalog::decode_table_history_state(&deleted, identity.history_id()).unwrap(),
        Some(storage_types::TableHistoryState::Deleting)
    );
    for mut malformed in [vec![], deleted[..16].to_vec(), deleted.clone()] {
        if malformed.len() > 16 {
            malformed[16] = 2;
        }
        assert!(
            super::catalog::decode_table_history_state(&malformed, identity.history_id()).is_err()
        );
    }
    identity.table_name = storage_types::TableName::new(
        &"a".repeat(storage_types::SYSTEM_STREAM_SOURCE_TABLE_NAME_MAX_BYTES),
    );
    let maximum = super::catalog::encode_table_history_state(&identity).unwrap();
    assert_eq!(maximum.len(), super::catalog::TABLE_HISTORY_STATE_MAX_BYTES);
    identity.table_name = storage_types::TableName::new(
        &"a".repeat(storage_types::SYSTEM_STREAM_SOURCE_TABLE_NAME_MAX_BYTES + 1),
    );
    assert!(super::catalog::encode_table_history_state(&identity).is_err());
}
