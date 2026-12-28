//! Name and internal ID resolve the same immutable stream in one lookup.
//! Deleting a stream removes both addresses and invalidates its cursors.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use storage_types::{StreamItemId, UserStreamName};
use stream_provider::{
    CursorName, CursorPosition, StreamAddress, StreamEnum, StreamPartitioningMode,
};

use super::{native_census_test_support::NativeCensus, test_support::TestStore};

#[tokio::test]
async fn given_user_stream_when_addressed_by_name_then_one_attempt_resolves_the_catalog() {
    let census = NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let outcome = AssertUnwindSafe(async {
        let name = UserStreamName::new(&format!("census_{}", uuid::Uuid::new_v4().simple()));
        let stream = store
            .stream_operations
            .create_stream(name.clone(), None, StreamPartitioningMode::Single)
            .await
            .unwrap();
        let mut receipts = Vec::new();
        for data in [b"one".as_slice(), b"two", b"three", b"four"] {
            receipts.push(
                store
                    .stream_operations
                    .append_item(name.clone(), data.to_vec(), None)
                    .await
                    .unwrap(),
            );
        }
        store
            .wait_until_user_item_is_readable(*receipts.last().unwrap())
            .await;
        for cursor in ["by_id", "by_name"] {
            store
                .stream_operations
                .create_cursor(
                    stream.clone().into(),
                    CursorName::new(cursor),
                    CursorPosition::Head,
                )
                .await
                .unwrap();
        }

        // Page read: read-only attempt.
        census.reset();
        let by_id = store
            .stream_operations
            .read_forward(stream.clone().into(), None, 2)
            .await
            .unwrap();
        let id_read = census.snapshot();
        census.reset();
        let by_name = store
            .stream_operations
            .read_forward(StreamAddress::from(name.clone()), None, 2)
            .await
            .unwrap();
        let name_read = census.snapshot();
        let ids = |page: &stream_provider::StreamPage| {
            page.items.iter().map(|item| item.id).collect::<Vec<_>>()
        };
        assert_eq!(ids(&by_name), ids(&by_id));
        assert_eq!(ids(&by_name), receipts[..2].to_vec());
        assert_eq!(
            (id_read.begins, name_read.begins),
            (1, 1),
            "{id_read} / {name_read}"
        );

        // Cursor page read: the attempt commits the cursor advance.
        census.reset();
        let id_page = store
            .stream_operations
            .read_from_cursor(stream.clone().into(), CursorName::new("by_id"), 1)
            .await
            .unwrap();
        let id_cursor = census.snapshot();
        census.reset();
        let name_page = store
            .stream_operations
            .read_from_cursor(name.clone().into(), CursorName::new("by_name"), 1)
            .await
            .unwrap();
        let name_cursor = census.snapshot();
        assert_eq!(id_page.items[0].id, receipts[0]);
        assert_eq!(name_page.items[0].id, receipts[0]);
        assert_eq!(
            (id_cursor.begins, name_cursor.begins),
            (1, 1),
            "{id_cursor} / {name_cursor}"
        );
        assert_eq!(
            (id_cursor.commits, name_cursor.commits),
            (1, 1),
            "{id_cursor} / {name_cursor}"
        );

        for (by_name, by_id) in [(name_read, id_read), (name_cursor, id_cursor)] {
            assert_eq!(by_name.keys, by_id.keys, "{by_name} / {by_id}");
            assert_eq!(by_name.waves, by_id.waves, "{by_name} / {by_id}");
            assert_eq!(by_name.statements, by_id.statements, "{by_name} / {by_id}");
            assert_eq!(by_name.conflicts.read_keys, by_id.conflicts.read_keys);
        }

        let streams = &store.stream_operations;
        streams.delete_stream(name.clone()).await.unwrap();
        assert!(streams.get_stream(name.clone()).await.unwrap().is_none());
        let replacement = streams
            .create_stream(name.clone(), None, StreamPartitioningMode::Single)
            .await
            .unwrap();
        assert_ne!(stream, replacement);
        let error = streams
            .read_forward(stream.into(), None, 1)
            .await
            .unwrap_err();
        assert!(matches!(
            error.base_error(),
            Some(StreamEnum::ResourceNotFound { .. })
        ));
        assert!(
            streams
                .read_forward(name.into(), None, 1)
                .await
                .unwrap()
                .items
                .is_empty()
        );
        assert!(
            streams
                .get_cursor(replacement.into(), CursorName::new("by_id"))
                .await
                .unwrap()
                .is_none()
        );

        // A missing name: one attempt, stream not found by the user name.
        census.reset();
        let missing = format!("census_missing_{}", uuid::Uuid::new_v4().simple());
        let error = store
            .stream_operations
            .read_forward(UserStreamName::new(&missing).into(), None, 2)
            .await
            .unwrap_err();
        assert_eq!(census.snapshot().begins, 1);
        match error.base_error() {
            Some(StreamEnum::ResourceNotFound {
                resource_type,
                resource_id,
            }) => {
                assert_eq!(*resource_type, "stream");
                assert_eq!(resource_id, &missing);
            }
            other => panic!("expected stream not found, got {other:?}"),
        }
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn cursors_require_a_visible_target_without_reading_its_payload() {
    let census = NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let outcome = AssertUnwindSafe(async {
        let streams = &store.stream_operations;
        let data = vec![42; 1024 * 1024];
        for (mode, key) in [
            (StreamPartitioningMode::Single, None),
            (StreamPartitioningMode::KeyOrdered, Some("tenant")),
        ] {
            let name = UserStreamName::new(&format!("cursor_{}", uuid::Uuid::new_v4().simple()));
            let stream = streams.create_stream(name.clone(), None, mode).await.unwrap();
            let address = || StreamAddress::from(stream.clone());
            let reader = CursorName::new("reader");
            streams.create_cursor(address(), reader.clone(), CursorPosition::Tail).await.unwrap();
            let empty = streams.get_cursor(address(), reader.clone()).await.unwrap().unwrap();
            assert_eq!(empty.position, StreamItemId::default());

            let target = streams.append_item(name.clone(), data.clone(), key).await.unwrap();
            store.wait_until_user_item_is_readable(target).await;
            census.reset();
            let tail = CursorName::new("tail");
            streams.create_cursor(address(), tail.clone(), CursorPosition::Tail).await.unwrap();
            for _ in 0..2 {
                streams.advance_cursor(address(), reader.clone(), target).await.unwrap();
            }
            for (id, expected) in [
                (StreamItemId::MAX, "target item not found in stream"),
                (empty.position, "cursor position cannot move backward"),
            ] {
                let error = streams.advance_cursor(address(), reader.clone(), id).await.unwrap_err();
                assert!(matches!(error.into_storage_enum(), storage_types::StorageEnum::Validation { message, .. } if message == expected));
            }
            for cursor in [reader, tail] {
                let saved = streams.get_cursor(address(), cursor).await.unwrap().unwrap();
                assert_eq!(saved.position, target);
            }
            if matches!(TestStore::selected_backend().as_str(), "foundationdb" | "rocksdb") {
                assert_eq!(census.chunk_key_reads(), 0);
                assert!(census.returned_data().1 < 64 * 1024);
            }
            streams.delete_stream(name).await.unwrap();
        }
    }).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}
