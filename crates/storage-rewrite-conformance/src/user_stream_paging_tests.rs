//! Public append receipts, payloads and continuation on every backend.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use storage_observability_test_support::observation::observe;
use storage_types::UserStreamName;
use stream_provider::{ReadDirection, StreamDataType, StreamPartitioningMode};

use super::test_support::TestStore;

#[tokio::test]
async fn given_user_stream_when_three_items_are_appended_then_pages_preserve_receipts_and_data() {
    assert_stream_pages(
        StreamPartitioningMode::Single,
        &[],
        &[b"first".to_vec(), b"second".to_vec(), b"third".to_vec()],
        &[1, 2, 7, 100],
    )
    .await;
}

#[tokio::test]
async fn given_balanced_key_ordered_stream_when_paged_then_both_directions_preserve_all_rows() {
    let keys = find_partition_keys();
    let rows = (0..48)
        .map(|index| format!("row {index}").into_bytes())
        .collect::<Vec<_>>();
    assert_stream_pages(
        StreamPartitioningMode::KeyOrdered,
        &keys,
        &rows,
        &[1, 2, 7, 100],
    )
    .await;
}

#[tokio::test]
async fn given_skewed_key_ordered_stream_when_paged_then_each_row_appears_once() {
    let rows = (0..25)
        .map(|index| format!("row {index}").into_bytes())
        .collect::<Vec<_>>();
    assert_stream_pages(
        StreamPartitioningMode::KeyOrdered,
        &[String::from("hot")],
        &rows,
        &[1, 2, 7, 100],
    )
    .await;
}

#[tokio::test]
async fn given_mixed_size_key_ordered_stream_when_paged_then_each_row_appears_once() {
    // Eighteen maximum bodies cross the sixteen-body hydration allowance.
    // Inline rows between them also exercise resuming a mixed page.
    let keys = find_partition_keys();
    let sizes = [
        20,
        stream_provider::MAX_STREAM_ITEM_DATA_BYTES,
        256,
        stream_provider::MAX_STREAM_ITEM_DATA_BYTES,
    ];
    let rows = sizes
        .into_iter()
        .cycle()
        .take(36)
        .enumerate()
        .map(|(index, len)| vec![b'a' + index as u8; len])
        .collect::<Vec<_>>();
    // Write the large bodies once and read each direction with one large
    // requested limit, so the storage byte allowance determines the pages.
    assert_stream_pages(StreamPartitioningMode::KeyOrdered, &keys, &rows, &[100]).await;
}

fn find_partition_keys() -> Vec<String> {
    (0..16).map(|i| format!("partition key {i}")).collect()
}

async fn assert_stream_pages(
    mode: StreamPartitioningMode,
    keys: &[String],
    rows: &[Vec<u8>],
    limits: &[u32],
) {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let name = UserStreamName::new(&format!("stream_{}", uuid::Uuid::new_v4().simple()));
        let created = observe(
            store
                .stream_operations
                .create_stream(name.clone(), None, mode),
        )
        .await;
        created.assert_no_warning_or_error();
        let stream = created.result.unwrap();
        if matches!(
            TestStore::selected_backend().as_str(),
            "rocksdb" | "foundationdb"
        ) {
            let metadata = store
                .stream_operations
                .get_stream(name.clone())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(metadata.partitioning_mode, mode);
        }
        let mut receipts = Vec::new();
        for (index, data) in rows.iter().enumerate() {
            let partition_key = match mode {
                StreamPartitioningMode::Single => None,
                StreamPartitioningMode::KeyOrdered => Some(keys[index % keys.len()].as_str()),
            };
            let appended = observe(store.stream_operations.append_item(
                name.clone(),
                data.clone(),
                partition_key,
            ))
            .await;
            appended.assert_no_warning_or_error();
            receipts.push(appended.result.unwrap());
        }
        assert!(receipts.windows(2).all(|pair| pair[0] < pair[1]));
        store
            .wait_until_user_item_is_readable(*receipts.last().unwrap())
            .await;

        for direction in [ReadDirection::Forward, ReadDirection::Backward] {
            for &limit in limits {
                let mut start = None;
                let mut seen = 0;
                while seen < rows.len() {
                    let page = observe(match direction {
                        ReadDirection::Forward => store.stream_operations.read_forward(
                            stream.clone().into(),
                            start,
                            limit,
                        ),
                        ReadDirection::Backward => store.stream_operations.read_backward(
                            stream.clone().into(),
                            start,
                            limit,
                        ),
                    })
                    .await;
                    page.assert_no_warning_or_error();
                    let page = page.result.unwrap();
                    assert!(!page.items.is_empty(), "page stopped after {seen} rows");
                    assert!(page.items.len() <= limit as usize);
                    assert!(
                        page.items.iter().map(|item| item.data.len()).sum::<usize>()
                            <= 16 * stream_provider::MAX_STREAM_ITEM_DATA_BYTES
                    );
                    for item in &page.items {
                        let index = match direction {
                            ReadDirection::Forward => seen,
                            ReadDirection::Backward => rows.len() - 1 - seen,
                        };
                        assert_eq!(item.id, receipts[index]);
                        assert_eq!(item.data, rows[index]);
                        assert_eq!(item.data_type, StreamDataType::Text);
                        seen += 1;
                    }
                    assert_eq!(
                        page.last_evaluated_key,
                        page.items.last().map(|item| item.id)
                    );
                    assert_eq!(page.has_more, seen < rows.len());
                    start = page.last_evaluated_key;
                }
                let exhausted = observe(match direction {
                    ReadDirection::Forward => {
                        store
                            .stream_operations
                            .read_forward(stream.clone().into(), start, limit)
                    }
                    ReadDirection::Backward => {
                        store
                            .stream_operations
                            .read_backward(stream.clone().into(), start, limit)
                    }
                })
                .await;
                exhausted.assert_no_warning_or_error();
                let exhausted = exhausted.result.unwrap();
                assert!(exhausted.items.is_empty());
                assert!(!exhausted.has_more);
                assert_eq!(exhausted.last_evaluated_key, None);
            }
        }
        let cursor = stream_provider::CursorName::new("pages");
        store
            .stream_operations
            .create_cursor(
                stream.clone().into(),
                cursor.clone(),
                stream_provider::CursorPosition::Head,
            )
            .await
            .unwrap();
        let mut seen = 0;
        while seen < rows.len() {
            let page = observe(store.stream_operations.read_from_cursor(
                stream.clone().into(),
                cursor.clone(),
                100,
            ))
            .await;
            page.assert_no_warning_or_error();
            let page = page.result.unwrap();
            assert!(!page.items.is_empty(), "cursor stopped after {seen} rows");
            assert!(
                page.items.iter().map(|item| item.data.len()).sum::<usize>()
                    <= 16 * stream_provider::MAX_STREAM_ITEM_DATA_BYTES
            );
            for item in &page.items {
                assert_eq!(item.id, receipts[seen]);
                assert_eq!(item.data, rows[seen]);
                assert_eq!(item.data_type, StreamDataType::Text);
                seen += 1;
            }
            assert_eq!(page.cursor_position, receipts[seen - 1]);
            assert_eq!(page.has_more, seen < rows.len());
        }
        let exhausted = store
            .stream_operations
            .read_from_cursor(stream.clone().into(), cursor.clone(), 100)
            .await
            .unwrap();
        assert!(exhausted.items.is_empty());
        assert!(!exhausted.has_more);
        assert_eq!(exhausted.cursor_position, *receipts.last().unwrap());
        let saved = store
            .stream_operations
            .get_cursor(stream.into(), cursor)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.position, *receipts.last().unwrap());
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn expiry_preserves_other_streams_and_cursors_at_the_boundary() {
    use stream_provider::{
        CursorName, CursorPosition, UserStreamCleanupPage, UserStreamCleanupRequest,
    };

    let store = TestStore::new().await;
    let streams = &store.stream_operations;
    let outcome = AssertUnwindSafe(async {
        let mut records = Vec::new();
        for (label, mode, ttl) in [
            ("keep", StreamPartitioningMode::Single, None),
            ("later", StreamPartitioningMode::KeyOrdered, Some(3600)),
            ("first", StreamPartitioningMode::Single, Some(60)),
            ("keyed", StreamPartitioningMode::KeyOrdered, Some(60)),
        ] {
            let name = UserStreamName::new(&format!("expiry_{label}"));
            let id = streams
                .create_stream(name.clone(), ttl.map(Into::into), mode)
                .await
                .unwrap();
            let first = streams
                .append_item(name.clone(), b"one".to_vec(), Some("key"))
                .await
                .unwrap();
            store.wait_until_user_item_is_readable(first).await;
            let created = streams
                .read_forward(id.clone().into(), None, 1)
                .await
                .unwrap()
                .items[0]
                .created_at;
            records.push((name, id, created));
        }
        let cursor = CursorName::new("saved");
        streams
            .create_cursor(
                records[3].1.clone().into(),
                cursor.clone(),
                CursorPosition::Tail,
            )
            .await
            .unwrap();
        let due = records[3].2 + 60_000;
        for now in [due - 1, due, due] {
            let mut after = None;
            let mut pages = 0;
            loop {
                pages += 1;
                assert!(pages <= records.len() + 1);
                match streams
                    .cleanup_user_streams(UserStreamCleanupRequest { now, after })
                    .await
                    .unwrap()
                {
                    UserStreamCleanupPage::Complete => break,
                    UserStreamCleanupPage::Continue(next) => after = next,
                }
            }
            for (i, (_, stream, created)) in records.iter().enumerate() {
                let page = streams
                    .read_forward(stream.clone().into(), None, 1)
                    .await
                    .unwrap();
                assert_eq!(
                    page.items.is_empty(),
                    i >= 2 && now >= *created + 60_000,
                    "stream {i}"
                );
            }
        }
        let (name, id, _) = records.pop().unwrap();
        let next = streams
            .append_item(name, b"after".to_vec(), Some("key"))
            .await
            .unwrap();
        store.wait_until_user_item_is_readable(next).await;
        let page = streams
            .read_from_cursor(id.into(), cursor, 2)
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].id, next);
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}
