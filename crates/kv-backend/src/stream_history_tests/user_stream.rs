pub(crate) async fn check_user_stream_deletion(backend: impl crate::KvBackend + 'static) {
    use storage_types::{
        AttemptDeadlineSource, AttemptMode, AttemptPlan, DeadlineClass, InitialStreamLineages,
        ReadProtection, UserStreamName,
    };
    use stream_provider::{
        CursorName, CursorPosition, StreamOperations, StreamPartitioningMode, StreamPort,
    };

    use crate::KvAttempt as _;

    let local = backend.topology() == crate::KvTopology::Local;
    let store = crate::KvStore::initialize_format(backend, InitialStreamLineages::ONE)
        .await
        .unwrap();
    let keys = || {
        StreamPort::with_attempt(
            &store,
            AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::PointRead)
                .start(store.attempt_deadlines()),
            |port| {
                Box::pin(async move {
                    let range = crate::KvRange::forward(
                        vec![0],
                        vec![255],
                        512.try_into().unwrap(),
                        crate::constants::STREAM_READ_BYTES,
                    );
                    let page = port
                        .attempt
                        .native_scan(range, ReadProtection::Snapshot)
                        .await?;
                    assert!(!page.more);
                    Ok(page
                        .entries
                        .into_iter()
                        .map(|entry| entry.key)
                        .collect::<Vec<_>>())
                })
            },
        )
    };
    let peer = UserStreamName::new("orders2");
    store
        .create_stream(peer.clone(), None, StreamPartitioningMode::Single)
        .await
        .unwrap();
    store
        .append_item(peer, b"keep".to_vec(), None)
        .await
        .unwrap();
    let baseline = keys().await.unwrap();
    let name = UserStreamName::new("orders");
    for mode in [
        StreamPartitioningMode::Single,
        StreamPartitioningMode::KeyOrdered,
    ] {
        let id = store
            .create_stream(name.clone(), Some(60.into()), mode)
            .await
            .unwrap();
        let metadata = keys().await.unwrap();
        let key = (mode == StreamPartitioningMode::KeyOrdered).then_some("zone");
        for bytes in [8, 260_000] {
            store
                .append_item(name.clone(), vec![7; bytes], key)
                .await
                .unwrap();
        }
        if local && key.is_none() {
            // Cross a complete RocksDB range deletion batch.
            for _ in 0..256 {
                store
                    .append_item(name.clone(), b"event".to_vec(), None)
                    .await
                    .unwrap();
            }
        }
        // Include both inline and chunked payloads. Cleanup must return
        // the physical store to its pre-append keys, including on a retry.
        for _ in 0..=2 {
            let result = store
                .cleanup_user_streams(stream_provider::UserStreamCleanupRequest {
                    now: storage_types::TimestampMillis::now() + 600_000,
                    after: None,
                })
                .await
                .unwrap();
            if matches!(result, stream_provider::UserStreamCleanupPage::Complete) {
                break;
            }
        }
        assert_eq!(keys().await.unwrap(), metadata);
        store
            .append_item(name.clone(), vec![8; 260_000], key)
            .await
            .unwrap();
        store
            .create_cursor(id.into(), CursorName::new("reader"), CursorPosition::Head)
            .await
            .unwrap();
        store.delete_stream(name.clone()).await.unwrap();
        let remaining = keys().await.unwrap();
        assert_eq!(remaining.len(), baseline.len(), "{mode:?}");
        assert_eq!(remaining, baseline);
    }
}
