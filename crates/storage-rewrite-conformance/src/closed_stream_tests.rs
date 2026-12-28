//! Closed public stream identities survive table and view reuse.
use serde_json::json;
use storage_types::{
    DeleteTableRequest, DescribeStreamRequest, GetRecordsRequest, ListStreamsRequest,
    UpdateTableRequest,
};

use super::{
    dynamodb_stream_history_tests::{
        create_stream_table, find_populated_shard, iterator, put_value,
    },
    test_support::TestStore,
};

async fn description(store: &TestStore, arn: &str) -> storage_types::StreamDescription {
    store
        .operations
        .describe_stream(DescribeStreamRequest {
            stream_arn: arn.into(),
            exclusive_start_shard_id: None,
            limit: None,
            shard_filter: None,
        })
        .await
        .unwrap()
        .stream_description
}
async fn disable(store: &TestStore, table: &storage_types::TableName) {
    let disabled = store.operations.update_table(UpdateTableRequest::try_from(json!({"TableName": table.as_ref(), "StreamSpecification": {"StreamEnabled": false}})).unwrap()).await.unwrap().table_description;
    assert!(disabled.latest_stream_arn.is_none());
    assert!(disabled.latest_stream_label.is_none());
    let wire = serde_json::to_value(disabled).unwrap();
    assert!(wire.get("LatestStreamArn").is_none());
    assert!(wire.get("LatestStreamLabel").is_none());
}
async fn records(store: &TestStore, arn: &str, shard: &str) -> storage_types::GetRecordsResponse {
    let start = iterator(store, arn, shard, "TRIM_HORIZON", None).await;
    store
        .operations
        .get_records(GetRecordsRequest {
            shard_iterator: start,
            limit: None,
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn closed_stream_disable_enable_preserves_view_and_sealed_generation_after_restart() {
    let store = TestStore::new_durable().await;
    let (table, old) = create_stream_table(&store, "NEW_IMAGE").await;
    // AWS behavioral/dynamodbstreams/
    // check_list_streams_unfiltered_includes_new_table_stream.py
    let mut after = None;
    loop {
        let page = store
            .operations
            .list_streams(ListStreamsRequest {
                table_name: None,
                limit: Some(100),
                exclusive_start_stream_arn: after,
            })
            .await
            .unwrap();
        if let Some(entry) = page.streams.iter().find(|entry| entry.stream_arn == old) {
            assert_eq!(entry.table_name, table);
            assert_eq!(entry.stream_label, old.rsplit('/').next().unwrap());
            break;
        }
        after = Some(
            page.last_evaluated_stream_arn
                .expect("new stream missing from listing"),
        );
    }
    put_value(&store, &table, "old", "before").await;
    store.wait_until_changes_are_readable().await;
    let shard = find_populated_shard(&store, &old).await;
    disable(&store, &table).await;
    // AWS behavioral/dynamodbstreams/
    // check_disable_closes_shards_and_reenable_mints_new_stream.py
    let described = store
        .operations
        .describe_table(storage_types::DescribeTableRequest {
            table_name: table.clone(),
        })
        .await
        .unwrap()
        .table;
    assert!(described.stream_specification.is_none());
    assert_eq!(described.latest_stream_arn.as_deref(), Some(old.as_str()));
    assert_eq!(
        described.latest_stream_label.as_deref(),
        old.rsplit('/').next()
    );
    let closed = description(&store, &old).await;
    assert_eq!(closed.stream_status, "DISABLED");
    assert!(
        closed
            .shards
            .iter()
            .all(|shard| shard.sequence_number_range.ending_sequence_number.is_some())
    );
    let new = store.operations.update_table(UpdateTableRequest::try_from(json!({"TableName":table.as_ref(),"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}})).unwrap()).await.unwrap().table_description.latest_stream_arn.unwrap();
    let due_before = store.now() + 72 * 60 * 60 * 1_000;
    let marker = store
        .maintenance
        .list_due_stream_trim_markers(due_before, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|marker| marker.scope.table_name == table)
        .max_by_key(|marker| marker.policy_version)
        .unwrap();
    let wave = storage_provider::maintenance::StreamRetentionWave::try_new(
        vec![marker],
        due_before,
        store.now(),
        storage_provider::StreamTrimPageLimit::try_from(100_usize).unwrap(),
    )
    .unwrap();
    let (trim, old_page) = tokio::join!(
        store.maintenance.trim_stream_marker_wave(wave),
        records(&store, &old, &shard)
    );
    assert_eq!(
        trim.unwrap().rows_deleted,
        0,
        "closed generation holds the retired prefix"
    );
    assert_eq!(old_page.records.len(), 1);
    put_value(&store, &table, "new", "after").await;
    store.wait_until_changes_are_readable().await;
    let store = store.reopen().await;
    let old_page = records(&store, &old, &shard).await;
    assert_eq!(old_page.records.len(), 1);
    assert_eq!(
        serde_json::to_value(&old_page.records[0]).unwrap()["dynamodb"]["NewImage"]["value"]["S"],
        "before"
    );
    assert!(old_page.next_shard_iterator.is_none());
    let new_shard = find_populated_shard(&store, &new).await;
    let new_page = records(&store, &new, &new_shard).await;
    assert_eq!(new_page.records.len(), 1);
    assert!(new_page.records[0].dynamodb.new_image.is_none());
    let first = store
        .operations
        .list_streams(ListStreamsRequest {
            table_name: Some(table.clone()),
            limit: Some(1),
            exclusive_start_stream_arn: None,
        })
        .await
        .unwrap();
    assert_eq!(first.streams.len(), 1);
    let second = store
        .operations
        .list_streams(ListStreamsRequest {
            table_name: Some(table),
            limit: Some(1),
            exclusive_start_stream_arn: first.last_evaluated_stream_arn,
        })
        .await
        .unwrap();
    assert_eq!(second.streams.len(), 1);
    assert_ne!(first.streams[0].stream_arn, second.streams[0].stream_arn);
    assert!(second.last_evaluated_stream_arn.is_none());
    store.finish().await;
}

#[tokio::test]
async fn closed_stream_delete_recreate_holds_old_data_until_descriptor_and_record_expiry() {
    let store = TestStore::new_durable().await;
    let (table, old) = create_stream_table(&store, "NEW_IMAGE").await;
    put_value(&store, &table, "old", "retained").await;
    store.wait_until_changes_are_readable().await;
    let shard = find_populated_shard(&store, &old).await;
    let closed_at = store.now();
    let old_iterator = iterator(&store, &old, &shard, "TRIM_HORIZON", None).await;
    store
        .operations
        .delete_table(DeleteTableRequest {
            table_name: table.clone(),
        })
        .await
        .unwrap();
    let peer = super::test_support::unique_table_name();
    store
        .operations
        .create_table(super::test_support::hash_table_request(peer.clone()))
        .await
        .unwrap();
    store
        .operations
        .delete_table(DeleteTableRequest { table_name: peer })
        .await
        .unwrap();
    let mut peer_progressed = false;
    for _ in 0..24 {
        peer_progressed |= store.maintenance.reclaim_table_page().await.unwrap()
            == storage_provider::TableReclaimStep::Advanced;
    }
    assert!(
        peer_progressed,
        "a held stream must not block another deleted incarnation"
    );
    let new = store.operations.create_table(storage_types::CreateTableRequest::try_from(json!({"TableName": table.as_ref(),"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"}})).unwrap()).await.unwrap().table_description.latest_stream_arn.unwrap();
    put_value(&store, &table, "new", "other").await;
    store.wait_until_changes_are_readable().await;
    let store = store.reopen().await;
    assert_eq!(records(&store, &old, &shard).await.records.len(), 1);
    assert_ne!(new, old);
    store.set_time(closed_at + 15 * 60 * 1_000);
    assert!(matches!(
        store
            .operations
            .get_records(GetRecordsRequest {
                shard_iterator: old_iterator,
                limit: None
            })
            .await
            .unwrap_err()
            .as_ref(),
        storage_types::StorageEnum::ExpiredIterator
    ));
    assert_eq!(records(&store, &old, &shard).await.records.len(), 1);
    store.set_time(closed_at + 24 * 60 * 60 * 1_000 - 1);
    assert_eq!(description(&store, &old).await.stream_status, "DISABLED");
    store.set_time(closed_at + 24 * 60 * 60 * 1_000);
    assert!(
        store
            .operations
            .describe_stream(DescribeStreamRequest {
                stream_arn: old.clone(),
                exclusive_start_shard_id: None,
                limit: None,
                shard_filter: None
            })
            .await
            .is_err()
    );
    for _ in 0..20 {
        store.maintenance.reclaim_table_page().await.unwrap();
    }
    assert_eq!(description(&store, &new).await.stream_status, "ENABLED");
    let listed = store
        .operations
        .list_streams(ListStreamsRequest {
            table_name: Some(table),
            limit: None,
            exclusive_start_stream_arn: None,
        })
        .await
        .unwrap();
    assert_eq!(listed.streams.len(), 1);
    assert_eq!(listed.streams[0].stream_arn, new);
    store.finish().await;
}

#[tokio::test]
async fn closed_stream_idle_expiry_removes_at_most_sixteen_descriptors_per_maintenance_page() {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let mut arns = Vec::new();
    for _ in 0..17 {
        let (table, arn) = create_stream_table(&store, "KEYS_ONLY").await;
        disable(&store, &table).await;
        arns.push(arn);
    }
    store.advance_time(std::time::Duration::from_secs(24 * 60 * 60));
    let before = store
        .operations
        .list_streams(ListStreamsRequest {
            table_name: None,
            limit: Some(1),
            exclusive_start_stream_arn: None,
        })
        .await
        .unwrap();
    assert!(before.streams.is_empty());
    assert!(
        before.last_evaluated_stream_arn.is_some(),
        "expired backlog uses a bounded continuation page"
    );
    census.reset();
    let started = std::time::Instant::now();
    let first = storage_observability_test_support::observation::observe(
        store.maintenance.reclaim_table_page(),
    )
    .await;
    eprintln!(
        "closed_stream_expiry_page: descriptors=16 elapsed_us={} native={} \
         returned_rows_bytes={:?}",
        started.elapsed().as_micros(),
        census.snapshot(),
        census.returned_data()
    );
    first.result.unwrap();
    let mut remaining = 0;
    for arn in &arns {
        if store
            .operations
            .list_streams(ListStreamsRequest {
                table_name: None,
                limit: Some(1),
                exclusive_start_stream_arn: Some(arn.clone()),
            })
            .await
            .is_ok()
        {
            remaining += 1;
        }
    }
    assert_eq!(remaining, 1);
    store.maintenance.reclaim_table_page().await.unwrap();
    for arn in arns {
        assert!(
            store
                .operations
                .list_streams(ListStreamsRequest {
                    table_name: None,
                    limit: Some(1),
                    exclusive_start_stream_arn: Some(arn)
                })
                .await
                .is_err()
        );
    }
    store.finish().await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an isolated PostgreSQL retention cost fixture"]
async fn closed_stream_retained_allocation_and_cleanup_follow_large_replaced_images()
-> anyhow::Result<()> {
    use std::time::Instant;

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let store = TestStore::new_postgres().await;
    let result=async {
        let (table,arn)=create_stream_table(&store,"NEW_AND_OLD_IMAGES").await;
        let (client,connection)=tokio_postgres::connect(&store.postgres_dsn(),tokio_postgres::NoTls).await?;
        let connection=tokio::spawn(connection);
        let id:String=client.query_one("SELECT id FROM tables WHERE table_name=$1",&[&table.as_ref()]).await?.get(0);
        let relation=format!("table_{}",id.replace('-',""));
        let mut state=0x3ca1_7f94_8adf_1372_u64;
        for _version in 0..2 {
            for index in 0..24 {
                let bytes:Vec<_>=(0..96*1024).map(|_| {
                    state^=state<<13; state^=state>>7; state^=state<<17; state as u8
                }).collect();
                let put=storage_types::PutItemRequest::try_from(json!({"TableName":table,"Item":{"pk":{"S":index.to_string()},"data":{"B":STANDARD.encode(bytes)}}})).map_err(anyhow::Error::msg)?;
                store.operations.put_item(put).await?;
            }
        }
        store.wait_until_changes_are_readable().await;
        store.operations.delete_table(storage_types::DeleteTableRequest{table_name:table.clone()}).await?;
        let rows=super::table_history_retention_tests::read_standard(&store,&arn).await?;
        anyhow::ensure!(rows.len()==48);
        drop(rows);
        let usage = "SELECT COALESCE(pg_total_relation_size(to_regclass($1)),0),pg_total_relation_size('sys_stream_entries'),(SELECT COALESCE(SUM(octet_length(entry_blob)),0)::bigint FROM sys_stream_entries)";
        let before=client.query_one(usage,&[&relation]).await?;
        let item_allocation:i64=before.get(0);
        let history_allocation:i64=before.get(1);
        let history_payload:i64=before.get(2);
        anyhow::ensure!(item_allocation >= 24*96*1024 && history_payload>=48*96*1024);
        store.advance_time(std::time::Duration::from_secs(24*60*60));
        let started=Instant::now();
        let mut pages=0;
        for _ in 0..128 {
            pages+=1;
            if store.maintenance.reclaim_table_page().await? == storage_provider::TableReclaimStep::Complete {break;}
        }
        let elapsed=started.elapsed();
        let after=client.query_one(usage,&[&relation]).await?;
        let remaining_primary:i64=after.get(0);
        let remaining_history_alloc:i64=after.get(1);
        let remaining_history_bytes:i64=after.get(2);
        eprintln!("closed stream 24 keys, two 96 KiB versions: primary_allocated={item_allocation} history_allocated={history_allocation} history_payload={history_payload}; after: primary_allocated={remaining_primary} history_allocated={remaining_history_alloc} history_payload={remaining_history_bytes}; cleanup_pages={pages} elapsed_ms={}",elapsed.as_millis());
        anyhow::ensure!(remaining_primary==0 && remaining_history_bytes==0 && pages<128);
        drop(client);
        connection.await??;
        Ok::<(),anyhow::Error>(())
    }.await;
    store.finish().await;
    result
}

/// AWS behavioral/dynamodbstreams/
/// check_closed_shard_get_records_ends_with_a_null_next_shard_iterator.py
/// check_shard_record_order_matches_write_order.py and
/// check_get_records_limit_pages_one_shard_without_gaps_or_repeats.py
#[tokio::test]
async fn given_a_shard_with_six_writes_when_closed_then_limited_pages_replay_the_same_changes_and_end()
 {
    let store = TestStore::new().await;
    let (table, arn) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
    for value in 1..=6 {
        put_value(&store, &table, "same", &value.to_string()).await;
    }
    store.wait_until_changes_are_readable().await;
    let shard = find_populated_shard(&store, &arn).await;
    let mut open = records(&store, &arn, &shard).await;
    assert_eq!(open.records.len(), 6);
    let mut sequences = Vec::new();
    for (index, record) in open.records.iter().enumerate() {
        let wire = serde_json::to_value(record).unwrap();
        assert_eq!(
            wire["dynamodb"]["NewImage"]["value"]["S"],
            (index + 1).to_string()
        );
        assert_eq!(
            record.event_name,
            if index == 0 { "INSERT" } else { "MODIFY" }
        );
        assert!(
            !sequences
                .last()
                .is_some_and(|last| last >= &record.dynamodb.sequence_number)
        );
        sequences.push(record.dynamodb.sequence_number.clone());
    }
    // AWS behavioral/dynamodb/
    // check_stream_iterator_at_and_after_sequence_number_resume_exactly.py
    for (mode, index, first_expected) in [
        ("AT_SEQUENCE_NUMBER", 2, 2),
        ("AFTER_SEQUENCE_NUMBER", 2, 3),
        ("AT_SEQUENCE_NUMBER", 0, 0),
    ] {
        let token = iterator(&store, &arn, &shard, mode, Some(sequences[index].clone())).await;
        let page = store
            .operations
            .get_records(GetRecordsRequest {
                shard_iterator: token,
                limit: None,
            })
            .await
            .unwrap();
        let actual: Vec<_> = page
            .records
            .iter()
            .map(|record| record.dynamodb.sequence_number.clone())
            .collect();
        assert_eq!(actual, sequences[first_expected..]);
    }
    let end = store
        .operations
        .get_records(GetRecordsRequest {
            shard_iterator: open.next_shard_iterator.unwrap(),
            limit: None,
        })
        .await
        .unwrap();
    assert!(end.records.is_empty());
    assert!(end.next_shard_iterator.is_some());
    let tail = iterator(&store, &arn, &shard, "LATEST", None).await;
    let idle = store
        .operations
        .get_records(GetRecordsRequest {
            shard_iterator: tail,
            limit: None,
        })
        .await
        .unwrap();
    assert!(idle.records.is_empty());
    let key = json!({"pk":{"S":"same"}});
    store
        .operations
        .delete_item(
            storage_types::DeleteItemRequest::try_from(json!({
                "TableName":table.as_ref(), "Key":key,
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    store.wait_until_changes_are_readable().await;
    let removed = store
        .operations
        .get_records(GetRecordsRequest {
            shard_iterator: idle.next_shard_iterator.unwrap(),
            limit: None,
        })
        .await
        .unwrap();
    assert_eq!(removed.records.len(), 1);
    assert_eq!(removed.records[0].event_name, "REMOVE");
    assert!(removed.records[0].dynamodb.sequence_number > sequences[5]);
    let stored = store
        .operations
        .get_item(
            storage_types::GetItemRequest::try_from(json!({
                "TableName":table.as_ref(),"Key":key,"ConsistentRead":true,
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(stored.item.is_none());
    let open_tail = removed.next_shard_iterator.unwrap();
    sequences.push(removed.records[0].dynamodb.sequence_number.clone());
    open.records.extend(removed.records);
    disable(&store, &table).await;
    let end = store
        .operations
        .get_records(GetRecordsRequest {
            shard_iterator: open_tail,
            limit: None,
        })
        .await
        .unwrap();
    assert!(end.records.is_empty());
    assert!(
        serde_json::to_value(end)
            .unwrap()
            .get("NextShardIterator")
            .is_none()
    );
    let closed = description(&store, &arn)
        .await
        .shards
        .into_iter()
        .find(|entry| entry.shard_id == shard)
        .unwrap();
    assert!(
        closed.sequence_number_range.ending_sequence_number.unwrap() >= *sequences.last().unwrap()
    );
    let mut token = Some(iterator(&store, &arn, &shard, "TRIM_HORIZON", None).await);
    let mut replayed = Vec::new();
    let mut largest = 0;
    for _ in 0..8 {
        let Some(cursor) = token.take() else {
            break;
        };
        let page = store
            .operations
            .get_records(GetRecordsRequest {
                shard_iterator: cursor,
                limit: Some(2),
            })
            .await
            .unwrap();
        assert!(page.records.len() <= 2);
        largest = largest.max(page.records.len());
        replayed.extend(page.records);
        token = page.next_shard_iterator;
    }
    assert!(token.is_none());
    assert_eq!(largest, 2);
    assert_eq!(
        serde_json::to_value(replayed).unwrap(),
        serde_json::to_value(open.records).unwrap()
    );
    store.finish().await;
}

/// A page of an open stream reads its lineage start and retention state in one
/// wave and never reads the per-lane frontier that only Aux pages return.
#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
#[tokio::test]
#[cfg_attr(feature = "foundationdb", ignore = "requires native fixture")]
async fn open_stream_get_records_reads_no_frontier_and_joins_its_history_start() {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let (table, arn) = create_stream_table(&store, "NEW_IMAGE").await;
    put_value(&store, &table, "one", "first").await;
    put_value(&store, &table, "one", "second").await;
    store.wait_until_changes_are_readable().await;
    let shard = find_populated_shard(&store, &arn).await;
    let start = iterator(&store, &arn, &shard, "TRIM_HORIZON", None).await;
    let request = GetRecordsRequest {
        shard_iterator: start,
        limit: None,
    };
    store.operations.get_records(request.clone()).await.unwrap();
    census.reset();
    let page = store.operations.get_records(request.clone()).await.unwrap();
    let counts = census.snapshot();
    println!("GET_RECORDS_OPEN {counts}");
    assert_eq!(page.records.len(), 2);
    for record in &page.records {
        assert!(record.dynamodb.old_image.is_none());
        assert!(record.dynamodb.new_image.is_some());
    }
    // The lineage range and the one selected lane.
    assert_eq!(counts.ranges, 2, "{counts}");
    #[cfg(feature = "foundationdb")]
    if TestStore::selected_backend() == "foundationdb" {
        // The census counts each concurrent native call, so hold the lineage
        // range and require the retention read to start beside it.
        census.reset();
        let held = census.hold(|wave| {
            matches!(
                wave,
                super::native_census_test_support::CensusWave::Kv(wave)
                    if wave.kind == kv_backend::KvWaveKind::Scan
            )
        });
        let read = async {
            store.operations.get_records(request).await.unwrap();
        };
        let observe = async {
            held.reached().await;
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                while !census.snapshot().touched_read.contains("trim_state") {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the retention read waits for the lineage range");
            assert!(!census.snapshot().touched_read.contains("stream_entry"));
            held.release();
        };
        tokio::join!(read, observe);
    }
    store.finish().await;
}
