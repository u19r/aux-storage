//! Canonical cleanup retires events while preserving exact images and current
//! items.

use std::time::Duration;

use serde_json::json;
use storage_provider::{
    StreamDurationTrimConfig, StreamDurationTrimWorker, StreamTrimPageLimit,
    maintenance::StreamDurationTrimStats,
};
use storage_types::{DeleteItemRequest, GetRecordsRequest, TableName, TimestampMillis};

use super::{
    dynamodb_stream_history_tests::{create_stream_table, describe_shards, iterator, put_value},
    image_retention_tests::{canonical_history_reads, table_records},
    test_support::TestStore,
};

pub(super) async fn change_duration(
    store: &TestStore,
    table: &TableName,
    hours: i64,
) -> anyhow::Result<()> {
    store
        .operations
        .update_table(serde_json::from_value(json!({
            "TableName": table, "AuxStreamDurationHours": hours
        }))?)
        .await
        .map_err(|error| anyhow::anyhow!("change duration: {:?}", error.as_ref()))?;
    Ok(())
}

pub(super) async fn cleanup_page(
    store: &TestStore,
    limit: usize,
) -> anyhow::Result<StreamDurationTrimStats> {
    let config = StreamDurationTrimConfig {
        stream_page_size: StreamTrimPageLimit::try_from(limit)?,
        ..Default::default()
    };
    StreamDurationTrimWorker::new(store.maintenance.as_ref(), config)
        .run_due_page(store.now(), store.now())
        .await
        .map_err(|error| anyhow::anyhow!("cleanup page: {:?}", error.as_ref()))
}

pub(super) async fn history_count(
    store: &TestStore,
    reads: &[stream_provider::TableHistoryIndexRead],
) -> anyhow::Result<usize> {
    let pages = (store.canonical_history_read)(reads.to_vec()).await?;
    anyhow::ensure!(
        pages.iter().all(|page| !page.more),
        "fixture exceeded its physical inspection bound"
    );
    Ok(pages.iter().map(|page| page.entries.len()).sum())
}

pub(super) async fn read_standard(
    store: &TestStore,
    arn: &str,
) -> anyhow::Result<Vec<storage_types::DynamoDbStreamsRecord>> {
    let shards = describe_shards(store, arn).await;
    let mut records = Vec::new();
    for shard in shards {
        let mut token = iterator(store, arn, &shard.shard_id, "TRIM_HORIZON", None).await;
        loop {
            let page = store
                .operations
                .get_records(GetRecordsRequest {
                    shard_iterator: token.clone(),
                    limit: Some(2),
                })
                .await?;
            let empty = page.records.is_empty();
            records.extend(page.records);
            let Some(next) = page.next_shard_iterator else {
                break;
            };
            // The fixture clock is fixed. A page can be empty while its
            // cursor advances past writes hidden from the standard stream.
            if empty && next == token {
                break;
            }
            token = next;
        }
    }
    Ok(records)
}

#[tokio::test]
async fn given_wide_item_key_when_cleanup_retires_events_then_exact_images_and_current_item_survive()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (table, arn) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        let key = "k".repeat(1500);
        put_value(&store, &table, &key, "v1").await;
        store.wait_until_changes_are_readable().await;
        let stream = canonical_history_reads(&store, &table).await?;
        store.advance_time(Duration::from_secs(23 * 3600));
        put_value(&store, &table, &key, "v2").await;
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(2 * 3600));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 1);
        anyhow::ensure!(history_count(&store, &stream).await? == 1);
        let records = read_standard(&store, &arn).await?;
        anyhow::ensure!(records.len() == 1);
        let record = serde_json::to_value(&records[0])?;
        anyhow::ensure!(record["dynamodb"]["OldImage"]["value"]["S"] == "v1");
        anyhow::ensure!(record["dynamodb"]["NewImage"]["value"]["S"] == "v2");
        store.advance_time(Duration::from_secs(25 * 3600));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 1);
        anyhow::ensure!(history_count(&store, &stream).await? == 0);
        put_value(&store, &table, &key, "v3").await;
        store.wait_until_changes_are_readable().await;
        let records = read_standard(&store, &arn).await?;
        anyhow::ensure!(records.len() == 1);
        let record = serde_json::to_value(&records[0])?;
        anyhow::ensure!(record["dynamodb"]["OldImage"]["value"]["S"] == "v2");
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_terminal_delete_when_cleanup_repeats_then_canonical_inventory_becomes_empty()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        put_value(&store, &table, "item", "v1").await;
        store.wait_until_changes_are_readable().await;
        let stream = canonical_history_reads(&store, &table).await?;
        store
            .operations
            .delete_item(
                DeleteItemRequest::try_from(json!({
                    "TableName": table, "Key": {"pk": {"S": "item"}}
                }))
                .unwrap(),
            )
            .await?;
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(25 * 3600));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 2);
        anyhow::ensure!(history_count(&store, &stream).await? == 0);
        store.advance_time(Duration::from_millis(1));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 0);
        anyhow::ensure!(history_count(&store, &stream).await? == 0);
        anyhow::ensure!(table_records(&store, &table).await?.is_empty());
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_partial_cleanup_when_policy_becomes_forever_then_unretired_suffix_survives()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (table, arn) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        for version in ["v1", "v2", "v3", "v4", "v5"] {
            put_value(&store, &table, "item", version).await;
        }
        store.wait_until_changes_are_readable().await;
        let stream = canonical_history_reads(&store, &table).await?;
        store.advance_time(Duration::from_secs(25 * 3600));
        anyhow::ensure!(cleanup_page(&store, 1).await?.rows_deleted == 1);
        change_duration(&store, &table, -1).await?;
        anyhow::ensure!(
            table_records(&store, &table).await?.len() == 4,
            "Forever did not preserve the unretired suffix"
        );
        let markers = store
            .maintenance
            .list_due_stream_trim_markers(TimestampMillis::from_timestamp(i64::MAX), 100)
            .await?;
        anyhow::ensure!(markers.is_empty(), "Forever left a finite-policy schedule");
        for _ in 0..6 {
            store.advance_time(Duration::from_millis(1));
            cleanup_page(&store, 100).await?;
        }
        anyhow::ensure!(history_count(&store, &stream).await? == 4);
        anyhow::ensure!(
            store
                .maintenance
                .list_due_stream_trim_markers(TimestampMillis::from_timestamp(i64::MAX), 100)
                .await?
                .is_empty()
        );
        put_value(&store, &table, "item", "v6").await;
        store.wait_until_changes_are_readable().await;
        let records = read_standard(&store, &arn).await?;
        anyhow::ensure!(records.len() == 5);
        anyhow::ensure!(
            serde_json::to_value(records.last().unwrap())?["dynamodb"]["OldImage"]["value"]["S"]
                == "v5"
        );
        store.advance_time(Duration::from_secs(365 * 24 * 3600));
        cleanup_page(&store, 100).await?;
        anyhow::ensure!(table_records(&store, &table).await?.len() == 5);
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_two_busy_tables_when_one_cleanup_wave_runs_then_both_histories_make_progress()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let mut histories = Vec::new();
        for _ in 0..2 {
            let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
            change_duration(&store, &table, 24).await?;
            for version in 0..40 {
                put_value(&store, &table, "item", &version.to_string()).await;
            }
            store.wait_until_changes_are_readable().await;
            histories.push(canonical_history_reads(&store, &table).await?);
        }
        store.advance_time(Duration::from_secs(25 * 3600));
        anyhow::ensure!(cleanup_page(&store, 1).await?.rows_deleted == 2);
        for history in histories {
            anyhow::ensure!(history_count(&store, &history).await? == 39);
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_wide_histories_when_cleanup_exhausts_its_image_budget_then_waiting_tables_receive_the_next_turn()
-> anyhow::Result<()> {
    let census = std::sync::Arc::new(super::native_census_test_support::NativeCensus::default());
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let outcome = async {
        let mut entropy = 0x3c79_ac49_2ba7_b653_u64;
        let value = (0..396_000)
            .map(|_| {
                entropy ^= entropy << 13;
                entropy ^= entropy >> 7;
                entropy ^= entropy << 17;
                char::from(33 + (entropy % 94) as u8)
            })
            .collect::<String>();
        let mut histories = Vec::new();
        for _ in 0..32 {
            let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
            change_duration(&store, &table, 24).await?;
            for _ in 0..5 {
                put_value(&store, &table, "item", &value).await;
            }
            store.wait_until_changes_are_readable().await;
            let history = canonical_history_reads(&store, &table).await?;
            let pages = (store.canonical_history_read)(history.clone()).await?;
            let entry = pages.iter().flat_map(|page| &page.entries).next()
                .ok_or_else(|| anyhow::anyhow!("wide history fixture published no entries"))?;
            anyhow::ensure!(entry.entry.encode()?.len() > 256 * 1024);
            histories.push((history, entry.position.clone()));
        }
        store.advance_time(Duration::from_secs(25 * 3600));
        census.reset();
        let stats = cleanup_page(&store, 100).await?;
        eprintln!("table_retention_cost_report {}", json!({
            "native": census.snapshot().to_string(),
            "entry_blob_bytes": census.entry_blob_bytes(),
            "chunk_key_reads": census.chunk_key_reads(),
            "rows_deleted": stats.rows_deleted,
            "scope": "one cleanup page; 32 tables, five 396000-byte writes each; setup and inspection excluded",
        }));
        store.advance_time(Duration::from_secs(1));
        census.reset();
        let stats = cleanup_page(&store, 100).await?;
        eprintln!("table_retention_cost_report {}", json!({
            "native": census.snapshot().to_string(),
            "entry_blob_bytes": census.entry_blob_bytes(),
            "chunk_key_reads": census.chunk_key_reads(),
            "rows_deleted": stats.rows_deleted,
            "scope": "one cleanup page; 32 tables, five 396000-byte writes each; setup and inspection excluded",
        }));
        for (history, original) in histories {
            let pages = (store.canonical_history_read)(history).await?;
            anyhow::ensure!(pages.iter().flat_map(|page| &page.entries).all(|entry| entry.position != original), "wide table received no cleanup turn");
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_one_row_cleanup_pages_when_store_reopens_then_durable_progress_finishes_and_preserves_current_items()
-> anyhow::Result<()> {
    let mut store = TestStore::new_durable().await;
    let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
    change_duration(&store, &table, 24).await?;
    // A cleanup read admits at least one row per lineage. Keep this one-row
    // restart fixture in one actual writer lineage on multi-root providers.
    let scope = store.stream_operations.system_stream_scope().await?;
    let catalog = stream_provider::SystemStreamLineageCatalog::try_new(
        scope.clone(),
        store
            .stream_operations
            .system_stream_lineage_catalog(scope)
            .await?,
    )?;
    let schema = super::test_support::hash_table_request(table.clone()).key_schema;
    let mut keys = Vec::new();
    let mut selected = None;
    for index in 0..512 {
        let key = format!("cleanup-key-{index}");
        let attributes = serde_json::from_value(json!({"pk": {"S": key}}))?;
        let route = stream_provider::DynamoMutationRoute::try_new(&table, &schema, &attributes)?;
        let lineage = catalog
            .writer_lineage(route.routing_key())?
            .lineage_id()
            .clone();
        if selected
            .as_ref()
            .is_none_or(|selected| selected == &lineage)
        {
            selected = Some(lineage);
            keys.push(key);
            if keys.len() == 3 {
                break;
            }
        }
    }
    anyhow::ensure!(
        keys.len() == 3,
        "fixture needs three keys in one writer lineage"
    );
    for key in &keys {
        put_value(&store, &table, key, "live").await;
    }
    store.wait_until_changes_are_readable().await;
    let reads = canonical_history_reads(&store, &table).await?;
    store.advance_time(Duration::from_secs(25 * 3600));
    for remaining in [2, 1, 0] {
        anyhow::ensure!(cleanup_page(&store, 1).await?.rows_deleted == 1);
        anyhow::ensure!(history_count(&store, &reads).await? == remaining);
        store = store.reopen().await;
        store.advance_time(Duration::from_millis(1));
    }
    anyhow::ensure!(table_records(&store, &table).await?.is_empty());
    for key in &keys {
        let response = store
            .operations
            .get_item(serde_json::from_value(json!({
                "TableName": table, "Key": {"pk": {"S": key}}
            }))?)
            .await?;
        anyhow::ensure!(
            response.item.is_some(),
            "cleanup removed a current primary item"
        );
    }
    store.finish().await;
    Ok(())
}

#[tokio::test]
async fn given_regressing_table_timestamps_when_cleanup_reaches_unexpired_entry_then_causal_suffix_survives()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (table, arn) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        let start = store.now().timestamp_millis();
        put_value(&store, &table, "item", "v1").await;
        store.set_time(TimestampMillis::from_timestamp(start + 23 * 3_600_000));
        put_value(&store, &table, "item", "v2").await;
        store.set_time(TimestampMillis::from_timestamp(start + 3_600_000));
        put_value(&store, &table, "item", "v3").await;
        store.wait_until_changes_are_readable().await;
        let reads = canonical_history_reads(&store, &table).await?;
        let before = (store.canonical_history_read)(reads.clone()).await?;
        let positions = before
            .iter()
            .flat_map(|page| &page.entries)
            .map(|entry| entry.position.clone())
            .collect::<Vec<_>>();
        anyhow::ensure!(positions.len() == 3);
        store.set_time(TimestampMillis::from_timestamp(start + 25 * 3_600_000));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 1);
        let after = (store.canonical_history_read)(reads.clone()).await?;
        let retained = after
            .iter()
            .flat_map(|page| &page.entries)
            .map(|entry| entry.position.clone())
            .collect::<Vec<_>>();
        anyhow::ensure!(retained == positions[1..]);
        let entries = after
            .iter()
            .flat_map(|page| &page.entries)
            .collect::<Vec<_>>();
        for (entry, (old, new)) in entries.iter().zip([("v1", "v2"), ("v2", "v3")]) {
            let old_image = entry.entry.old_image().unwrap().item.to_attribute_map()?;
            let new_image = entry.entry.new_image().unwrap().item.to_attribute_map()?;
            anyhow::ensure!(serde_json::to_value(old_image)?["value"]["S"] == old);
            anyhow::ensure!(serde_json::to_value(new_image)?["value"]["S"] == new);
        }
        anyhow::ensure!(
            positions[1]
                .offset()
                .compare_order(positions[2].offset())?
                .is_lt()
        );
        // Public visibility still excludes expired v3; physical GC must keep it
        // behind v2.
        let records = read_standard(&store, &arn).await?;
        anyhow::ensure!(records.len() == 1);
        let image = serde_json::to_value(&records[0])?;
        anyhow::ensure!(image["dynamodb"]["OldImage"]["value"]["S"] == "v1");
        anyhow::ensure!(image["dynamodb"]["NewImage"]["value"]["S"] == "v2");
        store.advance_time(Duration::from_millis(1));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 0);
        anyhow::ensure!(history_count(&store, &reads).await? == 2);
        let current = store
            .operations
            .get_item(serde_json::from_value(json!({
                "TableName": table, "Key": {"pk": {"S": "item"}}
            }))?)
            .await?;
        anyhow::ensure!(serde_json::to_value(current)?["Item"]["value"]["S"] == "v3");
        store.set_time(TimestampMillis::from_timestamp(start + 48 * 3_600_000));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 2);
        anyhow::ensure!(history_count(&store, &reads).await? == 0);
        anyhow::ensure!(read_standard(&store, &arn).await?.is_empty());
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_unpaired_stream_table_when_cleanup_runs_then_no_regional_family_read()
-> anyhow::Result<()> {
    let census = crate::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let outcome = async {
        let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        for version in ["v1", "v2", "v3"] {
            put_value(&store, &table, "item", version).await;
        }
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(49 * 3600));
        census.reset();
        #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
        census.record();
        let stats = cleanup_page(&store, 10).await?;
        let counts = census.snapshot();
        anyhow::ensure!(
            stats.rows_deleted > 0,
            "the window must observe real cleanup: {counts}"
        );
        for label in counts.touched_read.iter().chain(&counts.touched_written) {
            anyhow::ensure!(
                !label.contains("regional"),
                "unpaired cleanup touched {label}: {counts}"
            );
        }
        #[cfg(any(feature = "sqlite", feature = "turso", feature = "postgres"))]
        anyhow::ensure!(
            census
                .recorded()
                .iter()
                .all(|statement| !(statement.contains("regional_markers")
                    || statement.contains("regional_progress"))),
            "unpaired cleanup ran a regional statement"
        );
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

/// The system stream shares these rows. A checkpoint that has not read a row
/// which table cleanup deletes must learn that history is gone.
#[tokio::test]
async fn given_a_held_system_checkpoint_when_table_cleanup_deletes_unread_rows_then_history_is_unavailable()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (table, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        change_duration(&store, &table, 24).await?;
        let (peer, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        let scope = store.stream_operations.system_stream_scope().await?;
        let read = async |token| {
            let request =
                stream_provider::SystemStreamPageRequest::try_new(scope.clone(), token, 100)?;
            anyhow::Ok(
                store
                    .stream_operations
                    .get_system_stream_page(request)
                    .await
                    .map_err(stream_provider::StreamError::into_storage_enum),
            )
        };
        let page = |result: Result<stream_provider::SystemStreamPage, _>| {
            result.map_err(|_: storage_types::StorageEnum| anyhow::anyhow!("page failed"))
        };
        let held = page(read(None).await?)?.issued_checkpoint().token().clone();
        put_value(&store, &peer, "peer", "old").await;
        put_value(&store, &table, "item", "old").await;
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(23 * 3600));
        put_value(&store, &table, "item", "recent").await;
        put_value(&store, &peer, "peer", "recent").await;
        store.wait_until_changes_are_readable().await;
        // One millisecond inside the window nothing can be deleted.
        store.advance_time(Duration::from_secs(3600) - Duration::from_millis(1));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 0);
        store.advance_time(Duration::from_millis(1));
        anyhow::ensure!(cleanup_page(&store, 100).await?.rows_deleted == 1);
        let lost = read(Some(held)).await?;
        anyhow::ensure!(
            matches!(lost, Err(storage_types::StorageEnum::HistoryUnavailable)),
            "a held checkpoint skipped a deleted record"
        );
        let mut records = Vec::new();
        let mut token = None;
        loop {
            let next = page(read(token).await?)?;
            records.extend_from_slice(next.records());
            if next.terminal() {
                break;
            }
            token = Some(next.issued_checkpoint().token().clone());
        }
        anyhow::ensure!(
            records.len() == 2
                && records.iter().all(|record| {
                    record.item.as_ref().and_then(|item| item.get("value"))
                        == Some(&storage_types::AttributeValue::S("recent".into()))
                }),
            "a fresh reader keeps every record inside the window"
        );
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
async fn due_wave(
    store: &TestStore,
    tables: &[TableName],
) -> anyhow::Result<storage_provider::maintenance::StreamRetentionWave> {
    let now = store.now();
    let markers = store
        .maintenance
        .list_due_stream_trim_markers(now, 100)
        .await?;
    // A changed duration leaves the marker of its previous policy behind.
    let markers = tables
        .iter()
        .filter_map(|table| {
            markers
                .iter()
                .filter(|marker| marker.scope.table_name == *table)
                .max_by_key(|marker| marker.policy_version)
                .cloned()
        })
        .collect::<Vec<_>>();
    anyhow::ensure!(markers.len() == tables.len(), "a table has no due marker");
    Ok(storage_provider::maintenance::StreamRetentionWave::try_new(
        markers,
        now,
        now,
        StreamTrimPageLimit::try_from(100_usize)?,
    )?)
}

/// The hold of every due table is read in one wave.
#[cfg(any(feature = "rocksdb", feature = "foundationdb"))]
#[tokio::test]
#[cfg_attr(feature = "foundationdb", ignore = "requires native fixture")]
async fn given_more_due_tables_when_one_cleanup_page_runs_then_it_takes_no_more_waves()
-> anyhow::Result<()> {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let outcome = async {
        let mut tables = Vec::new();
        for _ in 0..10 {
            let (table, _) = create_stream_table(&store, "KEYS_ONLY").await;
            put_value(&store, &table, "item", "old").await;
            tables.push(table);
        }
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(49 * 3600));
        let mut measured = Vec::new();
        for tables in [&tables[..2], &tables[2..]] {
            let wave = due_wave(&store, tables).await?;
            census.reset();
            let stats = store.maintenance.trim_stream_marker_wave(wave).await?;
            let counts = census.snapshot();
            println!("CLEANUP_PAGE tables={} {counts}", tables.len());
            anyhow::ensure!(stats.rows_deleted == tables.len(), "a table kept its row");
            measured.push(counts);
        }
        anyhow::ensure!(
            measured[0].waves == measured[1].waves,
            "{} / {}",
            measured[0],
            measured[1]
        );
        if TestStore::selected_backend() == "foundationdb" {
            for counts in measured {
                anyhow::ensure!(
                    !counts.touched_read.contains("0:system-retired")
                        && counts.touched_written.contains("0:system-retired"),
                    "a floor is raised without a read: {counts}"
                );
            }
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

/// Two cleanups raise the floors of the same lanes at once. Both commit on
/// their first attempt, and the later commit does not lower a floor.
#[cfg(feature = "foundationdb")]
#[tokio::test]
#[ignore = "requires native fixture"]
async fn given_overlapping_cleanups_on_shared_lanes_when_both_commit_then_the_higher_floor_stays()
-> anyhow::Result<()> {
    if TestStore::selected_backend() != "foundationdb" {
        return Ok(());
    }
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(std::sync::Arc::clone(&census)).await;
    let outcome = async {
        let (low, _) = create_stream_table(&store, "KEYS_ONLY").await;
        let (high, _) = create_stream_table(&store, "KEYS_ONLY").await;
        let scope = store.stream_operations.system_stream_scope().await?;
        let read = async |token| {
            let request =
                stream_provider::SystemStreamPageRequest::try_new(scope.clone(), token, 100)?;
            anyhow::Ok(
                store
                    .stream_operations
                    .get_system_stream_page(request)
                    .await
                    .map_err(stream_provider::StreamError::into_storage_enum),
            )
        };
        // Enough keys that the tables share every lane that either uses.
        for key in 0..16 {
            put_value(&store, &low, &key.to_string(), "old").await;
        }
        store.wait_until_changes_are_readable().await;
        let mut between = None;
        loop {
            let page = read(between)
                .await?
                .map_err(|_| anyhow::anyhow!("page failed"))?;
            let terminal = page.terminal();
            between = Some(page.issued_checkpoint().token().clone());
            if terminal {
                break;
            }
        }
        for key in 0..16 {
            put_value(&store, &high, &key.to_string(), "old").await;
        }
        store.wait_until_changes_are_readable().await;
        store.advance_time(Duration::from_secs(49 * 3600));
        let low_wave = due_wave(&store, &[low]).await?;
        let high_wave = due_wave(&store, &[high]).await?;
        census.reset();
        let held = census.hold(|wave| {
            matches!(
                wave,
                super::native_census_test_support::CensusWave::Kv(wave)
                    if wave.kind == kv_backend::KvWaveKind::Commit
            )
        });
        let maintenance = std::sync::Arc::clone(&store.maintenance);
        let lower =
            tokio::spawn(async move { maintenance.trim_stream_marker_wave(low_wave).await });
        held.reached().await;
        let higher = store.maintenance.trim_stream_marker_wave(high_wave).await;
        held.release();
        let lower = lower.await?;
        anyhow::ensure!(higher?.rows_deleted == 16 && lower?.rows_deleted == 16);
        let counts = census.snapshot();
        anyhow::ensure!(
            counts.write_begins == 2 && counts.rollbacks == 0,
            "a cleanup conflicted: {counts}"
        );
        // The checkpoint lies above the lower floors and below the higher.
        anyhow::ensure!(
            matches!(
                read(between).await?,
                Err(storage_types::StorageEnum::HistoryUnavailable)
            ),
            "the later commit lowered a floor"
        );
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}
