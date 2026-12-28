//! Deleted IDs stay hidden while fresh aliases and source checkpoints survive
//! cleanup.

use std::collections::BTreeSet;

use storage_provider::TableReclaimStep;
use storage_types::{
    DeleteTableRequest, DescribeStreamRequest, StreamRecord, SystemStreamCheckpointToken, TableName,
};
use stream_provider::SystemStreamPageRequest;

use super::{
    dynamodb_stream_history_tests::{create_stream_table, put_value},
    test_support::{TestStore, hash_table_request},
};

fn snapshot_values(records: &[StreamRecord]) -> BTreeSet<String> {
    records
        .iter()
        .map(|record| {
            let storage_types::AttributeValue::S(value) =
                record.item.as_ref().unwrap().get("value").unwrap()
            else {
                panic!("snapshot value");
            };
            value.clone()
        })
        .collect()
}

async fn assert_current_snapshots(
    store: &TestStore,
    token: Option<SystemStreamCheckpointToken>,
    expired: bool,
) -> anyhow::Result<()> {
    store.wait_until_changes_are_readable().await;
    let scope = store.stream_operations.system_stream_scope().await?;
    let page = store
        .stream_operations
        .get_system_stream_page(SystemStreamPageRequest::try_new(scope, token, 100)?)
        .await?;
    let expected = if expired {
        BTreeSet::new()
    } else {
        BTreeSet::from(["peer".to_owned(), "fresh".to_owned()])
    };
    anyhow::ensure!(snapshot_values(page.records()) == expected);
    Ok(())
}

async fn verify_before_restart(
    store: &TestStore,
) -> anyhow::Result<(TableName, SystemStreamCheckpointToken)> {
    let (deleted, old_arn) = create_stream_table(store, "NEW_AND_OLD_IMAGES").await;
    let (peer, _) = create_stream_table(store, "NEW_AND_OLD_IMAGES").await;
    put_value(store, &deleted, "item", "old").await;
    store.wait_until_changes_are_readable().await;
    let scope = store.stream_operations.system_stream_scope().await?;
    let first = store
        .stream_operations
        .get_system_stream_page(SystemStreamPageRequest::try_new(scope, None, 100)?)
        .await?;
    anyhow::ensure!(snapshot_values(first.records()) == BTreeSet::from(["old".to_owned()]));
    let checkpoint = first.issued_checkpoint().token().clone();
    put_value(store, &peer, "item", "peer").await;
    store
        .operations
        .delete_table(DeleteTableRequest {
            table_name: deleted.clone(),
        })
        .await?;
    // The stream ARN carries the creation time alone, so a replacement made in
    // the same millisecond would share the old ARN.
    store.advance_time(std::time::Duration::from_millis(1));
    let mut create = hash_table_request(deleted.clone());
    create.stream_specification = Some(storage_types::StreamSpecification {
        stream_enabled: true,
        stream_view_type: Some(storage_types::StreamViewType::NewAndOldImages),
    });
    store.operations.create_table(create).await?;
    put_value(store, &deleted, "item", "fresh").await;
    let old = store
        .operations
        .describe_stream(DescribeStreamRequest {
            stream_arn: old_arn,
            exclusive_start_shard_id: None,
            limit: None,
            shard_filter: None,
        })
        .await?
        .stream_description;
    anyhow::ensure!(old.stream_status == "DISABLED");
    anyhow::ensure!(
        old.shards
            .iter()
            .all(|shard| shard.sequence_number_range.ending_sequence_number.is_some())
    );
    assert_current_snapshots(store, None, false).await?;
    assert_current_snapshots(store, Some(checkpoint.clone()), false).await?;
    for _ in 0..2 {
        store.maintenance.reclaim_table_page().await?;
    }
    Ok((deleted, checkpoint))
}

async fn verify_after_restart(
    store: &TestStore,
    table: TableName,
    checkpoint: SystemStreamCheckpointToken,
) -> anyhow::Result<()> {
    assert_current_snapshots(store, Some(checkpoint.clone()), false).await?;
    store.advance_time(std::time::Duration::from_secs(24 * 60 * 60));
    for _ in 0..100 {
        if store.maintenance.reclaim_table_page().await? == TableReclaimStep::Complete {
            break;
        }
    }
    anyhow::ensure!(store.maintenance.reclaim_table_page().await? == TableReclaimStep::Complete);
    assert_current_snapshots(store, None, true).await?;
    // The source checkpoint has its independent 24-hour lifetime. Table
    // history below still follows the longer configured Aux policy.
    let scope = store.stream_operations.system_stream_scope().await?;
    let expired = store
        .stream_operations
        .get_system_stream_page(SystemStreamPageRequest::try_new(
            scope,
            Some(checkpoint),
            100,
        )?)
        .await;
    anyhow::ensure!(matches!(
        expired.unwrap_err().into_storage_enum(),
        storage_types::StorageEnum::HistoryUnavailable
    ));
    let page = store
        .operations
        .get_stream_records(storage_types::GetStreamRecordsRequest::table(
            table,
            None,
            Some(100),
        ))
        .await?;
    anyhow::ensure!(snapshot_values(page.records()) == BTreeSet::from(["fresh".to_owned()]));
    Ok(())
}

#[tokio::test]
async fn given_deleted_table_and_fresh_same_name_when_cleanup_restarts_then_old_snapshots_stay_hidden_and_source_checkpoints_resume()
-> anyhow::Result<()> {
    let store = TestStore::new_durable().await;
    let (table, checkpoint) = match verify_before_restart(&store).await {
        Ok(case) => case,
        Err(error) => {
            store.finish().await;
            return Err(error);
        }
    };
    let store = store.reopen().await;
    let outcome = verify_after_restart(&store, table, checkpoint).await;
    store.finish().await;
    outcome
}

/// Reclaiming a deleted table removes only records that its deletion marker
/// already hides, so it leaves the system stream's retired floor alone.
#[tokio::test]
async fn given_a_held_checkpoint_when_a_deleted_table_is_reclaimed_then_its_pages_do_not_change()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let (deleted, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        let (peer, _) = create_stream_table(&store, "NEW_AND_OLD_IMAGES").await;
        let scope = store.stream_operations.system_stream_scope().await?;
        let read = async |token| {
            let mut token = token;
            let mut values = BTreeSet::new();
            loop {
                let page = store
                    .stream_operations
                    .get_system_stream_page(SystemStreamPageRequest::try_new(
                        scope.clone(),
                        token,
                        100,
                    )?)
                    .await?;
                values.extend(snapshot_values(page.records()));
                token = Some(page.issued_checkpoint().token().clone());
                if page.terminal() {
                    return anyhow::Ok((values, token));
                }
            }
        };
        let (_, held) = read(None).await?;
        put_value(&store, &deleted, "item", "old").await;
        store
            .operations
            .delete_table(DeleteTableRequest {
                table_name: deleted,
            })
            .await?;
        store.wait_until_changes_are_readable().await;
        store.advance_time(std::time::Duration::from_secs(23 * 3600));
        put_value(&store, &peer, "item", "peer").await;
        store.wait_until_changes_are_readable().await;
        let expected = BTreeSet::from(["peer".to_owned()]);
        anyhow::ensure!(read(held.clone()).await?.0 == expected);
        store.advance_time(std::time::Duration::from_secs(3600));
        for _ in 0..100 {
            if store.maintenance.reclaim_table_page().await? == TableReclaimStep::Complete {
                break;
            }
        }
        anyhow::ensure!(
            store.maintenance.reclaim_table_page().await? == TableReclaimStep::Complete
        );
        anyhow::ensure!(read(held).await?.0 == expected);
        anyhow::ensure!(read(None).await?.0 == expected);
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}
