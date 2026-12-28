//! Stream discovery metadata through the replacement Dynamo catalog operation.

use std::panic::{AssertUnwindSafe, resume_unwind};

use futures::FutureExt as _;
use serde_json::json;
use storage_observability_test_support::observation::observe;
use storage_types::{CreateTableRequest, DescribeTableRequest, ListStreamsRequest};

use super::test_support::{TestStore, unique_table_name};

// Business and format rules: only a stream-enabled table publishes a coherent
// stream identity.
#[tokio::test]
async fn given_enabled_and_disabled_tables_when_created_and_described_then_only_enabled_table_has_stream_identity()
 {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let enabled = unique_table_name();
        let enabled_request = CreateTableRequest::try_from(json!({
            "TableName": enabled.as_ref(),
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {
                "StreamEnabled": true,
                "StreamViewType": "NEW_AND_OLD_IMAGES"
            }
        }))
        .expect("valid stream-enabled CreateTable request");
        let created = observe(store.operations.create_table(enabled_request)).await;
        created.assert_no_warning_or_error();
        let created = created
            .result
            .expect("create enabled table")
            .table_description;
        let described = observe(store.operations.describe_table(DescribeTableRequest {
            table_name: enabled.clone(),
        }))
        .await;
        described.assert_no_warning_or_error();
        let described = described.result.expect("describe enabled table").table;
        assert_eq!(created.latest_stream_arn, described.latest_stream_arn);
        assert_eq!(created.latest_stream_label, described.latest_stream_label);
        for table_name in [Some(enabled.clone()), None] {
            let listed = observe(store.operations.list_streams(ListStreamsRequest {
                table_name,
                exclusive_start_stream_arn: None,
                limit: Some(100),
            }))
            .await;
            listed.assert_no_warning_or_error();
            let listed = listed.result.expect("list enabled table stream");
            let entry = listed
                .streams
                .iter()
                .find(|entry| entry.table_name == enabled)
                .expect("enabled stream is listed");
            assert_eq!(
                Some(entry.stream_arn.as_str()),
                created.latest_stream_arn.as_deref()
            );
            assert_eq!(
                Some(entry.stream_label.as_str()),
                created.latest_stream_label.as_deref()
            );
        }
        assert_eq!(
            serde_json::to_value(described.stream_specification).expect("serialize stream view"),
            json!({"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}),
        );
        let label = created
            .latest_stream_label
            .expect("enabled table has a stream label");
        super::describe_table_conformance_tests::assert_iso_stream_label(&label, "created table");
        assert_eq!(
            created.latest_stream_arn,
            Some(format!(
                "arn:aws:dynamodb:us-east-1:123456789012:table/{enabled}/stream/{label}"
            )),
        );

        let disabled = unique_table_name();
        let disabled_request = CreateTableRequest::try_from(json!({
            "TableName": disabled.as_ref(),
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("valid stream-disabled CreateTable request");
        let created = observe(store.operations.create_table(disabled_request)).await;
        created.assert_no_warning_or_error();
        let created = created
            .result
            .expect("create disabled table")
            .table_description;
        let described = observe(store.operations.describe_table(DescribeTableRequest {
            table_name: disabled,
        }))
        .await;
        described.assert_no_warning_or_error();
        let described = described.result.expect("describe disabled table").table;
        assert!(created.latest_stream_arn.is_none());
        assert!(created.latest_stream_label.is_none());
        assert!(described.latest_stream_arn.is_none());
        assert!(described.latest_stream_label.is_none());
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn given_enabled_table_when_stream_read_requires_another_incarnation_then_no_page_or_tail_is_returned()
 {
    use storage_types::{
        GetStreamRecordsRequest, PutItemRequest, StorageEnum, TableHistoryId, TableHistoryTarget,
        context::WrappedError,
    };
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let name = unique_table_name();
        let request = CreateTableRequest::try_from(json!({
            "TableName": name.as_ref(),
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        }))
        .unwrap();
        let created = store
            .operations
            .create_table(request)
            .await
            .unwrap()
            .table_description;
        let history_id = TableHistoryId::from(uuid::Uuid::parse_str(&created.table_id).unwrap());
        let item: storage_types::AttributeMap =
            serde_json::from_value(json!({"pk": {"S": "one"}})).unwrap();
        let item = storage_types::WireItem::try_from(&item).unwrap();
        store
            .operations
            .put_item(PutItemRequest::new(name.clone(), item))
            .await
            .unwrap();
        let correct = TableHistoryTarget {
            table_name: name.clone(),
            history_id,
        };
        store.wait_until_changes_are_readable().await;
        let page = store
            .operations
            .get_stream_records(GetStreamRecordsRequest::table_at_incarnation(
                correct.clone(),
                None,
                Some(10),
            ))
            .await
            .unwrap_or_else(|error| panic!("table page failed: {:?}", error.to_enum()));
        assert_eq!(page.records().len(), 1);
        let checkpoint = page.records()[0]
            .cursor
            .as_deref()
            .unwrap()
            .parse::<storage_types::TableStreamCheckpoint>()
            .unwrap();
        assert_eq!(checkpoint.history_id(), history_id);
        let mut other = *history_id.as_ref();
        // Counter-backed providers can allocate ID1; flipping its low bit
        // would produce the forbidden zero ID instead of a valid stale ID.
        other[0] ^= 0x80;
        let stale_token = storage_types::TableStreamCheckpoint::try_new(
            other.into(),
            checkpoint.source_scope().clone(),
            checkpoint.positions().to_vec(),
            storage_types::TableStreamReadProgress {
                next_lane: checkpoint.next_lane(),
                initial_visibility_cutoff: checkpoint.initial_visibility_cutoff(),
            },
        )
        .unwrap()
        .to_string();
        let error = store
            .operations
            .get_stream_records(GetStreamRecordsRequest::table(
                name.clone(),
                Some(stale_token),
                Some(10),
            ))
            .await
            .err()
            .unwrap();
        assert!(matches!(error.to_enum(), StorageEnum::TableNotFound { .. }));
        let resumed = store
            .operations
            .get_stream_records(GetStreamRecordsRequest::table(
                name.clone(),
                Some(checkpoint.to_string()),
                Some(10),
            ))
            .await
            .unwrap();
        assert!(resumed.records().is_empty());
        assert!(
            store
                .operations
                .table_stream_checkpoint(correct)
                .await
                .unwrap()
                .history_id()
                == history_id
        );
        let stale = TableHistoryTarget {
            table_name: name,
            history_id: TableHistoryId::from(uuid::Uuid::new_v4()),
        };
        for error in [
            store
                .operations
                .get_stream_records(GetStreamRecordsRequest::table_at_incarnation(
                    stale.clone(),
                    None,
                    Some(10),
                ))
                .await
                .err()
                .unwrap(),
            store
                .operations
                .table_stream_checkpoint(stale)
                .await
                .err()
                .unwrap(),
        ] {
            assert!(matches!(error.to_enum(), StorageEnum::TableNotFound { .. }));
        }
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

async fn list_streams(
    store: &TestStore,
    table: Option<&storage_types::TableName>,
    after: Option<String>,
    limit: u32,
) -> storage_types::StorageResult<storage_types::ListStreamsResponse> {
    store
        .operations
        .list_streams(ListStreamsRequest {
            table_name: table.cloned(),
            limit: Some(limit),
            exclusive_start_stream_arn: after,
        })
        .await
}

/// Follow continuations to the end; each continuation must be accepted.
async fn list_all_streams(
    store: &TestStore,
    limit: u32,
) -> anyhow::Result<Vec<storage_types::StreamDescriptor>> {
    let mut streams = Vec::new();
    let mut after = None;
    for _ in 0..20 {
        let page = list_streams(store, None, after.take(), limit).await?;
        streams.extend(page.streams);
        after = page.last_evaluated_stream_arn;
        let Some(arn) = &after else {
            return Ok(streams);
        };
        anyhow::ensure!(!arn.contains(":table/sys/"), "internal continuation");
    }
    anyhow::bail!("listing did not end")
}

fn is_resource_not_found(error: &storage_types::StorageError) -> bool {
    matches!(
        error.as_ref(),
        storage_types::StorageEnum::ResourceNotFound { .. }
    )
}

fn ensure_invalid_cursor(error: &storage_types::StorageError, arn: &str) -> anyhow::Result<()> {
    let storage_types::StorageEnum::RawValidation { message } = error.as_ref() else {
        anyhow::bail!("another error kind");
    };
    anyhow::ensure!(
        *message
            == format!(
                "One or more parameter values were invalid: ExclusiveStartStreamArn provided is \
                 invalid: {arn}"
            )
    );
    Ok(())
}

#[tokio::test]
async fn given_a_typed_stream_without_a_view_when_read_then_every_surface_reports_both_images()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let created = unique_table_name();
        let mut request = super::test_support::hash_table_request(created.clone());
        request.stream_specification = Some(storage_types::StreamSpecification {
            stream_enabled: true,
            stream_view_type: None,
        });
        store.operations.create_table(request).await?;
        let updated = unique_table_name();
        store
            .operations
            .create_table(super::test_support::hash_table_request(updated.clone()))
            .await?;
        store
            .operations
            .update_table(serde_json::from_value(json!({
                "TableName": updated, "StreamSpecification": {"StreamEnabled": true}
            }))?)
            .await?;
        for table in [created, updated] {
            for value in ["before", "after"] {
                super::dynamodb_stream_history_tests::put_value(&store, &table, "item", value)
                    .await;
            }
            store.wait_until_changes_are_readable().await;
            let arn = list_streams(&store, Some(&table), None, 1).await?.streams[0]
                .stream_arn
                .clone();
            let described = store
                .operations
                .describe_stream(storage_types::DescribeStreamRequest {
                    stream_arn: arn.clone(),
                    exclusive_start_shard_id: None,
                    limit: None,
                    shard_filter: None,
                })
                .await?
                .stream_description;
            anyhow::ensure!(
                described.stream_view_type == storage_types::StreamViewType::NewAndOldImages
            );
            let records = super::table_history_retention_tests::read_standard(&store, &arn).await?;
            anyhow::ensure!(records.len() == 2);
            let last = serde_json::to_value(&records[1])?;
            anyhow::ensure!(last["dynamodb"]["StreamViewType"] == "NEW_AND_OLD_IMAGES");
            anyhow::ensure!(last["dynamodb"]["OldImage"]["value"]["S"] == "before");
            anyhow::ensure!(last["dynamodb"]["NewImage"]["value"]["S"] == "after");
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_an_internal_table_stream_when_customers_list_or_open_it_then_it_does_not_exist()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let mut expected = std::collections::BTreeSet::new();
        let mut internal = String::new();
        // The internal names sort between these two.
        for name in ["rab_first", "sys", "tab_last"] {
            let mut request =
                super::test_support::hash_table_request(storage_types::TableName::new(name));
            request.stream_specification = Some(storage_types::StreamSpecification {
                stream_enabled: true,
                stream_view_type: Some(storage_types::StreamViewType::NewAndOldImages),
            });
            let arn = store
                .operations
                .create_table(request)
                .await?
                .table_description
                .latest_stream_arn
                .unwrap();
            if name == "sys" {
                internal = arn;
            } else {
                expected.insert(arn);
            }
        }
        // One pass over open streams, one with every stream closed.
        for closed in [false, true] {
            for limit in [1, 2, 100] {
                let listed = list_all_streams(&store, limit)
                    .await?
                    .into_iter()
                    .map(|stream| stream.stream_arn)
                    .collect::<Vec<_>>();
                anyhow::ensure!(
                    listed.len() == expected.len()
                        && listed.iter().all(|arn| expected.contains(arn)),
                    "limit {limit}"
                );
            }
            let error = list_streams(&store, None, Some(internal.clone()), 1)
                .await
                .err()
                .ok_or_else(|| anyhow::anyhow!("internal cursor accepted"))?;
            ensure_invalid_cursor(&error, &internal)?;
            let unknown = internal.replace(":table/sys/", ":table/never_created/");
            for (arn, name) in [(&internal, "internal"), (&unknown, "unknown")] {
                let described = store
                    .operations
                    .describe_stream(storage_types::DescribeStreamRequest {
                        stream_arn: arn.clone(),
                        exclusive_start_shard_id: None,
                        limit: None,
                        shard_filter: None,
                    })
                    .await;
                anyhow::ensure!(is_resource_not_found(&described.err().unwrap()), "{name}");
                let iterator = store
                    .operations
                    .get_shard_iterator(storage_types::GetShardIteratorRequest {
                        stream_arn: arn.clone(),
                        shard_id: "shardId-00000000000000000000".into(),
                        shard_iterator_type: "LATEST".into(),
                        sequence_number: None,
                    })
                    .await;
                anyhow::ensure!(is_resource_not_found(&iterator.err().unwrap()), "{name}");
            }
            if !closed {
                for name in ["rab_first", "sys", "tab_last"] {
                    store
                        .operations
                        .update_table(serde_json::from_value(json!({
                            "TableName": name, "StreamSpecification": {"StreamEnabled": false}
                        }))?)
                        .await?;
                }
            }
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_another_tables_cursor_when_streams_are_listed_by_table_then_it_is_invalid()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let mut streams = Vec::new();
        for _ in 0..2 {
            streams.push(
                super::dynamodb_stream_history_tests::create_stream_table(&store, "KEYS_ONLY")
                    .await,
            );
        }
        for (table, cursor) in [
            (&streams[0].0, &streams[1].1),
            (&streams[1].0, &streams[0].1),
        ] {
            let error = list_streams(&store, Some(table), Some(cursor.clone()), 10)
                .await
                .err()
                .ok_or_else(|| anyhow::anyhow!("another table's cursor accepted"))?;
            ensure_invalid_cursor(&error, cursor)?;
        }
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}

#[tokio::test]
async fn given_an_unreadable_table_when_streams_are_listed_then_it_appears_only_once_readable()
-> anyhow::Result<()> {
    let store = TestStore::new().await;
    let outcome = async {
        let creating = unique_table_name();
        let mut request = super::test_support::hash_table_request(creating.clone());
        request.stream_specification = Some(storage_types::StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(storage_types::StreamViewType::KeysOnly),
        });
        store.operations.create_table_endpoint(request).await?;
        anyhow::ensure!(
            list_streams(&store, Some(&creating), None, 10)
                .await?
                .streams
                .is_empty()
        );
        anyhow::ensure!(list_all_streams(&store, 1).await?.is_empty());
        store.advance_time(std::time::Duration::from_secs(5));
        while store.maintenance.advance_table_lifecycle().await? {}
        anyhow::ensure!(
            list_streams(&store, Some(&creating), None, 10)
                .await?
                .streams
                .len()
                == 1
        );
        anyhow::ensure!(list_all_streams(&store, 1).await?.len() == 1);
        Ok(())
    }
    .await;
    store.finish().await;
    outcome
}
