//! Public TTL configuration and error responses through the replacement store.

use std::{
    num::{NonZeroU64, NonZeroUsize},
    panic::{AssertUnwindSafe, resume_unwind},
};

use futures::FutureExt as _;
use scheduled_bg_jobs::{JobId, Namespace};
use serde_json::json;
use storage_observability_test_support::observation::observe;
use storage_provider::maintenance::ExpirationRequest;
use storage_types::{
    DescribeTimeToLiveRequest, GetItemRequest, PutItemRequest, TimeToLiveStatus,
    UpdateTimeToLiveRequest, context::WrappedError as _, maintenance::StepResult,
};

use super::test_support::{ConformanceFixtures, TestStore, assert_dynamo_error_response_exact};

static FIXTURES: ConformanceFixtures = ConformanceFixtures::new();

#[tokio::test]
async fn given_saved_expiry_page_when_policy_changes_are_refused_then_candidates_and_progress_survive()
 {
    use storage_common::{TtlSweepPageCommand, TtlSweepPageInput};

    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        store.operations.update_time_to_live(serde_json::from_value(json!({
            "TableName": table, "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
        })).unwrap()).await.unwrap();
        super::gsi_lifecycle_tests::finish_backfill(&store, 1).await.unwrap();
        for (key, expiry) in [("a", "1"), ("b", "2"), ("c", "3"), ("live", "4102444800")] {
            store.operations.put_item(PutItemRequest::try_from(json!({
                "TableName": table, "Item": {"pk": {"S": key}, "ttl": {"N": expiry}}
            })).unwrap()).await.unwrap();
        }
        let cutoff = store.now();
        let policy = store.maintenance.read_ttl_sweep_policy(&table).await.unwrap().unwrap();
        let first = TtlSweepPageCommand::try_new(
            policy.clone(), TtlSweepPageInput::try_new("ttl", cutoff, 1, None).unwrap(), cutoff,
        ).unwrap();
        let page = store.maintenance.execute_ttl_sweep_page(first).await.unwrap();
        assert_eq!(page.deleted_items, 1);
        assert!(page.next_cursor.is_some());
        let before = store.maintenance.read_ttl_sweep_policy(&table).await.unwrap().unwrap();
        let original = storage_types::storage_serde::to_bytes(&before.config).unwrap();
        for (attribute, enabled, message) in [
            ("ttl", false, "Time to live has been modified multiple times within a fixed interval"),
            ("ttl", true, "Time to live has been modified multiple times within a fixed interval"),
            ("other", false, "TimeToLive is active on a different AttributeName: current AttributeName is ttl"),
        ] {
            let result = store.operations.update_time_to_live(serde_json::from_value(json!({
                "TableName": table, "TimeToLiveSpecification": {"AttributeName": attribute, "Enabled": enabled}
            })).unwrap()).await;
            let error = result.expect_err("policy change inside interval must fail");
            assert!(error.to_string().contains(message), "{error}");
            let after = store.maintenance.read_ttl_sweep_policy(&table).await.unwrap().unwrap();
            assert_eq!(after.target.history_id, before.target.history_id);
            assert_eq!(storage_types::storage_serde::to_bytes(&after.config).unwrap(), original);
        }
        // Resume the accepted page's exact cursor after every refusal. Both
        // remaining native candidates must still be discoverable and deleted.
        let command = TtlSweepPageCommand::try_new(
            before, TtlSweepPageInput::try_new("ttl", cutoff, 10, page.next_cursor).unwrap(), cutoff,
        ).unwrap();
        assert_eq!(store.maintenance.execute_ttl_sweep_page(command).await.unwrap().deleted_items, 2);
        for (key, present) in [("a", false), ("b", false), ("c", false), ("live", true)] {
            let item = store.operations.get_item(GetItemRequest::try_from(json!({
                "TableName": table, "Key": {"pk": {"S": key}}, "ConsistentRead": true
            })).unwrap()).await.unwrap();
            assert_eq!(item.item.is_some(), present, "item {key}");
        }
    }).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Business rule: TTL configuration changes are visible without hiding a live
// item.
#[tokio::test]
async fn given_table_with_item_when_ttl_is_enabled_then_disabled_then_state_and_item_are_exact() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        let item = json!({"pk": {"S": "customer-1"}, "ttl": {"N": "4102444800"}});
        let put = PutItemRequest::try_from(json!({
            "TableName": table.as_ref(), "Item": item
        }))
        .unwrap();
        store.operations.put_item(put).await.unwrap();

        for enabled in [true, false] {
            let update: UpdateTimeToLiveRequest = serde_json::from_value(json!({
                "TableName": table.as_ref(),
                "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": enabled}
            }))
            .unwrap();
            if !enabled {
                store.advance_time(std::time::Duration::from_millis(3_599_999));
                let Err(error) = store.operations.update_time_to_live(update.clone()).await else {
                    panic!("early TTL disable succeeded");
                };
                assert!(error.to_string().contains(
                    "Time to live has been modified multiple times within a fixed interval"
                ));
                store.advance_time(std::time::Duration::from_millis(1));
            }
            let changed = observe(store.operations.update_time_to_live(update)).await;
            changed.assert_no_warning_or_error();
            let span =
                changed.one_span_with("dynamo_operation", &[("operation", "UpdateTimeToLive")]);
            assert_eq!(span.fields.len(), 1);
            assert_eq!(
                serde_json::to_value(changed.result.unwrap()).unwrap(),
                json!({"TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": enabled}})
            );

            let described = observe(store.operations.describe_time_to_live(
                DescribeTimeToLiveRequest {
                    table_name: table.clone(),
                },
            ))
            .await;
            described.assert_no_warning_or_error();
            let span =
                described.one_span_with("dynamo_operation", &[("operation", "DescribeTimeToLive")]);
            assert_eq!(span.fields.len(), 1);
            let description = described.result.unwrap().time_to_live_description.unwrap();
            if enabled {
                assert_eq!(description.attribute_name.as_deref(), Some("ttl"));
                assert!(matches!(
                    description.time_to_live_status,
                    TimeToLiveStatus::Enabling | TimeToLiveStatus::Enabled
                ));
            } else {
                assert_eq!(description.attribute_name, None);
                assert_eq!(description.time_to_live_status, TimeToLiveStatus::Disabled);
            }

            let get = GetItemRequest::try_from(json!({
                "TableName": table.as_ref(),
                "Key": {"pk": {"S": "customer-1"}}
            }))
            .unwrap();
            let read = observe(store.operations.get_item(get)).await;
            read.assert_no_warning_or_error();
            assert_eq!(
                serde_json::to_value(read.result.unwrap()).unwrap(),
                json!({"Item": item})
            );
        }
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Business rule: replacing an expired item must leave the new live value
// readable.
#[tokio::test]
async fn given_expired_item_when_live_version_replaces_it_then_latest_item_is_readable() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        let update: UpdateTimeToLiveRequest = serde_json::from_value(json!({
            "TableName": table.as_ref(),
            "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
        }))
        .unwrap();
        let enabled = observe(store.operations.update_time_to_live(update)).await;
        enabled.assert_no_warning_or_error();
        let span = enabled.one_span_with("dynamo_operation", &[("operation", "UpdateTimeToLive")]);
        assert_eq!(span.fields.len(), 1);
        assert_eq!(
            serde_json::to_value(enabled.result.unwrap()).unwrap(),
            json!({
                "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
            })
        );

        let now_seconds = store.now().timestamp_millis() / 1_000;
        let expired = now_seconds - 60;
        let live = now_seconds + 60 * 60;
        let old_item = json!({
            "pk": {"S": "one"}, "ttl": {"N": expired.to_string()}, "value": {"S": "old"}
        });
        let new_item = json!({
            "pk": {"S": "one"}, "ttl": {"N": live.to_string()}, "value": {"S": "new"}
        });
        for item in [old_item, new_item.clone()] {
            let request = PutItemRequest::try_from(json!({
                "TableName": table.as_ref(), "Item": item
            }))
            .unwrap();
            let written = observe(store.operations.put_item(request)).await;
            written.assert_no_warning_or_error();
            let span = written.one_span_with("dynamo_operation", &[("operation", "PutItem")]);
            assert_eq!(span.fields.len(), 1);
            assert_eq!(
                serde_json::to_value(written.result.unwrap()).unwrap(),
                json!({})
            );
        }

        let request = GetItemRequest::try_from(json!({
            "TableName": table.as_ref(), "Key": {"pk": {"S": "one"}}
        }))
        .unwrap();
        let read = observe(store.operations.get_item(request)).await;
        read.assert_no_warning_or_error();
        let span = read.one_span_with("dynamo_operation", &[("operation", "GetItem")]);
        assert_eq!(span.fields.len(), 1);
        assert_eq!(
            serde_json::to_value(read.result.unwrap()).unwrap(),
            json!({"Item": new_item})
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Business and boundary rules: the sweep deletes a due item but preserves a
// live replacement.
#[tokio::test]
async fn given_expired_and_replaced_items_when_expiration_runs_then_only_expired_item_is_deleted() {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        let update: UpdateTimeToLiveRequest = serde_json::from_value(json!({
            "TableName": table.as_ref(),
            "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
        }))
        .unwrap();
        store.operations.update_time_to_live(update).await.unwrap();

        let now_seconds = store.now().timestamp_millis() / 1_000;
        let expired = (now_seconds - 60).to_string();
        let live = (now_seconds + 3_600).to_string();
        let due_item = json!({
            "pk": {"S": "due"}, "ttl": {"N": expired}, "value": {"S": "old"}
        });
        let new_item = json!({
            "pk": {"S": "replaced"}, "ttl": {"N": live}, "value": {"S": "new"}
        });
        for item in [
            due_item.clone(),
            json!({"pk": {"S": "replaced"}, "ttl": {"N": expired}, "value": {"S": "old"}}),
            new_item.clone(),
        ] {
            let put = PutItemRequest::try_from(json!({
                "TableName": table.as_ref(), "Item": item
            }))
            .unwrap();
            let written = observe(store.operations.put_item(put)).await;
            written.assert_no_warning_or_error();
            written.result.unwrap();
        }
        let due = GetItemRequest::try_from(json!({
            "TableName": table.as_ref(), "Key": {"pk": {"S": "due"}}
        }))
        .unwrap();
        let before = store.operations.get_item(due).await.unwrap();
        assert_eq!(
            serde_json::to_value(before).unwrap(),
            json!({"Item": due_item})
        );

        // check_ttl_expired_item_auto_deletion.py
        for filtered in [false, true] {
            let mut request = json!({"TableName":table,"ConsistentRead":true});
            if filtered {
                request["FilterExpression"] =
                    json!("attribute_not_exists(#expiry) OR #expiry > :now");
                request["ExpressionAttributeNames"] = json!({"#expiry":"ttl"});
                request["ExpressionAttributeValues"] =
                    json!({":now":{"N":now_seconds.to_string()}});
            }
            let page = store
                .operations
                .scan(storage_types::ScanRequest::try_from(request).unwrap())
                .await
                .unwrap();
            let body = serde_json::to_value(page).unwrap();
            let mut names: Vec<_> = body["Items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["pk"]["S"].as_str().unwrap())
                .collect();
            names.sort_unstable();
            if filtered {
                assert_eq!(names, ["replaced"]);
            } else {
                assert_eq!(names, ["due", "replaced"]);
            }
        }
        let request = ExpirationRequest {
            destination: Namespace::try_new("rewrite-conformance-expiration").unwrap(),
            job: JobId::from([8; 16]),
            fence: NonZeroU64::MIN,
            requested_cutoff: store.now(),
            candidate_limit: NonZeroUsize::new(16).unwrap(),
        };
        let mut complete = false;
        let mut advanced = 0;
        for _ in 0..16 {
            let step = observe(store.maintenance.advance_expiration(request.clone())).await;
            step.assert_no_warning_or_error();
            match step.result.unwrap() {
                StepResult::Advanced(()) => advanced += 1,
                StepResult::Complete => {
                    complete = true;
                    break;
                }
                StepResult::Superseded => panic!("expiration job lost its fence"),
            }
        }
        assert!(
            advanced > 0,
            "expiration sweep must advance through the due page"
        );
        assert!(complete, "expiration sweep must finish without waiting");

        for replay in [false, true] {
            if replay {
                let step = observe(store.maintenance.advance_expiration(request.clone())).await;
                step.assert_no_warning_or_error();
                step.result
                    .expect("completed expiration job can be replayed");
            }
            for (key, expected) in [
                ("due", json!({})),
                ("replaced", json!({"Item": new_item.clone()})),
            ] {
                let get = GetItemRequest::try_from(json!({
                    "TableName": table.as_ref(), "Key": {"pk": {"S": key}}
                }))
                .unwrap();
                let read = observe(store.operations.get_item(get)).await;
                read.assert_no_warning_or_error();
                let span = read.one_span_with("dynamo_operation", &[("operation", "GetItem")]);
                assert_eq!(span.fields.len(), 1);
                assert_eq!(
                    serde_json::to_value(read.result.unwrap()).unwrap(),
                    expected
                );
            }
        }
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Negative rule: the exact missing-table message comes from dynamo-conformance.
#[tokio::test]
async fn given_missing_table_when_ttl_is_described_then_aws_error_and_log_level_are_exact() {
    let case = FIXTURES.case(
        include_str!("../fixtures/describe_time_to_live_cases.jsonl"),
        "400/missing_table.json",
    );
    assert_eq!(case["operation"], "DescribeTimeToLive");
    let request: DescribeTimeToLiveRequest =
        serde_json::from_value(case["request"].clone()).unwrap();
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let observed = observe(store.operations.describe_time_to_live(request)).await;
        observed.assert_no_warning_or_error();
        let span =
            observed.one_span_with("dynamo_operation", &[("operation", "DescribeTimeToLive")]);
        assert_eq!(span.fields.len(), 1);
        assert_dynamo_error_response_exact(
            observed.result.unwrap_err(),
            axum::http::StatusCode::from_u16(case["expected"]["status"].as_u64().unwrap() as u16)
                .unwrap(),
            &case["expected"]["body"].to_string(),
        );
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

// Business rule: a bounded direct sweep deletes only current expired values;
// stale cursor and policy commands cannot make further changes.
#[tokio::test]
async fn given_recreated_table_with_same_ttl_generation_when_old_sweep_runs_then_new_items_survive()
{
    use storage_common::{TtlSweepPageCommand, TtlSweepPageInput};

    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = super::test_support::unique_table_name();
        let mut stale = None;
        for incarnation in 0..2 {
            store.create_hash_table(table.clone()).await;
            store.operations.update_time_to_live(serde_json::from_value(json!({
                "TableName": table, "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
            })).unwrap()).await.unwrap();
            let policy = store.maintenance.read_ttl_sweep_policy(&table).await.unwrap().unwrap();
            let command = TtlSweepPageCommand::try_new(policy, TtlSweepPageInput::try_new("ttl", store.now(), 10, None).unwrap(), store.now()).unwrap();
            if incarnation == 0 {
                stale = Some(command);
                store.operations.delete_table(storage_types::DeleteTableRequest { table_name: table.clone() }).await.unwrap();
                continue;
            }
            store.operations.put_item(PutItemRequest::try_from(json!({
                "TableName": table, "Item": {"pk": {"S": "new"}, "ttl": {"N": "1"}}
            })).unwrap()).await.unwrap();
            let stale = stale.take().unwrap();
            assert!(stale.expected_policy_generation == command.expected_policy_generation);
            assert_ne!(stale.target.history_id, command.target.history_id);
            let stale: TtlSweepPageCommand = serde_json::from_slice(&serde_json::to_vec(&stale).unwrap()).unwrap();
            let error = store.maintenance.execute_ttl_sweep_page(stale).await.err().expect("old table ID must be rejected");
            assert!(matches!(error.to_enum(), storage_types::StorageEnum::ConditionalCheckFailed));
            let item = store.operations.get_item(GetItemRequest::try_from(json!({"TableName": table, "Key": {"pk": {"S": "new"}}})).unwrap()).await.unwrap();
            assert!(item.item.is_some(), "stale command deleted a replacement-table item");
            let page = store.maintenance.execute_ttl_sweep_page(command).await.unwrap();
            assert_eq!(page.deleted_items, 1, "fresh accepted ID must remain usable");
        }
    }).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn direct_ttl_sweep_pages_and_rejects_stale_commands() {
    use storage_common::{TtlSweepPageCommand, TtlSweepPageInput};

    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        let update = serde_json::from_value(json!({
            "TableName": table.as_ref(),
            "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
        }))
        .unwrap();
        store.operations.update_time_to_live(update).await.unwrap();
        let cutoff = store.now();
        for (key, ttl) in [("a", 1), ("b", 2), ("c", 3), ("live", 4102444800i64)] {
            store
                .operations
                .put_item(
                    PutItemRequest::try_from(json!({
                        "TableName": table.as_ref(),
                        "Item": {"pk": {"S": key}, "ttl": {"N": ttl.to_string()}}
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
        }
        let config = store
            .maintenance
            .read_ttl_sweep_policy(&table)
            .await
            .unwrap()
            .unwrap();
        let first = TtlSweepPageCommand::try_new(
            config.clone(),
            TtlSweepPageInput::try_new("ttl".to_owned(), cutoff, 1, None).unwrap(),
            cutoff,
        )
        .unwrap();
        let page = store
            .maintenance
            .execute_ttl_sweep_page(first.clone())
            .await
            .unwrap();
        assert_eq!(page.deleted_items, 1);
        assert!(page.next_cursor.is_some());
        let stale = store
            .maintenance
            .execute_ttl_sweep_page(first.clone())
            .await;
        let Err(error) = stale else {
            panic!("stale TTL command succeeded");
        };
        assert!(matches!(
            error.to_enum(),
            storage_types::StorageEnum::ConditionalCheckFailed
        ));
        let mut cursor = page.next_cursor;
        let mut deleted = page.deleted_items;
        while let Some(next) = cursor {
            let command = TtlSweepPageCommand::try_new(
                config.clone(),
                TtlSweepPageInput::try_new("ttl".to_owned(), cutoff, 1, Some(next)).unwrap(),
                cutoff,
            )
            .unwrap();
            let page = store
                .maintenance
                .execute_ttl_sweep_request(storage_common::TtlSweepRequest {
                    table_name: command.target.table_name,
                    input: command.input,
                })
                .await
                .unwrap();
            deleted += page.deleted_items;
            cursor = page.next_cursor;
        }
        assert_eq!(deleted, 3);
        for _ in 0..2 {
            let previous = store
                .maintenance
                .read_ttl_sweep_policy(&table)
                .await
                .unwrap()
                .unwrap();
            let empty = store
                .maintenance
                .execute_ttl_sweep_request(storage_common::TtlSweepRequest {
                    table_name: table.clone(),
                    input: TtlSweepPageInput::try_new("ttl", cutoff, 1, None).unwrap(),
                })
                .await
                .unwrap();
            assert_eq!(empty.deleted_items, 0);
            assert!(empty.next_cursor.is_none());
            let next = store
                .maintenance
                .read_ttl_sweep_policy(&table)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                next.config.checkpoint.revision,
                previous.config.checkpoint.revision.checked_next().unwrap()
            );
            assert!(next.config.checkpoint.cursor.is_none());
            assert_ne!(
                storage_types::storage_serde::to_bytes(&previous.config.checkpoint).unwrap(),
                storage_types::storage_serde::to_bytes(&next.config.checkpoint).unwrap()
            );
        }
        for key in ["a", "b", "c", "live"] {
            let response = store
                .operations
                .get_item(
                    GetItemRequest::try_from(json!({
                        "TableName": table.as_ref(), "Key": {"pk": {"S": key}}
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.item.is_some(), key == "live");
        }
        store.advance_time(std::time::Duration::from_secs(3600));
        let disable = serde_json::from_value(json!({
            "TableName": table.as_ref(),
            "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": false}
        }))
        .unwrap();
        store.operations.update_time_to_live(disable).await.unwrap();
        let stale = store.maintenance.execute_ttl_sweep_page(first).await;
        let Err(error) = stale else {
            panic!("stale TTL command succeeded");
        };
        assert!(matches!(
            error.to_enum(),
            storage_types::StorageEnum::ConditionalCheckFailed
        ));
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn given_ttl_metadata_named_customer_keys_when_items_are_written_then_queries_and_expiration_work()
 {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        for key_name in ["__aux_ttl_key", "--aux-ttl-key"] {
            let table = super::test_support::unique_table_name();
            store.operations.create_table(serde_json::from_value(json!({
                "TableName": table, "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": key_name, "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": key_name, "KeyType": "HASH"}]
            })).unwrap()).await.unwrap();
            store.operations.update_time_to_live(serde_json::from_value(json!({
                "TableName": table, "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
            })).unwrap()).await.unwrap();
            let item = json!({key_name: {"S": "due"}, "ttl": {"N": "1"}});
            store.operations.put_item(PutItemRequest::try_from(json!({
                "TableName": table, "Item": item
            })).unwrap()).await.unwrap();
            let key = json!({key_name: {"S": "due"}});
            let read = store.operations.get_item(GetItemRequest::try_from(json!({
                "TableName": table, "Key": key
            })).unwrap()).await.unwrap();
            assert_eq!(serde_json::to_value(read).unwrap(), json!({"Item": item}));
            let query = store.operations.query(storage_types::QueryRequest::try_from(json!({
                "TableName": table, "KeyConditionExpression": "#key = :value",
                "ExpressionAttributeNames": {"#key": key_name},
                "ExpressionAttributeValues": {":value": {"S": "due"}}
            })).unwrap()).await.unwrap();
            assert_eq!(serde_json::to_value(query).unwrap()["Items"], json!([item]));
            let page = store.maintenance.execute_ttl_sweep_request(storage_common::TtlSweepRequest {
                table_name: table.clone(),
                input: storage_common::TtlSweepPageInput::try_new("ttl", store.now(), 10, None).unwrap(),
            }).await.unwrap();
            assert_eq!(page.deleted_items, 1);
            let read = store.operations.get_item(GetItemRequest::try_from(json!({
                "TableName": table, "Key": key
            })).unwrap()).await.unwrap();
            assert_eq!(serde_json::to_value(read).unwrap(), json!({}));
        }
    }).catch_unwind().await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}

#[tokio::test]
async fn given_ttl_reenabled_before_old_index_is_reclaimed_when_reclaimed_then_new_rows_still_expire()
 {
    let store = TestStore::new().await;
    let outcome = AssertUnwindSafe(async {
        let table = store.create_standard_table().await;
        let policy = |attribute: &str, enabled: bool| -> UpdateTimeToLiveRequest {
            serde_json::from_value(json!({
                "TableName": table.as_ref(),
                "TimeToLiveSpecification": {"AttributeName": attribute, "Enabled": enabled}
            }))
            .unwrap()
        };
        let put = |item: serde_json::Value| {
            PutItemRequest::try_from(json!({"TableName": table.as_ref(), "Item": item})).unwrap()
        };
        // A valid number that is not whole seconds, under the second policy.
        store
            .operations
            .put_item(put(json!({
                "pk": {"S": "fraction"}, "first": {"N": "1"}, "second": {"N": "100.5"}
            })))
            .await
            .unwrap();
        store
            .operations
            .update_time_to_live(policy("first", true))
            .await
            .unwrap();
        super::gsi_lifecycle_tests::finish_backfill(&store, 8)
            .await
            .unwrap();
        store.advance_time(std::time::Duration::from_secs(3600));
        store
            .operations
            .update_time_to_live(policy("first", false))
            .await
            .unwrap();
        store.advance_time(std::time::Duration::from_secs(3600));
        store
            .operations
            .update_time_to_live(policy("second", true))
            .await
            .unwrap();
        super::gsi_lifecycle_tests::finish_backfill(&store, 8)
            .await
            .unwrap();
        store
            .operations
            .put_item(put(json!({"pk": {"S": "due"}, "second": {"N": "1"}})))
            .await
            .unwrap();
        // The first policy's index is retired only now.
        let mut reclaimed = false;
        for _ in 0..200 {
            if store.maintenance.reclaim_table_page().await.unwrap()
                == storage_provider::TableReclaimStep::Complete
            {
                reclaimed = true;
                break;
            }
        }
        assert!(reclaimed);
        let swept = store
            .maintenance
            .execute_ttl_sweep_request(storage_common::TtlSweepRequest {
                table_name: table.clone(),
                input: storage_common::TtlSweepPageInput::try_new("second", store.now(), 10, None)
                    .unwrap(),
            })
            .await
            .unwrap();
        assert_eq!(swept.deleted_items, 1);
        assert!(swept.next_cursor.is_none());
        for (key, present) in [("fraction", true), ("due", false)] {
            let item = store
                .operations
                .get_item(
                    GetItemRequest::try_from(json!({
                        "TableName": table.as_ref(), "Key": {"pk": {"S": key}},
                        "ConsistentRead": true
                    }))
                    .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(item.item.is_some(), present, "item {key}");
        }
    })
    .catch_unwind()
    .await;
    store.finish().await;
    if let Err(panic) = outcome {
        resume_unwind(panic);
    }
}
