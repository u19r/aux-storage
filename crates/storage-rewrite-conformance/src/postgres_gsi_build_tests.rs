//! TTL source-row locking during protected metadata fills.

use std::sync::Arc;

use anyhow::Context as _;
use serde_json::json;

use super::{
    gsi_workflow_tests::{build_request, table_request},
    native_census_test_support::NativeCensus,
    test_support::TestStore,
};

#[tokio::test]
#[ignore = "requires Postgres"]
async fn given_ttl_fill_page_when_writer_puts_then_page_takes_no_exclusive_catalog_lock()
-> anyhow::Result<()> {
    let census = NativeCensus::new();
    let store = TestStore::new_with_census(Arc::clone(&census)).await;
    let outcome =
        async {
            let table = "ttl_fill_locks";
            let mut request = table_request(table);
            request.global_secondary_indexes = None;
            store.operations.create_table(request).await?;
            for key in ["a", "b", "c"] {
                store.operations.put_item(storage_types::PutItemRequest::try_from(json!({
                "TableName": table, "Item": {"pk": {"S": key}, "ttl": {"N": "4102444800"}}
            })).map_err(anyhow::Error::msg)?).await?;
            }
            store.operations.update_time_to_live(serde_json::from_value(json!({
            "TableName": table, "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
        }))?).await?;
            census.reset();
            let held = census.hold(|wave| wave.sql_contains("SET __aux_ttl_epoch"));
            let repository = Arc::clone(&store.maintenance);
            let worker =
                tokio::spawn(async move { repository.advance_gsi_build(build_request(1)).await });
            held.reached().await;
            let write = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                store.operations.put_item(
                    storage_types::PutItemRequest::try_from(
                        json!({"TableName": table, "Item": {"pk": {"S": "z"}}}),
                    )
                    .map_err(anyhow::Error::msg)?,
                ),
            )
            .await;
            held.release();
            let page = worker
                .await?
                .map_err(|error| anyhow::anyhow!("fill page: {:?}", error.as_ref()))?;
            anyhow::ensure!(matches!(
                page,
                storage_types::maintenance::StepResult::Advanced(())
            ));
            write.context("an ordinary write waited for a TTL fill page")??;
            let fill = census.snapshot();
            eprintln!("RP2 TTL fill page and concurrent PutItem: {fill}");
            anyhow::ensure!(
                fill.locks.advisory_catalog_exclusive == 0 && fill.locks.for_update >= 1,
                "a fill page took the exclusive catalog lock"
            );
            let mut exclusive_steps = 0;
            for _ in 0..16 {
                census.reset();
                let step = store
                    .maintenance
                    .advance_gsi_build(build_request(1))
                    .await
                    .map_err(|error| anyhow::anyhow!("TTL step: {:?}", error.as_ref()))?;
                let counts = census.snapshot();
                eprintln!("RP2 TTL step: {counts}");
                if counts.locks.advisory_catalog_exclusive > 0 {
                    // The completing page still issues its FOR UPDATE scan, but
                    // it returns no rows, so no row lock precedes the exclusive
                    // lock.
                    anyhow::ensure!(
                        !counts.touched_written.contains("item"),
                        "a page with row locks took the exclusive catalog lock"
                    );
                    exclusive_steps += 1;
                }
                if matches!(step, storage_types::maintenance::StepResult::Complete) {
                    break;
                }
            }
            anyhow::ensure!(
                exclusive_steps == 2,
                "only the empty phase change and the activation take the exclusive lock: \
                 {exclusive_steps}"
            );
            let description = store
                .operations
                .describe_time_to_live(storage_types::DescribeTimeToLiveRequest {
                    table_name: storage_types::TableName::new(table),
                })
                .await?;
            anyhow::ensure!(
                description
                    .time_to_live_description
                    .unwrap()
                    .time_to_live_status
                    == storage_types::TimeToLiveStatus::Enabled
            );
            Ok(())
        }
        .await;
    store.finish().await;
    outcome
}
