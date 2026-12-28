use execution_sdk::test_support::run_handler_programs;

use crate::{
    DatabaseManager,
    execution::{ExecutionConfig, open},
};

#[tokio::test(flavor = "multi_thread")]
async fn given_a_native_store_when_execution_opens_then_programs_run_in_process() {
    let database = DatabaseManager::new_for_test().await.unwrap();
    let executions = open(&database, ExecutionConfig::default()).await.unwrap();
    run_handler_programs(executions.as_ref()).await;
    executions.shutdown().await;
}
