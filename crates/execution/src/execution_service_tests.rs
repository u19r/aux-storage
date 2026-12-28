use crate::test_support::{single_slot_service, sqlite_port};

#[tokio::test]
async fn given_stopped_service_when_workers_start_then_no_runner_exists() {
    let root = tempfile::tempdir().unwrap();
    let service = single_slot_service(sqlite_port(&root).await).await;
    service.shutdown().await;
    // A request that was in flight during shutdown reaches this call late.
    service.start_workers();
    assert!(service.runner.get().is_none());
}
