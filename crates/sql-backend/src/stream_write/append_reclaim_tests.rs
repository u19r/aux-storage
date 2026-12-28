#[tokio::test]
async fn given_deleted_table_when_id_history_is_reclaimed_then_only_deleted_incarnation_entries_and_feed_references_are_removed()
 {
    let store = crate::SqlStore::initialize_schema(
        crate::sqlite::SqliteBackend::initialize(
            ":memory:",
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .unwrap(),
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    storage_provider::table_reclaim_test_support::qualify_table_history_reclaim(&store).await;
}

#[tokio::test]
async fn given_external_cleanup_requirement_when_name_is_reused_then_native_finalization_waits() {
    let store = crate::SqlStore::initialize_schema(
        crate::sqlite::SqliteBackend::initialize(
            ":memory:",
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .unwrap(),
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    storage_provider::table_reclaim_test_support::qualify_external_cleanup_fence(&store).await;
}

#[tokio::test]
async fn given_unmatched_stamp_when_storing_barrier_then_conflict_on_every_cause() {
    let store = crate::SqlStore::initialize_schema(
        crate::sqlite::SqliteBackend::initialize(
            ":memory:",
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .unwrap(),
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    storage_provider::table_reclaim_test_support::qualify_external_cleanup_barrier_misses(&store)
        .await;
}

#[tokio::test]
async fn given_forever_table_when_system_trim_runs_then_table_entries_survive_and_feed_resumes() {
    let store = crate::SqlStore::initialize_schema(
        crate::sqlite::SqliteBackend::initialize(
            ":memory:",
            storage_types::AttemptDeadlines::default(),
        )
        .await
        .unwrap(),
        storage_types::InitialStreamLineages::ONE,
        true,
    )
    .await
    .unwrap();
    storage_provider::table_reclaim_test_support::qualify_system_trim(&store).await;
}
