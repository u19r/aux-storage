use std::time::Duration;

use execution_provider::{
    execution_port::{ExecutionAttempt as _, ExecutionPort as _, ExecutionWrite},
    namespace::NamespaceId,
};
use storage_common::wake::WakeSlot;
use storage_types::{AttemptMode, AttemptPlan, DeadlineClass, InitialStreamLineages, WakeFamily};

use super::{FoundationDbBackend, FoundationDbOptions};
use crate::{KvAttempt as _, KvBackend as _, KvStore};

async fn open_store(namespace: &str) -> KvStore<FoundationDbBackend> {
    let cluster = std::env::var("TEST_FDB_CLUSTER_FILE").expect("run just test-fdb-owned");
    let backend = FoundationDbBackend::initialize(FoundationDbOptions {
        cluster_file: Some(&cluster),
        subspace_prefix: Some(namespace.as_bytes()),
        ..Default::default()
    })
    .await
    .unwrap();
    KvStore::initialize_format(backend, InitialStreamLineages::ONE)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
async fn changes_wake_only_the_matching_family_on_another_store() {
    let namespace = storage_types::ambient::uuid_v4().to_string();
    let writer = open_store(&namespace).await;
    let reader = open_store(&namespace).await;
    let executions = reader.backend.wake_board(WakeFamily::Execution).unwrap();
    let queues = reader.backend.wake_board(WakeFamily::Queue).unwrap();
    let execution = WakeSlot::from_index(WakeFamily::Execution, 7).unwrap();
    let queue = WakeSlot::from_index(WakeFamily::Queue, 7).unwrap();
    let mut changes = executions.subscribe(execution);
    let mut queue_changes = queues.subscribe(queue);
    let _execution_interest = executions.register(execution);
    let _queue_interest = queues.register(queue);

    tokio::time::timeout(Duration::from_secs(10), async {
        changes.wait_for(|mark| mark.watched()).await.unwrap();
        queue_changes.wait_for(|mark| mark.watched()).await.unwrap();
        // A namespace clear can invalidate a global hint. The next writer
        // must still reach the same subscriber after the watch rearms.
        for write in [
            ExecutionWrite::TouchWake(execution),
            ExecutionWrite::ClearNamespace(NamespaceId(1)),
            ExecutionWrite::TouchWake(execution),
        ] {
            let before = changes.borrow().generation;
            write_execution(&writer, write).await;
            changes
                .wait_for(|mark| mark.watched() && mark.generation > before)
                .await
                .unwrap();
        }
        assert!(!queue_changes.has_changed().unwrap());

        let before = queue_changes.borrow().generation;
        publish_queue(&writer, crate::queue::key_layout::wake_key(queue.index())).await;
        queue_changes
            .wait_for(|mark| mark.watched() && mark.generation > before)
            .await
            .unwrap();
        assert!(!changes.has_changed().unwrap());
    })
    .await
    .expect("both watches must arm and rearm independently");
    drop(reader);
    writer.backend.delete_namespace_keys().await.unwrap();
}

async fn write_execution(writer: &KvStore<FoundationDbBackend>, write: ExecutionWrite) {
    let plan = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write);
    writer
        .with_attempt(
            plan.start(writer.backend.attempt_deadlines()),
            move |attempt| Box::pin(async move { attempt.stage_writes(vec![write]) }),
        )
        .await
        .unwrap();
}

async fn publish_queue(writer: &KvStore<FoundationDbBackend>, key: Vec<u8>) {
    let plan = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Write);
    writer
        .backend
        .with_attempt(
            plan.start(writer.backend.attempt_deadlines()),
            move |attempt| {
                Box::pin(
                    async move { attempt.native_stage_versionstamped_value(key, vec![0; 10], 0) },
                )
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
async fn execution_watch_survives_a_gap_but_does_not_rearm_without_interest() {
    let namespace = storage_types::ambient::uuid_v4().to_string();
    let writer = open_store(&namespace).await;
    let reader = open_store(&namespace).await;
    let board = reader.backend.wake_board(WakeFamily::Execution).unwrap();
    let slot = WakeSlot::execution_owner(7);
    let output = WakeSlot::execution_output(7);
    let mut inbox = board.subscribe(slot);
    let mut completions = board.subscribe(output);
    tokio::time::timeout(Duration::from_secs(10), async {
        let first = board.register(slot);
        inbox.wait_for(|m| m.watched()).await.unwrap();
        let generation = inbox.borrow().generation;
        drop(first);
        // Arming a different slot forces a full pass through the feed.
        let _output = board.register(output);
        completions.wait_for(|m| m.watched()).await.unwrap();
        assert_eq!(inbox.borrow().generation, generation);
        assert!(inbox.borrow().watched());
        assert!(!board.has_interest(slot));
        write_execution(&writer, ExecutionWrite::TouchWake(slot)).await;
        inbox.wait_for(|m| !m.watched()).await.unwrap();
        let before = completions.borrow().generation;
        write_execution(&writer, ExecutionWrite::TouchWake(output)).await;
        completions
            .wait_for(|m| m.watched() && m.generation > before)
            .await
            .unwrap();
        assert!(!inbox.borrow().watched());
        let _next = board.register(slot);
        inbox.wait_for(|m| m.watched()).await.unwrap();
        let before = inbox.borrow().generation;
        write_execution(&writer, ExecutionWrite::TouchWake(slot)).await;
        inbox
            .wait_for(|m| m.watched() && m.generation > before)
            .await
            .unwrap();
    })
    .await
    .expect("inbox watch must be reusable after an idle change");
    drop(reader);
    writer.backend.delete_namespace_keys().await.unwrap();
}
