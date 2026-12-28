use std::sync::Arc;

use bytes::Bytes;
use execution_provider::{
    execution_id::{ExecutionId, PendingId, RoutingKey},
    execution_port::{
        ExecutionAttempt, ExecutionKey, ExecutionPart, ExecutionPort, ExecutionRead, ExecutionWrite,
    },
    namespace::NamespaceId,
};
use storage_types::{AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass, ReadProtection};

use crate::{SqlStore, postgres::PostgresBackend};

#[tokio::test]
#[ignore = "requires owned TEST_POSTGRES_DSN"]
async fn competing_execution_creators_see_one_record_and_all_inbound_rows() {
    let dsn = std::env::var("TEST_POSTGRES_DSN").unwrap();
    let (admin, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let schema = format!("execution_{}", uuid::Uuid::new_v4().simple());
    admin
        .batch_execute(&format!("CREATE SCHEMA {schema}"))
        .await
        .unwrap();
    let separator = if dsn.contains('?') { '&' } else { '?' };
    let backend = PostgresBackend::initialize(
        &format!("{dsn}{separator}options=-csearch_path%3D{schema}"),
        8,
        false,
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let store = Arc::new(
        SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::ONE, false)
            .await
            .unwrap(),
    );
    let id = ExecutionId {
        routing: RoutingKey(1),
        uuid: [2; 16],
    };
    let ns = NamespaceId(1);
    let record = move || ExecutionKey::Invocation(ns, PendingId::Known(id), ExecutionPart::Record);
    let request = || {
        AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction)
            .start(AttemptDeadlines::default())
    };
    let mut workers = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(8));
    for index in 0..8u8 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        workers.spawn(async move {
            barrier.wait().await;
            ExecutionPort::with_committed_attempt(&*store, request(), move |attempt| {
                Box::pin(async move {
                    let rows = attempt
                        .load_wave(&[
                            ExecutionRead::Record(record(), ReadProtection::Conflict),
                            ExecutionRead::Inbound(ns, id, ReadProtection::Conflict),
                        ])
                        .await?;
                    let created = rows.0[0].is_empty();
                    let mut writes = vec![ExecutionWrite::Put(
                        ExecutionKey::Inbound(ns, id, None),
                        Bytes::from(vec![index]),
                    )];
                    if created {
                        writes.push(ExecutionWrite::Put(record(), Bytes::from(vec![index])));
                    }
                    attempt.stage_writes(writes)?;
                    Ok((created, rows.0[1].len() / 2))
                })
            })
            .await
            .unwrap()
        });
    }
    let mut counts = Vec::new();
    let mut stamps = std::collections::BTreeSet::new();
    let mut created = 0;
    while let Some(worker) = workers.join_next().await {
        let ((new, count), commit) = worker.unwrap();
        created += usize::from(new);
        counts.push(count);
        assert!(stamps.insert(commit.versionstamp.unwrap()));
    }
    counts.sort_unstable();
    assert_eq!(created, 1);
    assert_eq!(counts, (0..8).collect::<Vec<_>>());
    // A stale scan can give two independent connections the same Ready
    // stamp. Only the transaction that actually locks it may remove it.
    let ready = move || ExecutionKey::Ready(ns, id.routing.shard(), Some([7; 12]));
    ExecutionPort::with_attempt(&*store, request(), move |attempt| {
        Box::pin(async move {
            attempt.stage_writes(vec![ExecutionWrite::Put(
                ready(),
                Bytes::from_static(b"ready"),
            )])
        })
    })
    .await
    .unwrap();
    let mut claims = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    for _ in 0..2 {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        claims.spawn(async move {
            barrier.wait().await;
            ExecutionPort::with_attempt(&*store, request(), move |attempt| {
                Box::pin(async move {
                    let rows = attempt
                        .load_wave(&[
                            ExecutionRead::Record(ready(), ReadProtection::Snapshot),
                            ExecutionRead::Record(record(), ReadProtection::Conflict),
                        ])
                        .await?;
                    if rows.0[0].is_empty() {
                        return Ok(false);
                    }
                    attempt.stage_writes(vec![ExecutionWrite::Delete(ready())])?;
                    Ok(true)
                })
            })
            .await
            .unwrap()
        });
    }
    let first = claims.join_next().await.unwrap().unwrap();
    let second = claims.join_next().await.unwrap().unwrap();
    assert_ne!(first, second);
    drop(store);
    admin
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .await
        .unwrap();
    drop(admin);
    task.await.unwrap().unwrap();
}
