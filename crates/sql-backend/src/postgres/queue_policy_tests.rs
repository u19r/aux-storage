//! Specular MC-2: a receive never applies an old queue policy to a newer
//! message, although each Postgres statement has its own snapshot.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use futures::future::BoxFuture;
use queue_provider::{QueueOperations as _, SendMessageRequest, queue_message_for_send};
use storage_types::{AttemptDeadlines, Clock, StorageError, StorageResult, TimestampMillis};
use tokio::sync::Notify;

use crate::{SqlFaultCall, SqlFaultProbe, SqlStore, SqlWaveStatement, postgres::PostgresBackend};

struct At(TimestampMillis);

impl Clock for At {
    fn now(&self) -> TimestampMillis {
        self.0
    }
}

/// Holds one wave that reads due messages.
#[derive(Default)]
struct HoldClaim {
    armed: AtomicBool,
    held: Notify,
    release: Notify,
}

impl SqlFaultProbe for HoldClaim {
    fn fail(&self, _call: SqlFaultCall<'_>) -> Option<StorageError> {
        None
    }

    fn before_wave<'a>(
        &'a self,
        statements: &'a [SqlWaveStatement<'a>],
    ) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            if statements
                .iter()
                .any(|statement| statement.sql.contains("CASE WHEN created_at >"))
                && self.armed.swap(false, Ordering::SeqCst)
            {
                self.held.notify_one();
                self.release.notified().await;
            }
            Ok(())
        })
    }
}

async fn open(dsn: &str, clock: Arc<At>, probe: Arc<HoldClaim>) -> SqlStore<PostgresBackend> {
    let backend = PostgresBackend::initialize(dsn, 8, false, AttemptDeadlines::default())
        .await
        .unwrap()
        .with_fault_probe(probe);
    SqlStore::initialize_schema(backend, storage_types::InitialStreamLineages::ONE, false)
        .await
        .unwrap()
        .with_clock(clock)
}

#[tokio::test]
#[ignore = "requires TEST_POSTGRES_DSN"]
async fn given_cold_catalog_read_when_policy_and_message_commit_then_new_lease_applies() {
    let base = std::env::var("TEST_POSTGRES_DSN").expect("TEST_POSTGRES_DSN");
    let (dsn, schema) = super::test_schema::isolated_test_dsn(&base, "queue_policy");
    super::test_schema::create_test_schema(&base, &schema)
        .await
        .unwrap();
    let clock = Arc::new(At(TimestampMillis::now()));
    let probe = Arc::new(HoldClaim::default());
    let cold = open(&dsn, clock.clone(), probe.clone()).await;
    let other = open(&dsn, clock.clone(), Arc::default()).await;
    let attributes =
        |seconds: &str| HashMap::from([("VisibilityTimeout".to_owned(), seconds.to_owned())]);
    let url = other
        .create_queue(queue_provider::Queue {
            queue_name: "policy".to_owned(),
            queue_url: "http://localhost/queue/policy".to_owned(),
            attributes: attributes("0"),
            created_at: clock.now(),
            ..Default::default()
        })
        .await
        .unwrap()
        .queue_url;
    probe.armed.store(true, Ordering::SeqCst);
    let change = async {
        tokio::time::timeout(std::time::Duration::from_secs(20), probe.held.notified())
            .await
            .expect("the receive reads due messages");
        other
            .set_queue_attributes(&url, attributes("4"))
            .await
            .unwrap();
        other
            .send_message(queue_message_for_send(
                SendMessageRequest {
                    queue_url: url.clone(),
                    message_body: "new".to_owned(),
                    ..Default::default()
                },
                clock.now(),
            ))
            .await
            .unwrap();
        probe.release.notify_one();
    };
    let (first, ()) = tokio::join!(cold.receive_messages(&url, 1, None, None), change);
    assert_eq!(first.unwrap().messages.len(), 1);
    let second = other.receive_messages(&url, 1, None, None).await.unwrap();
    assert!(
        second.messages.is_empty(),
        "the new policy hides it for 4 s"
    );
    drop((cold, other));
    let (client, connection) = tokio_postgres::connect(&base, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(connection);
    client
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
}
