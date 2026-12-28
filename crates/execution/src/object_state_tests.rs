use std::sync::Arc;

use execution_provider::{
    constants::{EAGER_STATE_BYTES, MAX_ENTRY_BYTES},
    execution_port::{
        ExecutionAttempt, ExecutionKey, ExecutionPort, ExecutionRead, ExecutionWrite,
    },
    limiter::ObjectAddress,
    namespace::NamespaceId,
    service_definition::ServiceName,
    wire::{Frame, ProtocolFault},
};
use storage_types::{AttemptDeadlines, AttemptMode, AttemptPlan, DeadlineClass};

/// Every provider applies the same limits, so an oversized key list always
/// reaches the frame that pauses the execution.
pub(super) async fn given_state_at_the_limits_when_read_then_providers_agree<
    P: ExecutionPort + 'static,
>(
    port: Arc<P>,
) {
    let object = |key: &str| ObjectAddress {
        namespace: NamespaceId(1),
        scope: None,
        service: ServiceName::parse("Echo".into()).unwrap(),
        key: key.into(),
    };
    let full = object("full");
    let name = bytes::Bytes::from_static(b"name");
    let value = bytes::Bytes::from(vec![b'x'; EAGER_STATE_BYTES - name.len()]);
    put_state(&port, &full, vec![(name.clone(), value.clone())]).await;
    let eager = read(&port, ExecutionRead::ObjectState(full.clone())).await;
    assert!(eager == [name.clone(), value], "a full page is not partial");
    let over = bytes::Bytes::from(vec![b'x'; EAGER_STATE_BYTES - name.len() + 1]);
    put_state(&port, &full, vec![(name, over)]).await;
    let eager = read(&port, ExecutionRead::ObjectState(full)).await;
    assert!(eager == [bytes::Bytes::new()], "one byte more is partial");

    let listed = object("listed");
    let names: Vec<_> = (0..MAX_ENTRY_BYTES / 1800 + 1)
        .map(|index| bytes::Bytes::from(format!("{index:0>1800}")))
        .collect();
    for page in names.chunks(400) {
        let rows = page
            .iter()
            .map(|name| (name.clone(), bytes::Bytes::from_static(b"v")))
            .collect();
        put_state(&port, &listed, rows).await;
    }
    let keys = read(&port, ExecutionRead::StateKeys(listed)).await;
    assert!(keys == names);
    assert!(matches!(
        Frame::state_keys(1, keys),
        Err(ProtocolFault::OversizedFrame)
    ));
}

async fn put_state<P: ExecutionPort + 'static>(
    port: &Arc<P>,
    object: &ObjectAddress,
    rows: Vec<(bytes::Bytes, bytes::Bytes)>,
) {
    let writes = rows
        .into_iter()
        .map(|(name, value)| ExecutionWrite::Put(ExecutionKey::State(object.clone(), name), value))
        .collect();
    let request = AttemptPlan::new(AttemptMode::ReadWrite, DeadlineClass::Transaction)
        .start(AttemptDeadlines::default());
    port.with_attempt(request, move |attempt| {
        Box::pin(async move { attempt.stage_writes(writes) })
    })
    .await
    .unwrap();
}

async fn read<P: ExecutionPort + 'static>(port: &Arc<P>, read: ExecutionRead) -> Vec<bytes::Bytes> {
    let request = AttemptPlan::new(AttemptMode::ReadOnly, DeadlineClass::Transaction)
        .start(AttemptDeadlines::default());
    port.with_attempt(request, move |attempt| {
        Box::pin(async move { attempt.load_wave(&[read]).await })
    })
    .await
    .unwrap()
    .0
    .remove(0)
}

#[tokio::test]
async fn given_sqlite_state_at_the_limits_when_read_then_limits_match_other_providers() {
    let root = tempfile::tempdir().unwrap();
    let port = crate::test_support::sqlite_port(&root).await;
    given_state_at_the_limits_when_read_then_providers_agree(port).await;
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_state_at_the_limits_when_read_then_limits_match_other_providers() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = super::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(given_state_at_the_limits_when_read_then_providers_agree(
        port,
    ));
    cleanup(&runtime);
}
