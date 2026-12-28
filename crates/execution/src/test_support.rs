use std::sync::Arc;

use execution_provider::{execution_port::ExecutionPort, execution_store::ExecutionStore};
use storage_types::AttemptDeadlines;

pub(crate) async fn sqlite_port(root: &tempfile::TempDir) -> Arc<impl ExecutionPort + 'static> {
    let backend = sql_backend::sqlite::SqliteBackend::initialize(
        root.path()
            .join("execution.db")
            .to_string_lossy()
            .into_owned(),
        AttemptDeadlines::default(),
    )
    .await
    .unwrap();
    let port = sql_backend::SqlStore::initialize_schema(
        backend,
        storage_types::InitialStreamLineages::FOUR,
        false,
    )
    .await
    .unwrap();
    Arc::new(port)
}

pub(crate) async fn single_slot_service<P: ExecutionPort + 'static>(
    port: Arc<P>,
) -> crate::ExecutionService {
    service_with(
        port,
        crate::ExecutionSettings {
            permits: std::num::NonZeroU32::MIN,
            endpoint_in_flight: std::num::NonZeroU32::MIN,
            ..Default::default()
        },
    )
    .await
}

pub(crate) async fn service_with<P: ExecutionPort + 'static>(
    port: Arc<P>,
    settings: crate::ExecutionSettings,
) -> crate::ExecutionService {
    crate::ExecutionService::try_new(
        Arc::new(ExecutionStore::new(port)),
        crate::request_signer::RequestSigner::load(None)
            .await
            .unwrap(),
        None,
        settings,
    )
    .await
    .unwrap()
}

#[cfg(any(feature = "postgres", feature = "rocksdb", feature = "turso"))]
macro_rules! replay_tests {
    ($fixture:ident $(, $requires:literal)?) => {
        $(#[ignore = $requires])?
        #[test]
        fn execution_store() { $fixture(crate::execution_store_model_tests::replay_native); }
        $(#[ignore = $requires])?
        #[test]
        fn handover() { $fixture(crate::handover_model_tests::replay_native); }
        $(#[ignore = $requires])?
        #[test]
        fn suspend() { $fixture(crate::suspend_model_tests::replay_native); }
        $(#[ignore = $requires])?
        #[test]
        fn inbound_byte_limit() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::subscriber_tests::verify_inbound_byte_limit(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn subscribers() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::subscriber_tests::verify_duplicate_subscribers(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn promises() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::workflow_tests::verify_promises(port.clone()));
                runtime.block_on(crate::workflow_tests::given_pending_waiters_when_workflow_is_removed_then_each_receives_a_failure(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn object_state() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::object_state_tests::given_state_at_the_limits_when_read_then_providers_agree(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn controls() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::control_tests::verify(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn interrupted_controls() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::control_tests::verify_interrupted(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn generation() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::generation_tests::verify(port));
            });
        }
        $(#[ignore = $requires])?
        #[test]
        fn handler_programs() {
            $fixture(|runtime, port| {
                runtime.block_on(crate::hosted_endpoints_tests::run_programs(port));
            });
        }
    };
}

#[cfg(any(feature = "postgres", feature = "rocksdb", feature = "turso"))]
pub(crate) use replay_tests;
