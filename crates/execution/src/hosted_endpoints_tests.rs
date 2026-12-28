use std::{
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use execution_provider::{
    errors::{ExecutionError, InvalidRequest},
    execution_port::ExecutionPort,
    execution_store::RegisterFlags,
    namespace::NamespaceName,
    service_definition::{RetryLimitAction, RetryPolicy, ServiceOptions},
};
use execution_sdk::{
    Executions, HandlerContext, HandlerEndpoint, HandlerError, HandlerTarget, ServiceHandlers,
    StartRequest, test_support::run_handler_programs,
};

use crate::{
    ExecutionSettings,
    test_support::{service_with, sqlite_port},
};

pub(crate) async fn run_programs<P: ExecutionPort + 'static>(port: Arc<P>) {
    let service = service_with(port, ExecutionSettings::default()).await;
    run_handler_programs(&service).await;
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn given_sqlite_when_programs_run_in_process_then_each_scenario_passes() {
    let root = tempfile::tempdir().unwrap();
    run_programs(sqlite_port(&root).await).await;
}

#[cfg(feature = "foundationdb")]
#[test]
#[ignore = "requires owned FoundationDB: just test-fdb-owned"]
fn given_foundationdb_when_programs_run_in_process_then_each_scenario_passes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (port, cleanup) = crate::execution_store_model_tests::fdb_fixture(&runtime);
    runtime.block_on(run_programs(port));
    cleanup(&runtime);
}

#[tokio::test(flavor = "multi_thread")]
async fn given_few_permits_when_programs_run_then_waiting_handlers_yield_their_slots() {
    let root = tempfile::tempdir().unwrap();
    let settings = ExecutionSettings {
        permits: NonZeroU32::new(3).unwrap(),
        disable_eager_state: true,
        ..Default::default()
    };
    let service = service_with(sqlite_port(&root).await, settings).await;
    run_handler_programs(&service).await;
    service.shutdown().await;
}

fn namespace() -> NamespaceName {
    NamespaceName::try_new("hosted".into()).unwrap()
}

fn request(handler: &str) -> StartRequest {
    let target = HandlerTarget::parse("Hosted", handler).unwrap();
    StartRequest::new(namespace(), target, Bytes::new())
}

fn endpoint(service: ServiceHandlers) -> Arc<HandlerEndpoint> {
    let endpoint = HandlerEndpoint::builder("hosted").service(service).build();
    Arc::new(endpoint.unwrap_or_else(|error| panic!("{error}")))
}

#[tokio::test(flavor = "multi_thread")]
async fn given_a_handler_that_panics_when_called_then_the_retry_policy_applies() {
    let root = tempfile::tempdir().unwrap();
    let service = service_with(sqlite_port(&root).await, ExecutionSettings::default()).await;
    Executions::create_namespace(&service, &namespace())
        .await
        .unwrap();
    let attempts = Arc::new(AtomicU32::new(0));
    let counted = attempts.clone();
    let hosted = endpoint(
        ServiceHandlers::stateless("Hosted")
            .handler("panic", move |_: HandlerContext, (): ()| {
                counted.fetch_add(1, Ordering::Relaxed);
                async {
                    if true {
                        panic!("expected by this test")
                    } else {
                        Ok(())
                    }
                }
            })
            .options(ServiceOptions {
                retry: Some(RetryPolicy {
                    initial_interval: Some(Duration::from_millis(5)),
                    max_attempts: Some(3),
                    on_max_attempts: Some(RetryLimitAction::Kill),
                    ..Default::default()
                }),
                ..Default::default()
            }),
    );
    service
        .serve(&namespace(), hosted, RegisterFlags::default())
        .await
        .unwrap();
    let (_, result) = service.call(request("panic")).await.unwrap();
    let Err(failure) = result.result else {
        panic!("a panic completed the execution");
    };
    assert_eq!(
        (failure.code, failure.message.as_str()),
        (500, "handler panicked")
    );
    assert_eq!(attempts.load(Ordering::Relaxed), 3);
    service.shutdown().await;
}

fn slow_endpoint(started: &Arc<AtomicU32>, finish: bool) -> Arc<HandlerEndpoint> {
    let started = started.clone();
    let mut service = ServiceHandlers::stateless("Hosted").handler(
        "slow",
        move |context: HandlerContext, (): ()| {
            let started = started.clone();
            async move {
                let first = started.clone();
                context
                    .run("first", async move |_| {
                        first.fetch_add(1, Ordering::Relaxed);
                        Ok(())
                    })
                    .await?;
                context
                    .run("second", async move |_| {
                        started.fetch_add(100, Ordering::Relaxed);
                        if !finish {
                            std::future::pending::<()>().await;
                        }
                        Ok(Bytes::from_static(b"finished"))
                    })
                    .await
            }
        },
    );
    if finish {
        // The next build adds a handler, so its endpoint has another address.
        service = service.handler("added", async |_: HandlerContext, (): ()| Ok(()));
    }
    endpoint(service)
}

#[tokio::test(flavor = "multi_thread")]
async fn given_a_running_step_when_another_build_takes_over_then_it_resumes_from_the_journal() {
    let root = tempfile::tempdir().unwrap();
    let port = sqlite_port(&root).await;
    let started = Arc::new(AtomicU32::new(0));
    let first = service_with(port.clone(), ExecutionSettings::default()).await;
    Executions::create_namespace(&first, &namespace())
        .await
        .unwrap();
    first
        .serve(
            &namespace(),
            slow_endpoint(&started, false),
            RegisterFlags::default(),
        )
        .await
        .unwrap();
    let id = Executions::start(&first, request("slow")).await.unwrap().id;
    while started.load(Ordering::Relaxed) != 101 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    first.shutdown().await;

    let second = service_with(port, ExecutionSettings::default()).await;
    let registered = second
        .serve(
            &namespace(),
            slow_endpoint(&started, true),
            RegisterFlags::default(),
        )
        .await
        .unwrap();
    assert!(registered.created);
    let result = tokio::time::timeout(
        Duration::from_secs(20),
        Executions::await_result(&second, &namespace(), id),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(result.result, Ok(body) if body == "finished"));
    assert_eq!(started.load(Ordering::Relaxed), 201);
    second.shutdown().await;
}

#[tokio::test]
async fn given_a_hosted_name_when_other_handlers_use_it_then_serve_rejects_them() {
    let root = tempfile::tempdir().unwrap();
    let service = service_with(sqlite_port(&root).await, ExecutionSettings::default()).await;
    Executions::create_namespace(&service, &namespace())
        .await
        .unwrap();
    let started = Arc::new(AtomicU32::new(0));
    for (hosted, accepted) in [
        (slow_endpoint(&started, false), true),
        (slow_endpoint(&started, true), false),
    ] {
        let result = service
            .serve(&namespace(), hosted, RegisterFlags::default())
            .await;
        assert_eq!(result.is_ok(), accepted);
        assert!(
            accepted
                || matches!(
                    result,
                    Err(ExecutionError::InvalidRequest(
                        InvalidRequest::HostedEndpoint
                    ))
                )
        );
    }
    let failure = HandlerError::from(InvalidRequest::HostedEndpoint);
    assert_eq!(failure.failure().code, 500);
    service.shutdown().await;
}
