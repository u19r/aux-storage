use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Duration,
};

use execution_provider::{
    execution_store::{CompletedResult, Control, ControlOutcome, RegisterFlags},
    namespace::NamespaceName,
    rules::ConcurrencyRule,
};
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use serde::Deserialize;
use serde_json::{Value, json};

use super::handler_program::{
    ProgramFailure, ProgramService, Published, Target, endpoint, handler_target, resolve, text,
};
use crate::{Executions, Json, Payload, StartRequest};

#[derive(Deserialize)]
struct Fixture {
    services: BTreeMap<String, ProgramService>,
    scenarios: BTreeMap<String, Vec<Action>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    Call {
        target: Target,
        #[serde(default)]
        input: Value,
        expect: Expected,
    },
    /// The request itself fails with this `ExecutionError` code.
    CallError {
        target: Target,
        code: String,
    },
    Start {
        target: Target,
        #[serde(default)]
        input: Value,
        delay_ms: Option<u64>,
        #[serde(default)]
        existing: bool,
        #[serde(rename = "as")]
        output: String,
    },
    Await(Value, Expected),
    Pending(Value),
    /// Waits for a value that a handler publishes.
    Published(String, String),
    ResolveCallback(Value, Value),
    RejectCallback(Value, ProgramFailure),
    Control(Value, String),
    Restart(Value, String),
    /// How often a step executed, named by key and step.
    Executions(String, u32),
    PutRule(String, u32),
    DeleteRule(String),
    Services(Vec<String>),
    Sleep(u64),
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Expected {
    Ok(Value),
    Failure(ProgramFailure),
}

/// Runs every scenario at once in a new namespace. It names each one that
/// fails.
pub async fn run_handler_programs(executions: &dyn Executions) {
    let fixture: Fixture =
        serde_json::from_str(include_str!("../../fixtures/handler-programs.json")).unwrap();
    let namespace = NamespaceName::try_new("handler-programs".into()).unwrap();
    executions.create_namespace(&namespace).await.unwrap();
    let published = Arc::new(Published::default());
    let endpoint = Arc::new(endpoint("programs", fixture.services, &published));
    for created in [true, false] {
        let registered = executions
            .serve(&namespace, endpoint.clone(), RegisterFlags::default())
            .await
            .unwrap();
        assert_eq!(registered.created, created);
    }
    let endpoints = executions.list_endpoints(&namespace).await.unwrap();
    assert_eq!(endpoints.len(), 1);

    let mut running = fixture
        .scenarios
        .iter()
        .map(|(name, actions)| {
            let scenario = Scenario {
                executions,
                namespace: namespace.clone(),
                published: published.clone(),
                variables: HashMap::new(),
            };
            let run = tokio::time::timeout(Duration::from_secs(30), scenario.run(actions));
            std::panic::AssertUnwindSafe(run)
                .catch_unwind()
                .map(move |result| (name, matches!(result, Ok(Ok(())))))
        })
        .collect::<FuturesUnordered<_>>();
    let mut failed = Vec::new();
    while let Some((name, passed)) = running.next().await {
        if !passed {
            failed.push(name);
        }
    }
    assert!(failed.is_empty(), "failed scenarios: {failed:?}");
}

struct Scenario<'a> {
    executions: &'a dyn Executions,
    namespace: NamespaceName,
    published: Arc<Published>,
    variables: HashMap<String, Value>,
}

impl Scenario<'_> {
    async fn run(mut self, actions: &[Action]) {
        for action in actions {
            self.act(action).await;
        }
    }

    fn request(&self, target: &Target, input: &Value) -> StartRequest {
        StartRequest::new(
            self.namespace.clone(),
            handler_target(target, &self.variables),
            Json(resolve(input, &self.variables)).encode().unwrap(),
        )
    }

    fn id<T: std::str::FromStr<Err: std::fmt::Debug>>(&self, value: &Value) -> T {
        text(&resolve(value, &self.variables)).parse().unwrap()
    }

    fn check(&self, result: CompletedResult, expected: &Expected) {
        match (result.result, expected) {
            (Ok(bytes), Expected::Ok(expected)) => {
                let actual = Json::<Value>::decode(bytes).unwrap().0;
                assert_eq!(actual, resolve(expected, &self.variables));
                assert_eq!(result.content_type.as_deref(), Some("application/json"));
            }
            (Err(failure), Expected::Failure(expected)) => {
                let metadata = failure.metadata.into_iter().collect::<BTreeMap<_, _>>();
                assert_eq!(
                    (failure.code, failure.message, metadata),
                    (
                        expected.code,
                        expected.message.clone(),
                        expected.metadata.clone()
                    )
                );
            }
            (Ok(bytes), Expected::Failure(_)) => panic!("completed with {bytes:?}"),
            (Err(failure), Expected::Ok(_)) => {
                panic!("failed with {}: {}", failure.code, failure.message)
            }
        }
    }

    async fn act(&mut self, action: &Action) {
        let executions = self.executions;
        let namespace = self.namespace.clone();
        match action {
            Action::Call {
                target,
                input,
                expect,
            } => {
                let (_, result) = executions.call(self.request(target, input)).await.unwrap();
                self.check(result, expect);
            }
            Action::CallError { target, code } => {
                let result = executions.call(self.request(target, &Value::Null)).await;
                assert_eq!(result.err().unwrap().code(), code);
            }
            Action::Start {
                target,
                input,
                delay_ms,
                existing,
                output,
            } => {
                let mut request = self.request(target, input);
                request.delay = delay_ms.map(Duration::from_millis);
                let started = executions.start(request).await.unwrap();
                assert_eq!(started.existing, *existing);
                assert_eq!(started.scheduled_at.is_some(), delay_ms.is_some());
                self.variables
                    .insert(output.clone(), json!(started.id.to_string()));
            }
            Action::Await(id, expect) => {
                let result = executions
                    .await_result(&namespace, self.id(id))
                    .await
                    .unwrap();
                self.check(result, expect);
            }
            Action::Pending(id) => {
                let output = executions.find_output(&namespace, self.id(id)).await;
                assert!(output.unwrap().is_none());
            }
            Action::Published(name, output) => {
                let value = self.published.wait(name).await;
                self.variables.insert(output.clone(), value);
            }
            Action::ResolveCallback(id, value) => {
                let value = Json(resolve(value, &self.variables)).encode().unwrap();
                executions
                    .complete_callback(&namespace, self.id(id), Ok(value))
                    .await
                    .unwrap();
            }
            Action::RejectCallback(id, failure) => {
                executions
                    .complete_callback(&namespace, self.id(id), Err(failure.clone().into()))
                    .await
                    .unwrap();
            }
            Action::Control(id, action) => {
                let action = match action.as_str() {
                    "cancel" => Control::Cancel,
                    "kill" => Control::Kill,
                    "purge" => Control::Purge,
                    action => panic!("unknown control {action}"),
                };
                let outcome = executions
                    .control(&namespace, self.id(id), action)
                    .await
                    .unwrap();
                assert!(outcome != ControlOutcome::Conflict);
            }
            Action::Restart(id, output) => {
                let started = executions.restart(&namespace, self.id(id)).await.unwrap();
                self.variables
                    .insert(output.clone(), json!(started.id.to_string()));
            }
            Action::Executions(step, count) => {
                assert_eq!(self.published.executions(step), *count, "{step}");
            }
            Action::PutRule(pattern, capacity) => {
                let rule = ConcurrencyRule {
                    pattern: pattern.clone(),
                    capacity: *capacity,
                };
                executions.put_rule(&namespace, rule).await.unwrap();
            }
            Action::DeleteRule(pattern) => {
                executions
                    .delete_rule(&namespace, pattern.clone())
                    .await
                    .unwrap();
            }
            Action::Services(expected) => {
                let services = executions.list_services(&namespace).await.unwrap();
                let names = services
                    .iter()
                    .map(|service| service.name.as_str())
                    .collect::<Vec<_>>();
                for name in expected {
                    assert!(names.contains(&name.as_str()), "{name}");
                }
            }
            Action::Sleep(millis) => tokio::time::sleep(Duration::from_millis(*millis)).await,
        }
    }
}
