//! A handler that interprets a list of JSON operations.
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};

use execution_provider::{
    execution_id::{CallbackId, ExecutionId},
    service_definition::{RetryPolicy, ServiceOptions},
    wire::Failure,
};
use futures::future::{BoxFuture, FutureExt, join_all, select_all};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::watch;

use crate::{HandlerContext, HandlerEndpoint, HandlerError, HandlerTarget, Json, ServiceHandlers};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProgramService {
    kind: String,
    #[serde(default)]
    private: bool,
    inactivity_ms: Option<u64>,
    lazy_state: Option<bool>,
    max_attempts: Option<u32>,
    #[serde(default)]
    exclusive: BTreeMap<String, Vec<Operation>>,
    #[serde(default)]
    shared: BTreeMap<String, Vec<Operation>>,
    #[serde(default)]
    handlers: BTreeMap<String, Vec<Operation>>,
    #[serde(default)]
    run: BTreeMap<String, Vec<Operation>>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub service: String,
    pub handler: String,
    pub key: Option<Value>,
    pub idempotency_key: Option<String>,
    pub scope: Option<String>,
    pub limit_key: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    Run {
        name: String,
        value: Value,
        /// The step fails its attempt this many times first.
        #[serde(default)]
        retries: u32,
        delay_ms: Option<u64>,
        failure: Option<ProgramFailure>,
        #[serde(rename = "as")]
        output: Option<String>,
    },
    Sleep(u64),
    Set(String, Value),
    Get(String, String),
    StateKeys(String),
    Clear(String),
    ClearAll,
    Call {
        target: Target,
        #[serde(default)]
        input: Value,
        #[serde(rename = "as")]
        output: String,
    },
    /// Starts a call and keeps only the child's id.
    CallId {
        target: Target,
        #[serde(default)]
        input: Value,
        #[serde(rename = "as")]
        output: String,
    },
    Send {
        target: Target,
        #[serde(default)]
        input: Value,
        delay_ms: Option<u64>,
        #[serde(rename = "as")]
        output: String,
    },
    Attach(Value, String),
    Output(Value, String),
    Cancel(Value),
    PromiseGet(String, String),
    PromisePeek(String, String),
    PromiseResolve(String, Value),
    PromiseReject(String, ProgramFailure),
    /// Publishes a new callback id, then waits for its result.
    Callback {
        publish: String,
        #[serde(rename = "as")]
        output: String,
    },
    ResolveCallback(Value, Value),
    RejectCallback(Value, ProgramFailure),
    Signal(String, String),
    SendSignal(Value, String, Value),
    Join(Vec<Vec<Operation>>),
    /// Stores the index of the first branch to finish.
    Select(Vec<Vec<Operation>>, String),
    /// Stores the failure, or null.
    Try(Vec<Operation>, String),
    /// Shows a value to the scenario.
    Publish(String, Value),
    Fail(ProgramFailure),
    Header(String, String),
    /// Stores a random number, uuid, and the execution's key.
    Identity(String),
    AssertEqual(Value, Value),
    Return(Value),
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProgramFailure {
    pub code: u32,
    pub message: String,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl From<ProgramFailure> for Failure {
    fn from(failure: ProgramFailure) -> Self {
        Self {
            code: failure.code,
            message: failure.message,
            metadata: failure.metadata.into_iter().collect(),
        }
    }
}

/// What the handlers show to their scenario. Every attempt shares it.
#[derive(Default)]
pub(super) struct Published {
    values: watch::Sender<HashMap<String, Value>>,
    executions: Mutex<HashMap<String, u32>>,
}

impl Published {
    fn publish(&self, name: String, value: Value) {
        self.values
            .send_modify(|values| drop(values.insert(name, value)));
    }

    pub(super) async fn wait(&self, name: &str) -> Value {
        let mut values = self.values.subscribe();
        let values = values
            .wait_for(|values| values.contains_key(name))
            .await
            .unwrap();
        values[name].clone()
    }

    fn count(&self, step: String) -> u32 {
        let mut executions = self.executions.lock().unwrap();
        let count = executions.entry(step).or_default();
        *count += 1;
        *count
    }

    pub(super) fn executions(&self, step: &str) -> u32 {
        self.executions
            .lock()
            .unwrap()
            .get(step)
            .copied()
            .unwrap_or(0)
    }
}

pub(super) fn endpoint(
    name: &str,
    services: BTreeMap<String, ProgramService>,
    published: &Arc<Published>,
) -> HandlerEndpoint {
    let mut builder = HandlerEndpoint::builder(name);
    for (name, service) in services {
        let mut handlers = match service.kind.as_str() {
            "stateless" => ServiceHandlers::stateless(&name),
            "keyed" => ServiceHandlers::keyed(&name),
            "workflow" => ServiceHandlers::workflow(&name),
            kind => panic!("unknown service kind {kind}"),
        }
        .options(ServiceOptions {
            inactivity_timeout: service.inactivity_ms.map(Duration::from_millis),
            lazy_state: service.lazy_state,
            retry: Some(RetryPolicy {
                initial_interval: Some(Duration::from_millis(10)),
                max_attempts: service.max_attempts,
                on_max_attempts: Some(crate::RetryLimitAction::Kill),
                ..RetryPolicy::default()
            }),
            ..ServiceOptions::default()
        });
        for (name, program) in service.handlers {
            handlers = handlers.handler(&name, interpret(program, published));
        }
        for (name, program) in service.exclusive {
            handlers = handlers.exclusive(&name, interpret(program, published));
        }
        for (name, program) in service.shared {
            handlers = handlers.shared(&name, interpret(program, published));
        }
        for (name, program) in service.run {
            handlers = handlers.run(&name, interpret(program, published));
        }
        if service.private {
            handlers = handlers.private();
        }
        builder = builder.service(handlers);
    }
    builder.build().unwrap()
}

type ProgramFuture = BoxFuture<'static, Result<Json<Value>, HandlerError>>;

fn interpret(
    program: Vec<Operation>,
    published: &Arc<Published>,
) -> impl Fn(HandlerContext, Json<Value>) -> ProgramFuture + Send + Sync + 'static {
    let program = Arc::new(program);
    let published = published.clone();
    move |context, Json(input)| {
        let program = program.clone();
        let run = ProgramRun {
            context,
            published: published.clone(),
            variables: Mutex::new(HashMap::from([("input".to_owned(), input)])),
        };
        async move { Ok(Json(run.execute(&program).await?.unwrap_or(Value::Null))) }.boxed()
    }
}

struct ProgramRun {
    context: HandlerContext,
    published: Arc<Published>,
    variables: Mutex<HashMap<String, Value>>,
}

impl ProgramRun {
    fn store(&self, name: &str, value: Value) {
        self.variables
            .lock()
            .unwrap()
            .insert(name.to_owned(), value);
    }

    fn value(&self, value: &Value) -> Value {
        resolve(value, &self.variables.lock().unwrap())
    }

    fn execution(&self, value: &Value) -> ExecutionId {
        text(&self.value(value)).parse().unwrap()
    }

    fn callback(&self, value: &Value) -> CallbackId {
        text(&self.value(value)).parse().unwrap()
    }

    fn target(&self, target: &Target) -> HandlerTarget {
        handler_target(target, &self.variables.lock().unwrap())
    }

    fn execute<'a>(
        &'a self,
        program: &'a [Operation],
    ) -> BoxFuture<'a, Result<Option<Value>, HandlerError>> {
        async move {
            for operation in program {
                if let Some(value) = self.step(operation).await? {
                    return Ok(Some(value));
                }
            }
            Ok(None)
        }
        .boxed()
    }

    async fn step(&self, operation: &Operation) -> Result<Option<Value>, HandlerError> {
        let context = &self.context;
        match operation {
            Operation::Run {
                name,
                value,
                retries,
                delay_ms,
                failure,
                output,
            } => {
                let value = self.value(value);
                let count = format!("{}/{name}", context.key());
                let published = self.published.clone();
                let result: Json<Value> = context
                    .run(name, async |step| {
                        assert_eq!(step.token().len(), 36);
                        let executions = published.count(count);
                        if let Some(delay) = delay_ms {
                            tokio::time::sleep(Duration::from_millis(*delay)).await;
                        }
                        if executions <= *retries {
                            return Err(HandlerError::retry("the step is not ready"));
                        }
                        match failure {
                            Some(failure) => Err(HandlerError::Terminal(failure.clone().into())),
                            None => Ok(Json(value)),
                        }
                    })
                    .await?;
                if let Some(output) = output {
                    self.store(output, result.0);
                }
            }
            Operation::Sleep(millis) => context.sleep(Duration::from_millis(*millis)).await?,
            Operation::Set(key, value) => context.set(key, &Json(self.value(value)))?,
            Operation::Get(key, output) => {
                let value = context.get::<Json<Value>>(key).await?;
                self.store(output, value.map_or(Value::Null, |value| value.0));
            }
            Operation::StateKeys(output) => {
                let keys = context.state_keys().await?;
                let keys = keys
                    .iter()
                    .map(|key| String::from_utf8(key.to_vec()).unwrap())
                    .collect::<Vec<_>>();
                self.store(output, json!(keys));
            }
            Operation::Clear(key) => context.clear(key),
            Operation::ClearAll => context.clear_all(),
            Operation::Call {
                target,
                input,
                output,
            } => {
                let input = Json(self.value(input));
                let result = context.call::<Json<Value>>(self.target(target), &input);
                self.store(output, result.await?.0);
            }
            Operation::CallId {
                target,
                input,
                output,
            } => {
                let input = Json(self.value(input));
                let call = context.call::<Json<Value>>(self.target(target), &input);
                self.store(output, json!(call.execution.await?.to_string()));
            }
            Operation::Send {
                target,
                input,
                delay_ms,
                output,
            } => {
                let input = Json(self.value(input));
                let delay = delay_ms.map(Duration::from_millis);
                let id = context.send(self.target(target), &input, delay).await?;
                self.store(output, json!(id.to_string()));
            }
            Operation::Attach(id, output) => {
                let result = context.attach::<Json<Value>>(self.execution(id)).await?;
                self.store(output, result.0);
            }
            Operation::Output(id, output) => {
                let result = context.output::<Json<Value>>(self.execution(id)).await?;
                self.store(output, result.map_or(Value::Null, |value| value.0));
            }
            Operation::Cancel(id) => context.cancel(self.execution(id)),
            Operation::PromiseGet(name, output) => {
                let value = context.promise::<Json<Value>>(name).get().await?;
                self.store(output, value.0);
            }
            Operation::PromisePeek(name, output) => {
                let value = context.promise::<Json<Value>>(name).peek().await?;
                self.store(output, value.map_or(Value::Null, |value| value.0));
            }
            Operation::PromiseResolve(name, value) => {
                let value = Json(self.value(value));
                context.promise(name).resolve(&value).await?;
            }
            Operation::PromiseReject(name, failure) => {
                let promise = context.promise::<Json<Value>>(name);
                promise.reject(failure.clone().into()).await?;
            }
            Operation::Callback { publish, output } => {
                let (id, result) = context.callback::<Json<Value>>()?;
                self.published
                    .publish(publish.clone(), json!(id.to_string()));
                self.store(output, result.await?.0);
            }
            Operation::ResolveCallback(id, value) => {
                context.resolve_callback(self.callback(id), &Json(self.value(value)))?;
            }
            Operation::RejectCallback(id, failure) => {
                context.reject_callback(self.callback(id), failure.clone().into());
            }
            Operation::Signal(name, output) => {
                let value = context.signal::<Json<Value>>(name).await?;
                self.store(output, value.0);
            }
            Operation::SendSignal(target, name, value) => {
                context.send_signal(self.execution(target), name, &Json(self.value(value)))?;
            }
            Operation::Join(branches) => {
                let branches = branches.iter().map(|branch| self.execute(branch));
                for result in join_all(branches).await {
                    result?;
                }
            }
            Operation::Select(branches, output) => {
                let branches = branches.iter().map(|branch| self.execute(branch));
                let (result, index, _) = select_all(branches).await;
                result?;
                self.store(output, json!(index));
            }
            Operation::Try(program, output) => match self.execute(program).await {
                Ok(_) => self.store(output, Value::Null),
                Err(HandlerError::Terminal(failure)) => {
                    let failure = json!({"code": failure.code, "message": failure.message});
                    self.store(output, failure);
                }
                Err(retry) => return Err(retry),
            },
            Operation::Publish(name, value) => {
                self.published.publish(name.clone(), self.value(value));
            }
            Operation::Fail(failure) => {
                return Err(HandlerError::Terminal(failure.clone().into()));
            }
            Operation::Header(name, output) => {
                let value = context.headers().iter().find(|(header, _)| header == name);
                let value = value.map(|(_, value)| String::from_utf8(value.to_vec()).unwrap());
                self.store(output, json!(value));
            }
            Operation::Identity(output) => {
                let identity = json!([
                    context.random_u64().to_string(),
                    context.random_uuid().to_string(),
                    context.key(),
                ]);
                self.store(output, identity);
            }
            Operation::AssertEqual(left, right) => {
                let (left, right) = (self.value(left), self.value(right));
                if left != right {
                    let message = format!("{left} differs from {right}");
                    return Err(HandlerError::terminal(500, message));
                }
            }
            Operation::Return(value) => return Ok(Some(self.value(value))),
        }
        Ok(None)
    }
}

/// Replaces each `"$name"` with the variable.
pub(super) fn resolve(value: &Value, variables: &HashMap<String, Value>) -> Value {
    match value {
        Value::String(text) => match text.strip_prefix('$') {
            Some(name) => variables
                .get(name)
                .unwrap_or_else(|| panic!("no variable {name}"))
                .clone(),
            None => value.clone(),
        },
        Value::Array(values) => values
            .iter()
            .map(|value| resolve(value, variables))
            .collect(),
        Value::Object(fields) => fields
            .iter()
            .map(|(name, value)| (name.clone(), resolve(value, variables)))
            .collect(),
        _ => value.clone(),
    }
}

pub(super) fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

pub(super) fn handler_target(target: &Target, variables: &HashMap<String, Value>) -> HandlerTarget {
    let mut resolved = HandlerTarget::parse(&target.service, &target.handler).unwrap();
    if let Some(key) = &target.key {
        resolved = resolved.with_key(text(&resolve(key, variables)));
    }
    if let Some(key) = &target.idempotency_key {
        resolved = resolved.with_idempotency_key(key);
    }
    if let Some(scope) = &target.scope {
        resolved = resolved.with_scope(scope, target.limit_key.clone());
    }
    for (name, value) in &target.headers {
        resolved = resolved.with_header(name, value.clone());
    }
    resolved
}
