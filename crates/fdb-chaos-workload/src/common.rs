use crate::{
    constants::{
        OPTION_ACTIVE_CLIENT_COUNT, OPTION_ARTIFACT_ROOT, OPTION_BUGGIFY,
        OPTION_HISTORY_SAMPLE_LIMIT, OPTION_KEY_COUNT, OPTION_MESSAGE_COUNT, OPTION_NODE_COUNT,
        OPTION_OPERATION_COUNT, OPTION_PROFILE, OPTION_RECREATE_COUNT, OPTION_SEED,
        OPTION_SHARED_KEY_COUNT, OPTION_SHARED_OPERATION_PERCENT, OPTION_WRITER_COUNT,
        QUEUE_IDEMPOTENT_CALL_ATTEMPTS, QUEUE_REDELIVERY_POLL_MILLIS,
        SIMULATION_METADATA_CACHE_TTL,
    },
    imports::*,
};

pub(crate) fn option_or_default<T>(context: &WorkloadContext, name: &str, default: T) -> T
where T: std::str::FromStr {
    context.get_option(name).unwrap_or(default)
}

pub(crate) fn option_or_default_string(
    context: &WorkloadContext,
    name: &str,
    default: &str,
) -> String {
    context
        .get_option(name)
        .unwrap_or_else(|| default.to_string())
}

/// Fault injection can interrupt a multi-range audit. Start a fresh read-only
/// snapshot when that happens, never retry a failed consistency check.
pub(crate) async fn read_audit<T: Send + 'static>(
    driver: &kv_backend::foundationdb::FoundationDbBackend,
    read: impl for<'a> FnOnce(
        &'a mut kv_backend::foundationdb::FoundationDbAttempt,
    ) -> futures::future::BoxFuture<'a, storage_types::StorageResult<T>>
    + Clone
    + Send
    + 'static,
) -> storage_types::StorageResult<T> {
    use kv_backend::KvBackend as _;
    use storage_types::{AttemptPlan, DeadlineClass};

    let mut left = crate::constants::KV_SMOKE_NATIVE_ATTEMPTS;
    loop {
        left -= 1;
        let request = AttemptPlan::new(kv_backend::AttemptMode::ReadOnly, DeadlineClass::RangeRead)
            .start(driver.attempt_deadlines());
        match driver.with_attempt(request, read.clone()).await {
            Err(error) if left > 0 && error.class().is_retryable() => continue,
            result => return result,
        }
    }
}

/// Repeat a public read that has no effects when a clogged or dropped
/// connection outlasts its deadline. A read that answers is never repeated,
/// so a failed consistency check still fails.
pub(crate) async fn retry_read<T, F, Fut>(mut read: F) -> storage_types::StorageResult<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = storage_types::StorageResult<T>>,
{
    for _ in 1..crate::constants::KV_SMOKE_NATIVE_ATTEMPTS {
        match read().await {
            Err(error) if error.class().is_retryable() && !error.is_commit_unknown() => {}
            result => return result,
        }
    }
    read().await
}

pub(crate) fn metric_val_u64(key: &'static str, value: u64) -> Metric<'static> {
    Metric {
        key,
        val: value as f64,
        avg: false,
        fmt: None,
    }
}

pub(crate) fn gsi_score(key: &str, value: &str) -> String {
    let hash = key.bytes().chain(value.bytes()).fold(0_u64, |acc, byte| {
        acc.wrapping_mul(131).wrapping_add(u64::from(byte))
    });
    (hash % 100_000).to_string()
}

pub(crate) fn string_attr(
    item: &impl storage_types::AttributeValueLookup,
    name: &str,
) -> Result<String, String> {
    match item.get_attribute_value(name) {
        Some(AttributeValue::S(value)) => Ok(value.clone()),
        Some(other) => Err(format!(
            "attribute {name} has non-string value of type {}",
            other.variant_name()
        )),
        None => Err(format!("attribute {name} is missing")),
    }
}

pub(crate) fn storage_error_detail(error: &StorageError) -> String {
    let (inner, context) = error.recursive_context(Vec::new());
    let mut detail = match inner {
        StorageEnum::InternalServerError { message } => {
            format!("internal_server_error: {message}")
        }
        StorageEnum::Attempt(failure @ storage_types::AttemptFailure::Conflict(_)) => {
            format!("transaction_conflict: {failure}")
        }
        StorageEnum::TransactionInProgress { message } => {
            format!("transaction_in_progress: {message}")
        }
        StorageEnum::Throttled { message } => {
            format!("throttled: {message}")
        }
        StorageEnum::ProvisionedThroughputExceeded { message } => {
            format!("provisioned_throughput_exceeded: {message}")
        }
        StorageEnum::AwsService { code, message } => {
            format!("aws_service code={code:?}: {message}")
        }
        _ => error.to_string(),
    };
    if !context.is_empty() {
        detail.push_str("; context=");
        detail.push_str(&context.join(" > "));
    }
    detail
}

pub(crate) fn is_condition_failure(error: &StorageError) -> bool {
    matches!(
        error.as_ref(),
        StorageEnum::ConditionalCheckFailed | StorageEnum::ConditionalCheckFailedWithItem { .. }
    ) || matches!(
        error.as_ref(),
        StorageEnum::TransactionCanceled { reasons }
            if reasons.iter().any(storage_types::CancellationReason::is_conditional_check_failed)
    )
}

pub(crate) fn consume_noop_options(context: &WorkloadContext) {
    let _: Option<String> = context.get_option(OPTION_PROFILE);
    let _: Option<String> = context.get_option(OPTION_OPERATION_COUNT);
    let _: Option<String> = context.get_option(OPTION_HISTORY_SAMPLE_LIMIT);
    let _: Option<String> = context.get_option(OPTION_ARTIFACT_ROOT);
    let _: Option<String> = context.get_option(OPTION_KEY_COUNT);
    let _: Option<String> = context.get_option(OPTION_ACTIVE_CLIENT_COUNT);
    let _: Option<String> = context.get_option(OPTION_SHARED_KEY_COUNT);
    let _: Option<String> = context.get_option(OPTION_SHARED_OPERATION_PERCENT);
    let _: Option<String> = context.get_option(OPTION_SEED);
    let _: Option<String> = context.get_option(OPTION_BUGGIFY);
    let _: Option<String> = context.get_option(OPTION_NODE_COUNT);
    let _: Option<String> = context.get_option(OPTION_MESSAGE_COUNT);
    let _: Option<String> = context.get_option(OPTION_WRITER_COUNT);
    let _: Option<String> = context.get_option(OPTION_RECREATE_COUNT);
}

/// Queue outcomes that a simulated client meets under fault injection and
/// handles as an SQS client does: it calls again.
pub(crate) enum QueueRetry {
    /// The attempt conflicted and nothing committed.
    Conflict,
    /// FoundationDB did not report the commit outcome.
    Ambiguous,
}

pub(crate) fn queue_retry_kind(error: &QueueError) -> Option<QueueRetry> {
    match error {
        QueueError::StorageError(error) if error.is_commit_unknown() => Some(QueueRetry::Ambiguous),
        QueueError::StorageError(error) if error.class().is_retryable() => {
            Some(QueueRetry::Conflict)
        }
        _ => None,
    }
}

/// One finished queue call as a workload counts it (W3-H5). An unknown
/// commit outcome is a correct answer of the store: count it, never trace
/// it as an error.
pub(crate) enum QueueCall<T> {
    Done(T),
    /// The attempt aborted; nothing committed. The caller may call again.
    Aborted,
    /// FoundationDB did not report whether the commit happened.
    Unknown,
    Failed(QueueError),
}

impl<T> From<Result<T, QueueError>> for QueueCall<T> {
    fn from(result: Result<T, QueueError>) -> Self {
        match result {
            Ok(value) => Self::Done(value),
            Err(error) => match queue_retry_kind(&error) {
                Some(QueueRetry::Ambiguous) => Self::Unknown,
                Some(QueueRetry::Conflict) => Self::Aborted,
                None => Self::Failed(error),
            },
        }
    }
}

/// Call an idempotent queue operation (a delete or a visibility change with
/// one receipt) again after a conflict or an unknown commit outcome.
pub(crate) async fn retry_idempotent_queue_call<T, F, Fut>(
    clock: &crate::simulation_clock::SimulationClock,
    mut call: F,
) -> Result<T, QueueError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, QueueError>>,
{
    let pause = std::time::Duration::from_millis(u64::from(QUEUE_REDELIVERY_POLL_MILLIS));
    for _ in 1..QUEUE_IDEMPOTENT_CALL_ATTEMPTS {
        match call().await {
            Err(error) if queue_retry_kind(&error).is_some() => {
                storage_types::Clock::sleep(clock, pause)
                    .await
                    .map_err(QueueError::StorageError)?;
            }
            result => return result,
        }
    }
    call().await
}

/// Resolve a queue URL, calling again after a retryable outcome such as an
/// expired statement deadline under simulated cluster recovery. The read has
/// no effects, so every retryable or unknown outcome may be repeated.
pub(crate) async fn queue_url_retrying(
    clock: Option<&std::sync::Arc<crate::simulation_clock::SimulationClock>>,
    manager: &queue::QueueManager,
    queue_name: &str,
) -> Result<String, String> {
    let clock = clock.ok_or("simulation phase clock is absent")?;
    retry_idempotent_queue_call(clock.as_ref(), || {
        manager.get_queue_url(queue::GetQueueUrlRequest {
            queue_name: queue_name.to_owned(),
            ..Default::default()
        })
    })
    .await
    .map(|response| response.queue_url)
    .map_err(|error| error.to_string())
}

/// Open an independent client with fresh caches on the shared simulation
/// database.
pub(crate) async fn simulation_store(
    db: &SimDatabase,
    prefix: &[u8],
    clock: Option<&Arc<crate::simulation_clock::SimulationClock>>,
) -> Result<kv_backend::KvStore<kv_backend::foundationdb::FoundationDbBackend>, String> {
    let clock = clock.ok_or("simulation phase clock is absent")?;
    // Format initialization reads its key and stages only what is absent, so
    // calling it again after an unknown commit is a fresh observation.
    let mut unknown_detail = String::new();
    for _ in 0..QUEUE_IDEMPOTENT_CALL_ATTEMPTS {
        let driver = kv_backend::foundationdb::FoundationDbBackend::from_simulation(
            Arc::clone(db),
            Some(prefix),
            None,
            storage_types::ReadVersionPolicy::Fresh,
            crate::simulation_clock::phase_clock(Some(clock))?,
        );
        match kv_backend::KvStore::initialize_format_with_clock(
            driver,
            storage_types::InitialStreamLineages::ONE,
            clock.clone(),
        )
        .await
        {
            Ok(store) => {
                let store = store.with_metadata_cache_ttl(SIMULATION_METADATA_CACHE_TTL);
                return Ok(store);
            }
            Err(error) if error.is_commit_unknown() => {
                unknown_detail = storage_error_detail(&error);
            }
            Err(error) => return Err(storage_error_detail(&error)),
        }
    }
    Err(format!(
        "format initialization outcome unknown after {QUEUE_IDEMPOTENT_CALL_ATTEMPTS} attempts: \
         {unknown_detail}"
    ))
}
