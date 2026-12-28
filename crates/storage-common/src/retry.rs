//! The retry owners: `retry_tries` for every operation,
//! `retry_native_conflicts` for schema initialization.
use std::time::Duration;

use futures::FutureExt as _;
use storage_types::{
    AttemptKind, AttemptPlan, AttemptRequest, AttemptTry, Clock, StorageResult, WriteRetryPolicy,
};

/// Retry known native conflicts and permit one complete fresh validation.
///
/// This owner starts the operation deadline once, from the class of `plan`
/// and the budgets of the backend. Every attempt receives the request
/// carrying that started deadline; backoff ends at the same deadline.
pub async fn retry_native_conflicts<R, F, Fut>(
    clock: &(impl Clock + ?Sized),
    policy: WriteRetryPolicy,
    budgets: storage_types::AttemptDeadlines,
    plan: AttemptPlan,
    operation: F,
) -> StorageResult<R>
where
    F: FnMut(AttemptRequest) -> Fut,
    Fut: std::future::Future<Output = StorageResult<R>>,
{
    retry_started(clock, policy, plan.start(budgets), operation).await
}

/// The retry owner of every domain `run`: one operation deadline started
/// here, a fresh `AttemptTry` for each try, retries of known aborts only
/// (`plan.retry`).
pub fn retry_tries<R, F, Fut>(
    clock: &(impl Clock + ?Sized),
    budgets: storage_types::AttemptDeadlines,
    plan: AttemptPlan,
    attempt: F,
) -> impl std::future::Future<Output = StorageResult<R>>
where
    F: FnMut(AttemptRequest, AttemptTry) -> Fut,
    Fut: std::future::Future<Output = StorageResult<R>>,
{
    // Start on first poll. Once started, the retry loop replaces the budget
    // and plan in the same future.
    futures::future::lazy(move |_| retry_started_tries(clock, plan.start(budgets), attempt))
        .flatten()
}

/// Declare the native attempt and its retry entry point on a domain port.
#[macro_export]
macro_rules! domain_attempt_methods {
    () => {
        /// One native attempt under this store value's admission lane.
        fn with_attempt<R, F>(
            &self,
            request: storage_types::AttemptRequest,
            step: F,
        ) -> impl ::std::future::Future<Output = storage_types::StorageResult<R>> + Send
        where
            R: Send + 'static,
            F: for<'native, 'borrow> FnOnce(
                    &'borrow mut Self::Attempt<'native>,
                ) -> futures::future::BoxFuture<
                    'borrow,
                    storage_types::StorageResult<R>,
                > + Send
                + 'static;

        /// Commit one attempt and return its native commit information.
        fn with_committed_attempt<R, F>(
            &self,
            request: storage_types::AttemptRequest,
            step: F,
        ) -> impl ::std::future::Future<
            Output = storage_types::StorageResult<(R, storage_types::NativeCommit)>,
        > + Send
        where
            R: Send + 'static,
            F: for<'native, 'borrow> FnOnce(
                    &'borrow mut Self::Attempt<'native>,
                ) -> futures::future::BoxFuture<
                    'borrow,
                    storage_types::StorageResult<R>,
                > + Send
                + 'static,
        {
            async move {
                self.with_attempt(request, step)
                    .await
                    .map(|value| (value, storage_types::NativeCommit::default()))
            }
        }

        /// Retry committed attempts with the same operation deadline.
        fn run_committed<I, R, S>(
            &self,
            plan: storage_types::AttemptPlan,
            input: ::std::sync::Arc<I>,
            step: S,
        ) -> impl ::std::future::Future<
            Output = storage_types::StorageResult<(R, storage_types::NativeCommit)>,
        > + Send
        where
            I: Send + Sync + 'static,
            R: Send + 'static,
            S: for<'native, 'borrow> Fn(
                    &'borrow mut Self::Attempt<'native>,
                    &'borrow I,
                    storage_types::AttemptTry,
                ) -> futures::future::BoxFuture<
                    'borrow,
                    storage_types::StorageResult<R>,
                > + Copy
                + Send
                + Sync
                + 'static,
        {
            $crate::retry::retry_tries(
                self,
                self.attempt_deadlines(),
                plan,
                move |request, attempt_try| {
                    let input = ::std::sync::Arc::clone(&input);
                    self.with_committed_attempt(request, move |attempt| {
                        ::std::boxed::Box::pin(
                            async move { step(attempt, &input, attempt_try).await },
                        )
                    })
                },
            )
        }

        /// Retry known aborts with a fresh try; return an unknown outcome unchanged.
        fn run<I, R, S>(
            &self,
            plan: storage_types::AttemptPlan,
            input: ::std::sync::Arc<I>,
            step: S,
        ) -> impl ::std::future::Future<Output = storage_types::StorageResult<R>> + Send
        where
            I: Send + Sync + 'static,
            R: Send + 'static,
            S: for<'native, 'borrow> Fn(
                    &'borrow mut Self::Attempt<'native>,
                    &'borrow I,
                    storage_types::AttemptTry,
                ) -> futures::future::BoxFuture<
                    'borrow,
                    storage_types::StorageResult<R>,
                > + Copy
                + Send
                + Sync
                + 'static,
        {
            $crate::retry_operation!(self, plan, input, step)
        }
    };
}

/// Run the domain's step in a fresh native attempt on every retry.
#[macro_export]
macro_rules! retry_operation {
    ($port:ident, $plan:ident, $input:ident, $step:ident) => {
        $crate::retry::retry_tries(
            $port,
            $port.attempt_deadlines(),
            $plan,
            move |attempt_request, attempt_try| {
                let owned_input = ::std::sync::Arc::clone(&$input);
                $port.with_attempt(attempt_request, move |attempt| {
                    ::std::boxed::Box::pin(async move {
                        $step(attempt, &owned_input, attempt_try).await
                    })
                })
            },
        )
    };
}

/// `retry_tries` under an operation deadline that the caller started: every
/// group of one BatchWriteItem runs under the operation's one deadline.
pub fn retry_started_tries<R, F, Fut>(
    clock: &(impl Clock + ?Sized),
    request: AttemptRequest,
    mut attempt: F,
) -> impl std::future::Future<Output = StorageResult<R>>
where
    F: FnMut(AttemptRequest, AttemptTry) -> Fut,
    Fut: std::future::Future<Output = StorageResult<R>>,
{
    let mut number = 0_u32;
    retry_started(clock, request.retry, request, move |attempt_request| {
        number += 1;
        attempt(
            attempt_request,
            AttemptTry {
                number,
                started_at: clock.now(),
            },
        )
    })
}

/// Every retry uses fresh observations under the original operation deadline.
fn retry_started<R, F, Fut>(
    clock: &(impl Clock + ?Sized),
    policy: WriteRetryPolicy,
    request: AttemptRequest,
    mut operation: F,
) -> impl std::future::Future<Output = StorageResult<R>>
where
    F: FnMut(AttemptRequest) -> Fut,
    Fut: std::future::Future<Output = StorageResult<R>>,
{
    let mut request = request;
    async move {
        let mut attempt = 1;
        let mut used_fresh_validation = false;
        loop {
            request
                .deadline
                .require_remaining(storage_types::AttemptPhase::Acquire)?;
            let result = operation(request).await;
            request.read_version = storage_types::ReadVersionPolicy::Fresh;
            match result {
                Err(error) if error.attempt_kind() == Some(AttemptKind::FreshValidation) => {
                    if used_fresh_validation {
                        return Err(storage_types::StorageError::internal(
                            "fresh attempt requested another fresh validation",
                        ));
                    }
                    used_fresh_validation = true;
                    continue;
                }
                Err(error)
                    if attempt < policy.max_attempts()
                        && error.attempt_kind() == Some(AttemptKind::Conflict) =>
                {
                    crate::telemetry::record_provider_count("native", "conflict_retries", 1);
                    let maximum_delay = policy.delay_after_conflict(attempt);
                    // Competing API nodes must not retry a contended row in
                    // synchronized waves. Equal jitter retains half the backoff
                    // and never exceeds the policy budget.
                    let half = maximum_delay / 2;
                    let spread = (maximum_delay - half).as_nanos() as u64;
                    let delay = half
                        + Duration::from_nanos(storage_types::ambient::random_u64() % (spread + 1));
                    if !delay.is_zero() {
                        let waiting = std::time::Instant::now();
                        if delay >= request.deadline.remaining() {
                            return Err(storage_types::expired_in(
                                storage_types::AttemptPhase::Acquire,
                            ));
                        }
                        clock.sleep(delay).await?;
                        crate::telemetry::record_provider_stage(
                            "native",
                            "conflict_backoff",
                            waiting.elapsed(),
                        );
                    }
                }
                result => return result,
            }
            attempt += 1;
        }
    }
}
