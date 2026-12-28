//! Retry decisions use pinned handler options, then service options, then
//! server defaults.
use std::time::Duration;

use crate::service_definition::{RetryLimitAction, RetryPolicy};

#[derive(Clone, Copy)]
pub struct ResolvedRetryPolicy {
    pub initial: Duration,
    pub maximum: Duration,
    pub factor: f64,
    pub attempts: u32,
    pub on_limit: RetryLimitAction,
}
impl ResolvedRetryPolicy {
    pub fn resolve(handler: Option<&RetryPolicy>, service: Option<&RetryPolicy>) -> Self {
        Self::resolve_with(
            handler,
            service,
            Self {
                initial: Duration::from_millis(500),
                maximum: Duration::from_secs(60),
                factor: 2.0,
                attempts: 70,
                on_limit: RetryLimitAction::Pause,
            },
        )
    }
    pub fn resolve_with(
        handler: Option<&RetryPolicy>,
        service: Option<&RetryPolicy>,
        defaults: Self,
    ) -> Self {
        let handler = handler.cloned().unwrap_or_default();
        let service = service.cloned().unwrap_or_default();
        Self {
            initial: handler
                .initial_interval
                .or(service.initial_interval)
                .unwrap_or(defaults.initial),
            maximum: handler
                .max_interval
                .or(service.max_interval)
                .unwrap_or(defaults.maximum),
            factor: handler
                .exponentiation_factor
                .or(service.exponentiation_factor)
                .unwrap_or(defaults.factor),
            attempts: handler
                .max_attempts
                .or(service.max_attempts)
                .unwrap_or(defaults.attempts),
            on_limit: handler
                .on_max_attempts
                .or(service.on_max_attempts)
                .unwrap_or(defaults.on_limit),
        }
    }
    pub fn delay(self, retries: u32, override_ms: Option<u64>) -> Option<Duration> {
        if retries.saturating_add(1) >= self.attempts {
            return None;
        }
        Some(override_ms.map(Duration::from_millis).unwrap_or_else(|| {
            if self.initial.is_zero() {
                return Duration::ZERO;
            }
            let seconds = self.initial.as_secs_f64() * self.factor.powf(f64::from(retries));
            Duration::from_secs_f64(seconds.min(self.maximum.as_secs_f64()))
        }))
    }
}
