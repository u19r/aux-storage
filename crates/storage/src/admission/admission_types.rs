use std::{fmt, time::Duration};

use storage_types::{AttemptKind, StorageEnum, StorageError, context::WrappedError as _};

/// The bounded workload classes used by the controller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AdmissionClass {
    PointRead,
    RangeRead,
    Write,
}

impl AdmissionClass {
    pub(super) const ALL: [Self; 3] = [Self::PointRead, Self::RangeRead, Self::Write];

    pub(super) const fn index(self) -> usize {
        match self {
            Self::PointRead => 0,
            Self::RangeRead => 1,
            Self::Write => 2,
        }
    }
}

/// Adaptive controller states exposed by diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionState {
    Warmup,
    Stable,
    Probe,
    Backoff,
    Recovering,
    Emergency,
}

impl AdmissionState {
    pub(super) const ALL: [Self; 6] = [
        Self::Warmup,
        Self::Stable,
        Self::Probe,
        Self::Backoff,
        Self::Recovering,
        Self::Emergency,
    ];
}

macro_rules! define_admission_config {
    (; $(
        $field:ident: $kind:ty, $flag:ident, $env:literal, $is_bool:literal,
        $default:ident, $default_path:literal = $value:expr;
    )+) => {
        /// Public tuning values. Queueing remains bounded when adaptation is disabled.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct AdmissionConfig {
            $(pub $field: $kind,)+
        }

        impl AdmissionConfig {
            fn copied_from(config: &config::StorageAdmissionConfig) -> Self {
                Self { $($field: config.$field),+ }
            }

            fn file_settings(self) -> config::StorageAdmissionConfig {
                config::StorageAdmissionConfig { $($field: self.$field),+ }
            }
        }
    };
}

config::storage_admission_fields!(define_admission_config);

impl Default for AdmissionConfig {
    /// The file defaults (`config::StorageAdmissionConfig`) own the values.
    fn default() -> Self {
        Self::copied_from(&config::StorageAdmissionConfig::default())
    }
}

impl AdmissionConfig {
    /// Validate and copy the JSON-facing configuration into the storage crate.
    pub fn from_config(
        config: &config::StorageAdmissionConfig,
    ) -> Result<Self, AdmissionConfigError> {
        Self::try_new(Self::copied_from(config))
    }

    pub fn try_new(config: Self) -> Result<Self, AdmissionConfigError> {
        config.check_bootstrap_limit()?;
        Ok(config)
    }

    #[must_use]
    pub const fn effective_maximum(self) -> usize {
        self.maximum_concurrency
            .saturating_sub(self.control_reserve_concurrency)
    }

    pub(super) fn check_bootstrap_limit(self) -> Result<usize, AdmissionConfigError> {
        self.file_settings()
            .bootstrap_limit()
            .map_err(|error| AdmissionConfigError(error.message()))
    }

    pub(super) fn bootstrap_limit(self) -> Result<usize, AdmissionConfigError> {
        self.file_settings()
            .estimate_bootstrap_limit()
            .map_err(|error| AdmissionConfigError(error.message()))
    }
}

/// Configuration validation failure at process startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionConfigError(pub &'static str);

impl fmt::Display for AdmissionConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for AdmissionConfigError {}

/// Provider outcome used by the controller feedback loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionOutcome {
    Success(Duration),
    SuccessAfterPressure(Duration),
    Failure(Duration),
    RetryablePressure(Duration),
    Timeout,
    ExplicitThrottle,
    Cancelled,
}

impl AdmissionOutcome {
    pub(super) fn from_storage_error(
        error: Option<&StorageError>,
        latency: Duration,
        provider_pressure: bool,
    ) -> Self {
        match error {
            None if provider_pressure => Self::SuccessAfterPressure(latency),
            None => Self::Success(latency),
            Some(error) if provider_pressure || is_admission_pressure(error) => {
                Self::RetryablePressure(latency)
            }
            Some(_) => Self::Failure(latency),
        }
    }

    pub(super) const fn latency(self) -> Option<Duration> {
        match self {
            Self::Success(latency)
            | Self::SuccessAfterPressure(latency)
            | Self::Failure(latency)
            | Self::RetryablePressure(latency) => Some(latency),
            Self::Timeout | Self::ExplicitThrottle | Self::Cancelled => None,
        }
    }

    pub(super) const fn is_pressure(self) -> bool {
        matches!(
            self,
            Self::SuccessAfterPressure(_)
                | Self::RetryablePressure(_)
                | Self::Timeout
                | Self::ExplicitThrottle
        )
    }

    pub(super) const fn is_success(self) -> bool {
        matches!(self, Self::Success(_) | Self::SuccessAfterPressure(_))
    }
}

/// Load on the store: known not committed and caused by load, never by another
/// writer (a conflict) or by the request (an in-progress token). Every pressure
/// error is `ErrorClass::Retryable`; the converse does not hold. Remote AWS
/// throttling and unavailability codes arrive typed (storage-remote
/// `classify_error_response`).
pub(crate) fn is_admission_pressure(error: &StorageError) -> bool {
    error
        .attempt_kind()
        .is_some_and(AttemptKind::is_unavailable)
        || matches!(
            error.to_enum(),
            StorageEnum::ProvisionedThroughputExceeded { .. }
                | StorageEnum::Throttled { .. }
                | StorageEnum::LimitExceeded { .. }
                | StorageEnum::RequestLimitExceeded
                | StorageEnum::ServiceUnavailable { .. }
        )
}

/// Why an operation could not enter the foreground lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionRejectionReason {
    QueueFull,
    QueueTimedOut,
    ControlReserveExhausted,
}

/// Retryable foreground admission rejection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionRejection {
    pub reason: AdmissionRejectionReason,
    pub retry_after_seconds: u64,
}

impl AdmissionRejection {
    pub(super) fn new(reason: AdmissionRejectionReason, wait_ms: u64) -> Self {
        let retry_after_seconds = wait_ms.saturating_add(999) / 1_000;
        Self {
            reason,
            retry_after_seconds: retry_after_seconds.max(1),
        }
    }
}

/// A bounded diagnostic snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct AdmissionSnapshot {
    pub connection_id: String,
    pub enabled: bool,
    pub state: AdmissionState,
    pub desired_limit: usize,
    pub minimum_concurrency: usize,
    pub effective_maximum: usize,
    pub in_flight: usize,
    pub control_in_flight: usize,
    pub queue_depth: usize,
    pub rejection_count: u64,
    pub baselines_ms: [f64; 3],
}
