use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    backends::{Backends, StorageConnectionsConfig},
    constants::{
        DEFAULT_HTTP_BIND_ADDR, DEFAULT_JOBS_GSI_BACKFILL_INTERVAL_MS,
        DEFAULT_RUNTIME_SHUTDOWN_GRACE_SECONDS, DEFAULT_TRACING_LOG_LEVEL,
    },
    messaging::{PubsubConfig, QueueConfig},
};

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct RootConfig {
    #[serde(default)]
    #[schemars(default)]
    pub execution: crate::ExecutionConfig,
    #[serde(rename = "$schema")]
    pub schema: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(default)]
    pub description: Option<String>,
    #[serde(default)]
    #[schemars(default)]
    pub http: HttpConfig,
    #[serde(default)]
    #[schemars(default)]
    pub features: Features,
    /// Partition, region and account for new DynamoDB resources on this
    /// deployment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamodb_identity: Option<storage_types::MessagingIdentity>,
    #[serde(default)]
    #[schemars(default)]
    pub queue: QueueConfig,
    #[serde(default)]
    #[schemars(default)]
    pub pubsub: PubsubConfig,
    #[serde(default)]
    #[schemars(default)]
    pub jobs: Jobs,
}

impl RootConfig {
    #[must_use]
    pub fn background_workers_enabled(&self) -> bool {
        self.features.runtime.enable_background_workers
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct HttpConfig {
    #[serde(default = "default_bind_addr")]
    #[schemars(default = "default_bind_addr")]
    pub bind_addr: String,
    /// Public host and optional port serving DynamoDB at the root path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamodb_discovery_authority: Option<String>,
    #[serde(default)]
    #[schemars(default)]
    pub routes: HttpRoutesConfig,
    #[serde(default)]
    #[schemars(default)]
    pub cors: Cors,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            bind_addr: default_bind_addr(),
            dynamodb_discovery_authority: None,
            routes: HttpRoutesConfig::default(),
            cors: Cors::default(),
        }
    }
}

fn default_bind_addr() -> String {
    DEFAULT_HTTP_BIND_ADDR.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct HttpRoutesConfig {
    #[serde(default = "default_storage_route")]
    #[schemars(default = "default_storage_route")]
    pub storage: String,
    #[serde(default = "default_queue_route")]
    #[schemars(default = "default_queue_route")]
    pub queue: String,
    #[serde(default = "default_pubsub_route")]
    #[schemars(default = "default_pubsub_route")]
    pub pubsub: String,
}

impl Default for HttpRoutesConfig {
    fn default() -> Self {
        Self {
            storage: default_storage_route(),
            queue: default_queue_route(),
            pubsub: default_pubsub_route(),
        }
    }
}

fn default_storage_route() -> String {
    "/storage".to_string()
}

fn default_queue_route() -> String {
    "/queue".to_string()
}

fn default_pubsub_route() -> String {
    "/pubsub".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct Cors {
    #[serde(default)]
    #[schemars(default)]
    pub allow_origins: Vec<String>,
}

/// Shared file, launcher, and embedded admission fields.
#[doc(hidden)]
#[macro_export]
macro_rules! storage_admission_fields {
    ($emit:ident $(, $arg:tt)* $(,)?) => {
        $emit! {
            $($arg),*;
            enabled: bool, storage_admission_enabled, "AUX_STORAGE_ADMISSION_ENABLED", true,
                default_admission_enabled, "default_admission_enabled" = true;
            initial_sustainable_throughput_rps: u64, storage_admission_initial_sustainable_throughput_rps,
                "AUX_STORAGE_ADMISSION_INITIAL_SUSTAINABLE_THROUGHPUT_RPS", false,
                default_admission_throughput, "default_admission_throughput" = 20_000;
            initial_latency_estimate_ms: u64, storage_admission_initial_latency_estimate_ms,
                "AUX_STORAGE_ADMISSION_INITIAL_LATENCY_ESTIMATE_MS", false,
                default_admission_latency, "default_admission_latency" = 5;
            minimum_concurrency: usize, storage_admission_minimum_concurrency,
                "AUX_STORAGE_ADMISSION_MINIMUM_CONCURRENCY", false,
                default_admission_minimum, "default_admission_minimum" = 4;
            maximum_concurrency: usize, storage_admission_maximum_concurrency,
                "AUX_STORAGE_ADMISSION_MAXIMUM_CONCURRENCY", false,
                default_admission_maximum, "default_admission_maximum" = 1_024;
            control_reserve_concurrency: usize, storage_admission_control_reserve_concurrency,
                "AUX_STORAGE_ADMISSION_CONTROL_RESERVE_CONCURRENCY", false,
                default_admission_reserve, "default_admission_reserve" = 4;
            queue_capacity: usize, storage_admission_queue_capacity,
                "AUX_STORAGE_ADMISSION_QUEUE_CAPACITY", false,
                default_admission_queue_capacity, "default_admission_queue_capacity" = 256;
            max_queue_wait_ms: u64, storage_admission_max_queue_wait_ms,
                "AUX_STORAGE_ADMISSION_MAX_QUEUE_WAIT_MS", false,
                default_admission_queue_wait, "default_admission_queue_wait" = 25;
        }
    };
}

// Budgets follow DeadlineClass::ALL. Commit grace is separate.
macro_rules! storage_deadline_fields {
    ($emit:ident $(, $arg:tt)* $(,)?) => {
        $emit! {
            $($arg),*;
            point_read_ms: u64, storage_deadlines_point_read_ms,
                "AUX_STORAGE_DEADLINES_POINT_READ_MS", false,
                default_point_read_ms, "default_point_read_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::PointRead.index()];
            range_read_ms: u64, storage_deadlines_range_read_ms,
                "AUX_STORAGE_DEADLINES_RANGE_READ_MS", false,
                default_range_read_ms, "default_range_read_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::RangeRead.index()];
            write_ms: u64, storage_deadlines_write_ms, "AUX_STORAGE_DEADLINES_WRITE_MS", false,
                default_write_ms, "default_write_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::Write.index()];
            transaction_ms: u64, storage_deadlines_transaction_ms,
                "AUX_STORAGE_DEADLINES_TRANSACTION_MS", false,
                default_transaction_ms, "default_transaction_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::Transaction.index()];
            schema_change_ms: u64, storage_deadlines_schema_change_ms,
                "AUX_STORAGE_DEADLINES_SCHEMA_CHANGE_MS", false,
                default_schema_change_ms, "default_schema_change_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::SchemaChange.index()];
            background_page_ms: u64, storage_deadlines_background_page_ms,
                "AUX_STORAGE_DEADLINES_BACKGROUND_PAGE_MS", false,
                default_background_page_ms, "default_background_page_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::BackgroundPage.index()];
            long_poll_probe_ms: u64, storage_deadlines_long_poll_probe_ms,
                "AUX_STORAGE_DEADLINES_LONG_POLL_PROBE_MS", false,
                default_long_poll_probe_ms, "default_long_poll_probe_ms" =
                    storage_types::DEFAULT_ATTEMPT_BUDGETS_MS[storage_types::DeadlineClass::LongPollProbe.index()];
            commit_grace_ms: u64, storage_deadlines_commit_grace_ms,
                "AUX_STORAGE_DEADLINES_COMMIT_GRACE_MS", false,
                default_commit_grace_ms, "default_commit_grace_ms" =
                    storage_types::DEFAULT_COMMIT_GRACE_MS;
        }
    };
}

pub(crate) use storage_deadline_fields;

macro_rules! define_file_settings {
    ($name:ident, $doc:literal; $(
        $field:ident: $kind:ty, $flag:ident, $env:literal, $is_bool:literal,
        $default:ident, $default_path:literal = $value:expr;
    )+) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
        #[serde(deny_unknown_fields)]
        #[schemars(deny_unknown_fields)]
        pub struct $name {
            $(
                #[serde(default = $default_path)]
                #[schemars(default = $default_path)]
                pub $field: $kind,
            )+
        }

        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $default()),+ }
            }
        }

        $(const fn $default() -> $kind { $value })+
    };
}

storage_admission_fields!(
    define_file_settings,
    StorageAdmissionConfig,
    "Foreground provider admission and overload protection settings."
);

storage_deadline_fields!(
    define_file_settings,
    StorageDeadlinesConfig,
    "Deadline budgets of native attempts, one per deadline class."
);

macro_rules! define_deadline_budgets {
    (; $(
        $field:ident: $kind:ty, $flag:ident, $env:literal, $is_bool:literal,
        $default:ident, $default_path:literal = $value:expr;
    )+) => {
        impl StorageDeadlinesConfig {
            pub(crate) fn named_budgets(self) -> [(&'static str, u64); storage_types::DeadlineClass::COUNT + 1] {
                [$((stringify!($field), self.$field)),+]
            }
        }
    };
}

storage_deadline_fields!(define_deadline_budgets);

impl StorageDeadlinesConfig {
    /// Convert effective file or embedded settings into the native budgets.
    pub fn attempt_deadlines(
        self,
    ) -> storage_types::StorageResult<storage_types::AttemptDeadlines> {
        let [budgets @ .., commit_grace] = self
            .named_budgets()
            .map(|(_, value)| std::time::Duration::from_millis(value));
        storage_types::AttemptDeadlines::try_new(budgets, commit_grace)
    }
}

impl StorageAdmissionConfig {
    /// Check admission limits in their public error order and return the
    /// initial limit.
    pub fn bootstrap_limit(self) -> Result<usize, StorageAdmissionError> {
        if self.initial_sustainable_throughput_rps == 0 {
            return Err(StorageAdmissionError::Throughput);
        }
        if self.initial_latency_estimate_ms == 0 {
            return Err(StorageAdmissionError::Latency);
        }
        if self.minimum_concurrency == 0 {
            return Err(StorageAdmissionError::Minimum);
        }
        if self.maximum_concurrency < self.minimum_concurrency {
            return Err(StorageAdmissionError::Maximum);
        }
        if self.control_reserve_concurrency >= self.maximum_concurrency {
            return Err(StorageAdmissionError::Reserve);
        }
        if self.effective_maximum() < self.minimum_concurrency {
            return Err(StorageAdmissionError::Foreground);
        }
        if self.max_queue_wait_ms == 0 {
            return Err(StorageAdmissionError::QueueWait);
        }
        self.estimate_bootstrap_limit()
    }

    /// Calculate the starting limit using bounds checked during configuration.
    #[inline]
    pub fn estimate_bootstrap_limit(self) -> Result<usize, StorageAdmissionError> {
        let product = u128::from(self.initial_sustainable_throughput_rps)
            .checked_mul(u128::from(self.initial_latency_estimate_ms))
            .ok_or(StorageAdmissionError::Overflow)?;
        let rounded = product
            .checked_add(999)
            .ok_or(StorageAdmissionError::Overflow)?
            / 1_000;
        let estimate = usize::try_from(rounded.min(self.effective_maximum() as u128))
            .map_err(|_| StorageAdmissionError::Size)?;
        Ok(estimate
            .max(self.minimum_concurrency)
            .min(self.effective_maximum()))
    }

    #[must_use]
    pub const fn effective_maximum(self) -> usize {
        self.maximum_concurrency
            .saturating_sub(self.control_reserve_concurrency)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageAdmissionError {
    Throughput,
    Latency,
    Minimum,
    Maximum,
    Reserve,
    Foreground,
    QueueWait,
    Overflow,
    Size,
}

impl StorageAdmissionError {
    #[must_use]
    pub const fn message(self) -> &'static str {
        match self {
            Self::Throughput => "initial_sustainable_throughput_rps must be greater than zero",
            Self::Latency => "initial_latency_estimate_ms must be greater than zero",
            Self::Minimum => "minimum_concurrency must be greater than zero",
            Self::Maximum => "maximum_concurrency must be at least minimum_concurrency",
            Self::Reserve => "control_reserve_concurrency must be less than maximum_concurrency",
            Self::Foreground => "effective foreground maximum must be at least minimum_concurrency",
            Self::QueueWait => "max_queue_wait_ms must be greater than zero",
            Self::Overflow => "bootstrap concurrency arithmetic overflow",
            Self::Size => "bootstrap concurrency does not fit usize",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct Features {
    #[serde(default = "default_backends")]
    #[schemars(default = "default_backends")]
    pub backends: Backends,
    #[serde(default)]
    #[schemars(default)]
    pub storage_connections: Option<StorageConnectionsConfig>,
    /// Startup-only regional configuration files, keyed by native connection
    /// ID.
    #[serde(default)]
    #[schemars(default)]
    pub regional_connections: std::collections::HashMap<String, std::path::PathBuf>,
    #[serde(default)]
    #[schemars(default)]
    pub tracing: Tracing,
    #[serde(default)]
    #[schemars(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    #[schemars(default)]
    pub runtime: RuntimeFeatures,
    #[serde(default)]
    #[schemars(default)]
    pub storage_admission: StorageAdmissionConfig,
    #[serde(default)]
    #[schemars(default)]
    pub storage_deadlines: StorageDeadlinesConfig,
}

fn default_backends() -> Backends {
    Backends::sqlite_default()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct Tracing {
    #[serde(default = "default_tracing_log_level")]
    #[schemars(default = "default_tracing_log_level")]
    pub log_level: Option<String>,
}

impl Default for Tracing {
    fn default() -> Self {
        Self {
            log_level: default_tracing_log_level(),
        }
    }
}

fn default_tracing_log_level() -> Option<String> {
    Some(DEFAULT_TRACING_LOG_LEVEL.to_string())
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct MetricsConfig {
    #[serde(default = "default_true")]
    #[schemars(default = "default_true")]
    pub enabled: bool,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct RuntimeFeatures {
    /// Enable optional background jobs. Accepted DynamoDB table creations and
    /// deletions always run to completion on a running native store.
    #[serde(default = "default_true")]
    #[schemars(default = "default_true")]
    pub enable_background_workers: bool,
    /// Seconds the HTTP server drains after a shutdown signal.
    #[serde(default = "default_runtime_shutdown_grace_seconds")]
    #[schemars(default = "default_runtime_shutdown_grace_seconds")]
    pub shutdown_grace_seconds: u64,
    /// Tokio worker threads; absent uses the available parallelism.
    #[serde(default)]
    #[schemars(default)]
    pub worker_threads: Option<std::num::NonZeroUsize>,
    /// Starts the tokio console layer; needs the `tokio-console` build feature.
    #[serde(default)]
    #[schemars(default)]
    pub tokio_console: bool,
}

impl Default for RuntimeFeatures {
    fn default() -> Self {
        Self {
            enable_background_workers: true,
            shutdown_grace_seconds: default_runtime_shutdown_grace_seconds(),
            worker_threads: None,
            tokio_console: false,
        }
    }
}

fn default_runtime_shutdown_grace_seconds() -> u64 {
    DEFAULT_RUNTIME_SHUTDOWN_GRACE_SECONDS
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
pub struct Jobs {
    #[serde(default = "default_jobs_gsi_backfill_interval_ms")]
    #[schemars(default = "default_jobs_gsi_backfill_interval_ms")]
    pub gsi_backfill_interval_ms: u64,
}

impl Default for Jobs {
    fn default() -> Self {
        Self {
            gsi_backfill_interval_ms: default_jobs_gsi_backfill_interval_ms(),
        }
    }
}

fn default_jobs_gsi_backfill_interval_ms() -> u64 {
    DEFAULT_JOBS_GSI_BACKFILL_INTERVAL_MS
}
