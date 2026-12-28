use std::{
    num::{NonZeroU32, NonZeroUsize},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use bg_jobs_tokio::{QueueConsumer, QueueHealth, QueueOutcome};
use tokio::{sync::watch, task::JoinError};

use crate::{
    QueueManager,
    constants::{DEFAULT_JOB_VISIBILITY_TIMEOUT_SECS, DEFAULT_MAXIMUM_JOB_WORKERS},
    immediate_queue_worker::ImmediateQueueWorker,
};

#[derive(Debug, thiserror::Error)]
pub enum ImmediateJobQueueError {
    #[error("{message}")]
    Message { message: String },
}

impl ImmediateJobQueueError {
    #[must_use]
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message {
            message: message.into(),
        }
    }
}

/// Business decoding remains with the consumer of the queue facade.
#[async_trait]
pub trait ImmediateJobHandler: Send + Sync {
    async fn handle(&self, body: &str) -> Result<QueueOutcome, ImmediateJobQueueError>;

    /// Longest that `handle` may take for this message. The runner drops it
    /// then, so the limit must exceed the longest honest run.
    fn time_limit(&self, body: &str) -> Duration;

    /// Reports a `handle` that was dropped at its time limit, and settles its
    /// message. Neither the attempts nor the dead-letter queue of the runner
    /// apply to it.
    fn settlement_after_cut(&self, body: &str) -> QueueOutcome;
}

#[derive(Debug, Clone)]
pub struct ImmediateJobQueueRuntime {
    pub manager: Arc<QueueManager>,
    pub queue_url: String,
}

#[derive(Debug, Clone)]
pub struct ImmediateJobRunnerConfig {
    pub maximum_job_workers: usize,
    pub visibility_timeout_secs: u32,
    pub maximum_attempts: NonZeroU32,
}

impl Default for ImmediateJobRunnerConfig {
    fn default() -> Self {
        Self {
            maximum_job_workers: usize::try_from(DEFAULT_MAXIMUM_JOB_WORKERS).unwrap_or(4),
            visibility_timeout_secs: DEFAULT_JOB_VISIBILITY_TIMEOUT_SECS,
            maximum_attempts: NonZeroU32::new(crate::constants::DEFAULT_MAXIMUM_JOB_ATTEMPTS)
                .unwrap_or(NonZeroU32::MIN),
        }
    }
}

/// Successful queue I/O, including an empty receive and visibility renewal.
/// Reading this handle never makes a queue request.
#[derive(Debug, Clone)]
pub struct ImmediateJobRunnerProgress {
    last_success: Arc<AtomicI64>,
}

impl Default for ImmediateJobRunnerProgress {
    fn default() -> Self {
        Self {
            last_success: Arc::new(AtomicI64::new(i64::MIN)),
        }
    }
}

impl ImmediateJobRunnerProgress {
    pub fn last_successful_progress(&self) -> Option<storage_types::TimestampMillis> {
        let observed_at = self.last_success.load(Ordering::Relaxed);
        (observed_at != i64::MIN)
            .then(|| storage_types::TimestampMillis::from_timestamp(observed_at))
    }

    pub(super) fn record_success(&self) {
        self.last_success.fetch_max(
            storage_types::TimestampMillis::now().timestamp_millis(),
            Ordering::Relaxed,
        );
    }
}

/// A runner whose source and dead-letter queues are ready before workers start.
pub struct ImmediateJobRunner {
    consumer: QueueConsumer<ImmediateQueueWorker>,
    progress: ImmediateJobRunnerProgress,
}

impl ImmediateJobQueueRuntime {
    pub async fn prepare_runner(
        self,
        handler: Arc<dyn ImmediateJobHandler>,
        config: ImmediateJobRunnerConfig,
    ) -> Result<ImmediateJobRunner, crate::QueueError> {
        let dead_letter_queue_url = self
            .manager
            .create_queue(crate::CreateQueueRequest {
                queue_name: format!(
                    "background-jobs-dlq-{:x}",
                    md5::compute(self.queue_url.as_bytes())
                ),
                attributes: Some(std::collections::HashMap::from([(
                    "MessageRetentionPeriod".into(),
                    crate::MAX_MESSAGE_RETENTION_SECONDS.to_string(),
                )])),
                ..Default::default()
            })
            .await?
            .queue_url;
        let concurrency =
            NonZeroUsize::new(config.maximum_job_workers).unwrap_or(NonZeroUsize::MIN);
        let heartbeat =
            NonZeroU32::new(config.visibility_timeout_secs / 3).unwrap_or(NonZeroU32::MIN);
        let worker = Arc::new(ImmediateQueueWorker::new(
            self,
            handler,
            config,
            dead_letter_queue_url,
        ));
        Ok(ImmediateJobRunner {
            progress: worker.progress(),
            consumer: QueueConsumer::new(worker, concurrency, heartbeat),
        })
    }
}

impl ImmediateJobRunner {
    pub fn progress(&self) -> ImmediateJobRunnerProgress {
        self.progress.clone()
    }

    /// Whether the workers of this process still work.
    pub fn health(&self) -> QueueHealth {
        self.consumer.health()
    }

    pub async fn run_until_shutdown(
        self,
        shutdown: watch::Receiver<bool>,
    ) -> Result<(), JoinError> {
        self.consumer.run_until_shutdown(shutdown).await
    }
}
