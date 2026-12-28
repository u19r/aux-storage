use std::time::Duration;

use execution_provider::wire::Failure;

/// How a handler or a step fails.
///
/// `?` on any other error gives `Retry`. This type does not implement
/// `std::error::Error`, because that would make the conversion ambiguous.
#[derive(Clone)]
pub enum HandlerError {
    /// Completes the execution, or the step, with a failure that callers see.
    Terminal(Failure),
    /// Ends the attempt. The retry policy of the service decides what follows.
    Retry {
        failure: Failure,
        /// Overrides the delay of the retry policy.
        delay: Option<Duration>,
    },
}

impl HandlerError {
    pub fn terminal(code: u32, message: impl Into<String>) -> Self {
        Self::Terminal(Failure::new(code, message))
    }

    pub fn retry(message: impl Into<String>) -> Self {
        Self::Retry {
            failure: Failure::new(500, message),
            delay: None,
        }
    }

    pub fn retry_after(message: impl Into<String>, delay: Duration) -> Self {
        Self::Retry {
            failure: Failure::new(500, message),
            delay: Some(delay),
        }
    }

    pub fn failure(&self) -> &Failure {
        match self {
            Self::Terminal(failure) | Self::Retry { failure, .. } => failure,
        }
    }

    pub(crate) fn cancelled() -> Self {
        Self::terminal(409, "cancelled")
    }

    pub(crate) fn mismatch(message: impl Into<String>) -> Self {
        Self::Retry {
            failure: Failure::new(JOURNAL_MISMATCH, message),
            delay: None,
        }
    }
}

/// The code that service SDKs report when a handler no longer matches its
/// journal.
const JOURNAL_MISMATCH: u32 = 570;

impl<E: std::error::Error> From<E> for HandlerError {
    fn from(error: E) -> Self {
        Self::retry(error.to_string())
    }
}
