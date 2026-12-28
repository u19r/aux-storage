#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid name")]
pub struct InvalidName;

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("unknown execution record version {0}")]
    UnknownVersion(u8),
    #[error("invalid execution record")]
    Invalid,
    #[error("trailing bytes in execution record")]
    TrailingBytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidRequest {
    #[error("invalid request body")]
    Body,
    #[error("invalid ingress path")]
    Path,
    #[error("invalid delay")]
    Delay,
    #[error("delay requires a send")]
    DelayOnCall,
    #[error("invalid namespace name")]
    Namespace,
    #[error("invalid endpoint address")]
    Address,
    #[error("other handlers are hosted under this endpoint name")]
    HostedEndpoint,
    #[error("invalid discovery headers")]
    Headers,
    #[error("service type change requires force or breaking")]
    BreakingChange,
    #[error("catalog limit exceeded")]
    CatalogLimit,
    #[error("namespace is being deleted")]
    Deleting,
    #[error("invocation has not completed")]
    StillRunning,
    #[error("workflow runs cannot be restarted")]
    WorkflowRestart,
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("invocation not found")]
    NotFound,
    #[error("execution ownership changed")]
    Fenced,
    #[error("journal entry too large")]
    EntryTooLarge,
    #[error("invalid journal")]
    JournalMismatch,
    #[error("execution capacity unavailable")]
    Capacity,
    #[error("service not found")]
    ServiceNotFound,
    #[error("service or handler not found")]
    HandlerNotFound,
    #[error(transparent)]
    EndpointUnavailable(#[from] EndpointFault),
    #[error("namespace not found")]
    NamespaceNotFound,
    #[error("endpoint not found")]
    EndpointNotFound,
    #[error(transparent)]
    InvalidRequest(#[from] InvalidRequest),
    #[error("unknown commit outcome")]
    UnknownOutcome,
    #[error(transparent)]
    ProtocolViolation(#[from] crate::wire::ProtocolFault),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("unexpected second decision wave")]
    SecondWaveUnplanned,
    #[error("storage operation failed")]
    Storage(storage_types::StorageError),
}

impl ExecutionError {
    /// Names the error for a client in another process.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "not-found",
            Self::Fenced => "fenced",
            Self::EntryTooLarge => "entry-too-large",
            Self::JournalMismatch => "journal-mismatch",
            Self::Capacity => "capacity",
            Self::ServiceNotFound => "service-not-found",
            Self::HandlerNotFound => "handler-not-found",
            Self::EndpointUnavailable(_) => "endpoint-unavailable",
            Self::NamespaceNotFound => "namespace-not-found",
            Self::EndpointNotFound => "endpoint-not-found",
            Self::InvalidRequest(request) => request.code(),
            Self::UnknownOutcome => "unknown-outcome",
            Self::ProtocolViolation(_) => "protocol-violation",
            Self::Codec(_) => "codec",
            Self::SecondWaveUnplanned => "second-wave",
            Self::Storage(_) => "storage",
        }
    }

    /// The closest error in this process. Details stay in the server's log.
    #[must_use]
    pub fn from_code(code: &str) -> Option<Self> {
        Some(match code {
            "not-found" => Self::NotFound,
            "fenced" => Self::Fenced,
            "entry-too-large" => Self::EntryTooLarge,
            "journal-mismatch" => Self::JournalMismatch,
            "capacity" => Self::Capacity,
            "service-not-found" => Self::ServiceNotFound,
            "handler-not-found" => Self::HandlerNotFound,
            "endpoint-unavailable" => Self::EndpointUnavailable(EndpointFault::Transport),
            "namespace-not-found" => Self::NamespaceNotFound,
            "endpoint-not-found" => Self::EndpointNotFound,
            "unknown-outcome" => Self::UnknownOutcome,
            "protocol-violation" => {
                Self::ProtocolViolation(crate::wire::ProtocolFault::InvalidMessage)
            }
            "codec" => Self::Codec(CodecError::Invalid),
            "second-wave" => Self::SecondWaveUnplanned,
            "storage" => Self::Storage(storage_types::StorageError::service_unavailable(1)),
            code => Self::InvalidRequest(InvalidRequest::from_code(code)?),
        })
    }
}

impl InvalidRequest {
    const CODES: [(&'static str, Self); 13] = [
        ("invalid-body", Self::Body),
        ("invalid-path", Self::Path),
        ("invalid-delay", Self::Delay),
        ("delay-on-call", Self::DelayOnCall),
        ("invalid-namespace", Self::Namespace),
        ("invalid-address", Self::Address),
        ("hosted-endpoint", Self::HostedEndpoint),
        ("invalid-headers", Self::Headers),
        ("breaking-change", Self::BreakingChange),
        ("catalog-limit", Self::CatalogLimit),
        ("namespace-deleting", Self::Deleting),
        ("still-running", Self::StillRunning),
        ("workflow-restart", Self::WorkflowRestart),
    ];

    fn code(&self) -> &'static str {
        Self::CODES
            .into_iter()
            .find(|(_, request)| request == self)
            .map_or("invalid-body", |(code, _)| code)
    }

    fn from_code(code: &str) -> Option<Self> {
        Self::CODES
            .into_iter()
            .find(|(known, _)| *known == code)
            .map(|(_, request)| request)
    }
}

impl From<storage_types::StorageError> for ExecutionError {
    fn from(error: storage_types::StorageError) -> Self {
        if error.is_commit_unknown() {
            Self::UnknownOutcome
        } else {
            Self::Storage(error)
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EndpointFault {
    #[error("journal entry too large")]
    EntryTooLarge,
    #[error("endpoint stream closed")]
    Closed,
    #[error("invalid endpoint response")]
    InvalidResponse,
    #[error("endpoint transport failed")]
    Transport,
    #[error("endpoint returned status {0}")]
    Status(u16),
    #[error("endpoint transport is unsupported")]
    UnsupportedTransport,
    #[error("endpoint manifest exceeds the size limit")]
    ManifestTooLarge,
    #[error("request signing key could not be loaded or used")]
    SigningKey,
    #[error("system clock precedes the Unix epoch")]
    Clock,
}

pub enum RunFailure {
    StreamEnded,
    Stream(EndpointFault),
    Protocol(crate::wire::ProtocolFault),
    Reported {
        failure: crate::wire::Failure,
        next_retry_delay: Option<u64>,
        behavior: i32,
    },
    LeaseLapsed,
    AbortTimeout,
}
