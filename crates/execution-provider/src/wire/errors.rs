/// Protocol failures expose a stable category, never the offending payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolFault {
    #[error("state write from shared handler")]
    StateWriteFromSharedHandler,
    #[error("invalid request identity claims")]
    InvalidIdentity,
    #[error("unsupported protocol version")]
    UnsupportedVersion,
    #[error("invalid service manifest")]
    InvalidManifest,
    #[error("invalid identifier")]
    InvalidId,
    #[error("unknown frame type")]
    UnknownKind,
    #[error("invalid frame flags")]
    InvalidFlags,
    #[error("incomplete frame")]
    TruncatedFrame,
    #[error("frame exceeds entry size limit")]
    OversizedFrame,
    #[error("invalid protocol message")]
    InvalidMessage,
}

impl ProtocolFault {
    pub fn code(self) -> u32 {
        match self {
            Self::StateWriteFromSharedHandler => 571,
            Self::OversizedFrame => 413,
            _ => 500,
        }
    }
}
