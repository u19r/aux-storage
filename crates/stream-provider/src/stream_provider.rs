//! Stream limit validation.
use crate::{
    constants::STREAM_LIMITS,
    errors::{StreamError, StreamResult, StreamValidationKind},
};

/// Validate that a limit is between 1 and 1000 inclusive
pub fn validate_limit(limit: u32) -> StreamResult<std::num::NonZeroU32> {
    STREAM_LIMITS
        .validate(limit)
        .ok()
        .and_then(std::num::NonZeroU32::new)
        .ok_or_else(|| StreamError::validation(StreamValidationKind::InvalidLimit))
}
