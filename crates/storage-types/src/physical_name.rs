//! Physical storage naming shared by every backend.
//!
//! Logical name newtypes (e.g. [`TableName`](crate::TableName),
//! [`IndexName`](crate::IndexName)) live alongside these wrappers.

use std::borrow::Cow;

/// `AttributeName` newtype ensures we sanitize once and reuse.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttributeName(String);

impl AttributeName {
    #[must_use]
    pub fn new(raw: &str) -> Self {
        Self(Self::sanitize(raw).into_owned())
    }

    /// A physical statement can borrow a name that needs no substitutions.
    #[must_use]
    pub fn sanitize(raw: &str) -> Cow<'_, str> {
        if raw.contains(['-', ' ']) {
            Cow::Owned(raw.replace(['-', ' '], "_"))
        } else {
            Cow::Borrowed(raw)
        }
    }

    #[must_use]
    pub fn sanitized(&self) -> &str {
        &self.0
    }
}
