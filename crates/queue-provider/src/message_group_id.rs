//! A checked standard-queue tenant identifier.

use std::{fmt, ops::Deref};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MessageGroupId(String);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidMessageGroupId;

impl fmt::Display for InvalidMessageGroupId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "MessageGroupId must contain 1 to 128 ASCII letters, digits, or punctuation \
             characters.",
        )
    }
}

impl std::error::Error for InvalidMessageGroupId {}

impl TryFrom<String> for MessageGroupId {
    type Error = InvalidMessageGroupId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty()
            || value.len() > 128
            || !value.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(InvalidMessageGroupId);
        }
        Ok(Self(value))
    }
}

impl From<MessageGroupId> for String {
    fn from(value: MessageGroupId) -> Self {
        value.0
    }
}

impl Deref for MessageGroupId {
    type Target = str;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl fmt::Display for MessageGroupId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Serialize for MessageGroupId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for MessageGroupId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::try_from(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}
