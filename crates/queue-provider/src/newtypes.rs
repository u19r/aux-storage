use std::{fmt, ops::Deref, str::FromStr};

use base64::{Engine as _, engine::general_purpose::URL_SAFE};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::constants::{MESSAGE_ID_LEN, MESSAGE_ID_TEXT_LEN};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MessageId([u8; MESSAGE_ID_LEN]);

impl MessageId {
    #[must_use]
    pub fn from_bytes(bytes: [u8; MESSAGE_ID_LEN]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8; MESSAGE_ID_LEN] {
        &self.0
    }

    #[must_use]
    pub fn random() -> Self {
        Self::from_uuid(storage_types::ambient::uuid_v4())
    }

    #[must_use]
    pub fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid.into_bytes())
    }
}

impl Default for MessageId {
    fn default() -> Self {
        Self([0u8; MESSAGE_ID_LEN])
    }
}

/// A message id text that is not a 36-character hyphenated UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidMessageId;

impl fmt::Display for InvalidMessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("message id is not a hyphenated UUID")
    }
}

impl std::error::Error for InvalidMessageId {}

impl fmt::Display for MessageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&Uuid::from_bytes(self.0).hyphenated(), f)
    }
}

impl FromStr for MessageId {
    type Err = InvalidMessageId;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        // Only the hyphenated form has 36 characters; simple (32), braced (38)
        // and URN (45) forms fail here.
        if value.len() != MESSAGE_ID_TEXT_LEN {
            return Err(InvalidMessageId);
        }
        Uuid::try_parse(value)
            .map(|uuid| Self(uuid.into_bytes()))
            .map_err(|_| InvalidMessageId)
    }
}

impl Serialize for MessageId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where S: Serializer {
        let mut buffer = Uuid::encode_buffer();
        serializer.serialize_str(
            Uuid::from_bytes(self.0)
                .hyphenated()
                .encode_lower(&mut buffer),
        )
    }
}

impl<'de> Deserialize<'de> for MessageId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where D: Deserializer<'de> {
        let s = String::deserialize(deserializer)?;
        MessageId::from_str(&s).map_err(serde::de::Error::custom)
    }
}

impl Deref for MessageId {
    type Target = [u8; MESSAGE_ID_LEN];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl From<&MessageId> for String {
    fn from(value: &MessageId) -> Self {
        value.to_string()
    }
}

impl From<String> for MessageId {
    fn from(value: String) -> Self {
        MessageId::from_str(&value).unwrap_or_default()
    }
}

impl From<&str> for MessageId {
    fn from(value: &str) -> Self {
        MessageId::from_str(value).unwrap_or_default()
    }
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct ReceiptHandle(pub String);

/// What a receipt handle text decodes to. One classification owns both the
/// refusal decision and the AWS text of a malformed handle.
pub(crate) enum DecodedReceipt {
    /// A handle this service minted: it names the queue it was issued for.
    Minted {
        lease_id: Uuid,
        message_id: MessageId,
        queue_id: crate::QueueId,
        queue_name: String,
    },
    /// Text of the standard base64 alphabet that is not a handle (probe 4).
    Unrecognised,
    /// Text with a character outside that alphabet (suite scripts).
    NotBase64,
}

const RECEIPT_HEADER: usize = 2 + 16 + MESSAGE_ID_LEN + 16;

impl crate::QueueLease {
    /// The message ID locates the row. Only a full match, including the
    /// independent nonce, authorizes a change to the current lease.
    #[must_use]
    pub fn receipt(
        self,
        message_id: MessageId,
        queue_id: crate::QueueId,
        name: &str,
    ) -> ReceiptHandle {
        let bytes = [
            &[b'Q', name.len() as u8][..],
            queue_id.0.as_bytes(),
            message_id.as_bytes(),
            self.id.as_bytes(),
            name.as_bytes(),
        ]
        .concat();
        ReceiptHandle(URL_SAFE.encode(bytes))
    }
}

impl ReceiptHandle {
    pub(crate) fn decode_for(&self, queue_name: &str) -> DecodedReceipt {
        // AWS accepts a complete handle followed by an extraneous suffix.
        // The length byte distinguishes names sharing a prefix.
        let length = (RECEIPT_HEADER + queue_name.len()).div_ceil(3) * 4;
        if self.0.len() > length
            && let Some(prefix) = self.0.get(..length)
            && let decoded @ DecodedReceipt::Minted { .. } = Self::decode(prefix)
        {
            return decoded;
        }
        Self::decode(&self.0)
    }

    pub(crate) fn decode(text: &str) -> DecodedReceipt {
        let unrecognised = || {
            if text
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '/' | '='))
            {
                DecodedReceipt::Unrecognised
            } else {
                DecodedReceipt::NotBase64
            }
        };
        let Ok(bytes) = URL_SAFE.decode(text) else {
            return unrecognised();
        };
        let Some((header, name)) = bytes.split_at_checked(RECEIPT_HEADER) else {
            return unrecognised();
        };
        let (Ok(queue_id), Ok(id), Ok(lease_id), Ok(name)) = (
            header[2..18].try_into(),
            header[18..34].try_into(),
            header[34..].try_into(),
            std::str::from_utf8(name),
        ) else {
            return unrecognised();
        };
        if header[0] != b'Q' || usize::from(header[1]) != name.len() || name.is_empty() {
            return unrecognised();
        }
        DecodedReceipt::Minted {
            lease_id: Uuid::from_bytes(lease_id),
            message_id: MessageId::from_bytes(id),
            queue_id: crate::QueueId(Uuid::from_bytes(queue_id)),
            queue_name: name.to_owned(),
        }
    }
}

impl From<&str> for ReceiptHandle {
    fn from(value: &str) -> Self {
        ReceiptHandle(value.to_string())
    }
}

impl Deref for ReceiptHandle {
    type Target = String;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::fmt::Display for ReceiptHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
