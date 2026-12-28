use crate::errors::InvalidName;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct NamespaceId(pub u32);

/// Proof of a recent live lookup. The namespace deletion grace covers
/// this lifetime plus the longest native transaction attempt.
#[derive(Clone, Copy)]
pub struct NamespaceAccess {
    pub(crate) id: NamespaceId,
    pub(crate) checked_at: std::time::Instant,
}

impl NamespaceAccess {
    pub fn id(self) -> NamespaceId {
        self.id
    }

    pub fn current(self) -> bool {
        self.checked_at.elapsed() < std::time::Duration::from_secs(5)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct NamespaceName(String);

impl NamespaceName {
    pub fn try_new(name: String) -> Result<Self, InvalidName> {
        if !(1..=63).contains(&name.len())
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return Err(InvalidName);
        }
        Ok(Self(name))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

use bytes::{BufMut, BytesMut};
use storage_types::TimestampMillis;

use crate::{
    codec::{self, Record},
    errors::CodecError,
};

pub(crate) struct NamespaceRecord {
    pub name: NamespaceName,
    pub deleting_since: Option<TimestampMillis>,
    pub endpoints: u32,
    pub services: u32,
}

impl Record for NamespaceRecord {
    fn encode_fields(&self, out: &mut BytesMut) {
        codec::put_bytes(out, self.name.as_str().as_bytes());
        codec::put_optional(out, self.deleting_since, |out, time| {
            out.put_i64(time.timestamp_millis())
        });
        out.put_u32(self.endpoints);
        out.put_u32(self.services);
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            name: NamespaceName::try_new(codec::text(input)?).map_err(|_| CodecError::Invalid)?,
            deleting_since: codec::optional(input, |input| {
                Ok(TimestampMillis::from_timestamp(i64::from_be_bytes(
                    codec::fixed(input)?,
                )))
            })?,
            endpoints: codec::number(input)?,
            services: codec::number(input)?,
        })
    }
}
