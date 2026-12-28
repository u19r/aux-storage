use bytes::{BufMut, BytesMut};
use storage_types::TimestampMillis;

use crate::{
    codec,
    constants::{EXECUTION_LEASE_MS, LEASE_SELF_FENCE_MS},
    errors::CodecError,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FlushMarker {
    pub epoch: u32,
    pub sequence: u32,
}

#[derive(Clone, Copy)]
pub struct MarkerValue {
    pub marker: FlushMarker,
    pub lease_due: TimestampMillis,
}

impl MarkerValue {
    pub fn opened(epoch: u32, now: TimestampMillis) -> Self {
        Self {
            marker: FlushMarker { epoch, sequence: 0 },
            lease_due: now + EXECUTION_LEASE_MS,
        }
    }

    pub fn next(self, now: TimestampMillis) -> Result<Self, CodecError> {
        let sequence = self
            .marker
            .sequence
            .checked_add(1)
            .ok_or(CodecError::Invalid)?;
        let lease_due = if now + EXECUTION_LEASE_MS / 2 > self.lease_due {
            now + EXECUTION_LEASE_MS
        } else {
            self.lease_due
        };
        Ok(Self {
            marker: FlushMarker {
                sequence,
                ..self.marker
            },
            lease_due,
        })
    }

    pub fn lapsed(self, now: TimestampMillis) -> bool {
        now + LEASE_SELF_FENCE_MS >= self.lease_due
    }

    pub(crate) fn encode_fields(&self, out: &mut BytesMut) {
        out.put_u32(self.marker.epoch);
        out.put_u32(self.marker.sequence);
        out.put_i64(self.lease_due.timestamp_millis());
    }

    pub(crate) fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let epoch = codec::number(input)?;
        let sequence = codec::number(input)?;
        let lease_due = TimestampMillis::from_timestamp(i64::from_be_bytes(codec::fixed(input)?));
        Ok(Self {
            marker: FlushMarker { epoch, sequence },
            lease_due,
        })
    }
}
