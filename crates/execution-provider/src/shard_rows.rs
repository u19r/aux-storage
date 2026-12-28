use bytes::{BufMut, BytesMut};

use crate::{
    codec::{self, Record},
    errors::CodecError,
    execution_id::{ExecutionId, PendingId, RoutingKey},
};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ReadyReason {
    Start,
    Resume,
    Retry,
    LeaseExpired,
    Yielded,
}

pub struct ReadyRoute {
    pub service: crate::service_definition::ServiceName,
    pub endpoint: Option<crate::execution_id::EndpointId>,
}

pub struct ReadyEntry {
    pub route: Option<ReadyRoute>,
    pub id: PendingId,
    pub generation: u64,
    pub reason: ReadyReason,
}

impl ReadyEntry {
    /// Decode the ordered waiting-row view supplied by
    /// `ExecutionRead::WaitingHead`.
    pub fn from_waiting_row(row: &[u8]) -> Result<ExecutionId, crate::errors::CodecError> {
        let (stamp, entry) = row
            .split_first_chunk::<12>()
            .ok_or(crate::errors::CodecError::Invalid)?;
        Ok(Self::decode(entry)?.execution_id(*stamp))
    }

    pub fn execution_id(&self, stamp: [u8; 12]) -> ExecutionId {
        match self.id {
            PendingId::Known(id) => id,
            PendingId::Versionstamped(routing) => {
                let mut uuid = [0; 16];
                uuid[..12].copy_from_slice(&stamp);
                ExecutionId { routing, uuid }
            }
        }
    }
}

impl Record for ReadyEntry {
    fn encode_fields(&self, out: &mut BytesMut) {
        codec::put_optional(out, self.route.as_ref(), |out, route| {
            codec::put_bytes(out, route.service.as_str().as_bytes());
            codec::put_optional(out, route.endpoint, |out, id| out.put_slice(&id.0));
        });
        out.put_u8(self.reason as u8);
        out.put_u64(self.generation);
        match self.id {
            PendingId::Versionstamped(routing) => {
                out.put_u8(0);
                out.put_u64(routing.0);
            }
            PendingId::Known(id) => {
                out.put_u8(1);
                out.put_slice(&id.to_bytes());
            }
        }
    }
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let route = codec::optional(input, |input| {
            Ok(ReadyRoute {
                service: crate::service_definition::ServiceName::parse(codec::text(input)?)
                    .map_err(|_| CodecError::Invalid)?,
                endpoint: codec::optional(input, |input| {
                    Ok(crate::execution_id::EndpointId(codec::fixed(input)?))
                })?,
            })
        })?;
        let reason = match codec::byte(input)? {
            0 => ReadyReason::Start,
            1 => ReadyReason::Resume,
            2 => ReadyReason::Retry,
            3 => ReadyReason::LeaseExpired,
            4 => ReadyReason::Yielded,
            _ => return Err(CodecError::Invalid),
        };
        let generation = u64::from_be_bytes(codec::fixed(input)?);
        let id = if codec::flag(input)? {
            PendingId::Known(ExecutionId::from_bytes(codec::fixed(input)?))
        } else {
            PendingId::Versionstamped(RoutingKey(u64::from_be_bytes(codec::fixed(input)?)))
        };
        Ok(Self {
            reason,
            generation,
            id,
            route,
        })
    }
}
