//! One decision owns wake-up and durable delivery for every target phase.
use bytes::{BufMut, BytesMut};

use crate::{
    codec::{self, Record},
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, NodeIncarnation, PendingId},
    execution_port::{ExecutionKey, ExecutionPart, ExecutionWrite, ExecutionWrites},
    execution_record::{ExecutionPhase, ExecutionRecord},
    execution_transition::{PhaseEvent, Transition, next_phase},
    shard_rows::ReadyReason,
    wire::{Frame, NotificationId},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Caller {
    pub id: ExecutionId,
    pub completion_id: u32,
    pub generation: u64,
}

impl Caller {
    pub(crate) fn encode(self, out: &mut BytesMut) {
        out.put_slice(&self.id.to_bytes());
        out.put_u32(self.completion_id);
        out.put_u64(self.generation);
    }
    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            id: ExecutionId::from_bytes(codec::fixed(input)?),
            completion_id: codec::number(input)?,
            generation: u64::from_be_bytes(codec::fixed(input)?),
        })
    }
}

impl NotificationId {
    pub(crate) fn encode(&self, out: &mut BytesMut) {
        match self {
            Self::Completion(id) => {
                out.put_u8(0);
                out.put_u32(*id);
            }
            Self::Signal(id) => {
                out.put_u8(1);
                out.put_u32(*id);
            }
            Self::Named(name) => {
                out.put_u8(2);
                codec::put_bytes(out, name.as_bytes());
            }
        }
    }
    pub(crate) fn decode(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(match codec::byte(input)? {
            0 => Self::Completion(codec::number(input)?),
            1 => Self::Signal(codec::number(input)?),
            2 => Self::Named(codec::text(input)?),
            _ => return Err(CodecError::Invalid),
        })
    }
}

pub(crate) fn notify_running(
    address: ExecutionAddress,
    frame: Frame,
    writes: &mut ExecutionWrites,
) {
    writes.push(ExecutionWrite::TouchWake(address.wake_slot()));
    writes.push(ExecutionWrite::Put(
        ExecutionKey::Inbound(address.namespace, address.id, None),
        frame.into_bytes(),
    ));
}

pub(crate) fn notify(
    address: ExecutionAddress,
    record: Option<&mut ExecutionRecord>,
    frame: Frame,
    writes: &mut ExecutionWrites,
) -> Result<(), ExecutionError> {
    if let Some(record) = record {
        deliver(address, record, frame, None, writes)?;
    }
    Ok(())
}

pub(crate) fn notify_local(
    address: ExecutionAddress,
    record: Option<ExecutionRecord>,
    frame: Frame,
    local: Option<(NodeIncarnation, storage_types::TimestampMillis)>,
    writes: &mut ExecutionWrites,
) -> Result<Option<crate::execution_store::Takeover>, ExecutionError> {
    let Some(mut record) = record else {
        return Ok(None);
    };
    let resume = deliver(address, &mut record, frame, local, writes)?;
    resume
        .map(|(node, now)| {
            crate::execution_store::Takeover::local(address, record, node, now, writes)
        })
        .transpose()
}

fn deliver(
    address: ExecutionAddress,
    record: &mut ExecutionRecord,
    frame: Frame,
    local: Option<(NodeIncarnation, storage_types::TimestampMillis)>,
    writes: &mut ExecutionWrites,
) -> Result<Option<(NodeIncarnation, storage_types::TimestampMillis)>, ExecutionError> {
    if record.phase == ExecutionPhase::Completed {
        return Ok(None);
    }
    let awaited = record.phase == ExecutionPhase::Suspended && resumes(record, &frame)?;
    let next = next_phase(
        record.phase,
        PhaseEvent::Notified {
            awaited,
            local: local.map(|(node, _)| node),
        },
    );
    if matches!(record.phase, ExecutionPhase::Running(_)) {
        notify_running(address, frame, writes);
        return Ok(None);
    }
    writes.push(ExecutionWrite::Put(
        ExecutionKey::Inbound(address.namespace, address.id, None),
        frame.into_bytes(),
    ));
    if next != record.phase {
        if matches!(next, ExecutionPhase::Running(_)) {
            return Ok(local);
        }
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            record.random_seed,
        );
        transition.become_ready(record, ReadyReason::Resume);
        transition.put(ExecutionPart::Record, record.encode());
        writes.extend(transition.writes);
    }
    Ok(None)
}

fn resumes(record: &ExecutionRecord, frame: &Frame) -> Result<bool, ExecutionError> {
    let version = record.pin.ok_or(ExecutionError::JournalMismatch)?.version;
    let identity = frame
        .notification_id(version)?
        .ok_or(ExecutionError::JournalMismatch)?;
    Ok(identity == NotificationId::Signal(1) || record.awaiting.contains(&identity))
}
