use bytes::{BufMut, BytesMut};
use storage_types::{ReadVersion, TimestampMillis};

use crate::{
    codec::{self, Record},
    errors::CodecError,
    execution_address::ExecutionAddress,
    execution_id::{EndpointId, NodeIncarnation},
    limiter::StateAccess,
    notification_effects::Caller,
    owner_lease::MarkerValue,
    service_definition::{HandlerName, ServiceName},
    wire::{NotificationId, ProtocolVersion},
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExecutionPhase {
    Running(NodeIncarnation),
    Ready,
    Queued,
    Completed,
    Suspended,
    Paused,
    PausedAdmission,
    Scheduled(TimestampMillis),
    BackingOff(TimestampMillis),
}

#[derive(Clone)]
pub struct ExecutionTarget {
    pub limit_key: Option<String>,
    pub rules: Vec<crate::rules::RuleLimit>,
    pub service: ServiceName,
    pub handler: HandlerName,
    pub key: Option<String>,
    pub access: StateAccess,
    pub scope: Option<String>,
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct EndpointPin {
    pub endpoint: EndpointId,
    pub version: ProtocolVersion,
}

#[derive(Clone)]
pub struct ExecutionRecord {
    pub owner_marker: Option<MarkerValue>,
    /// Number of limits held in acquisition order.
    pub held: u8,
    pub suspension_count: u32,
    pub awaiting_reported: bool,
    pub target: ExecutionTarget,
    pub phase: ExecutionPhase,
    pub epoch: u32,
    pub pin: Option<EndpointPin>,
    pub entries: u32,
    pub commands: u32,
    pub journal_bytes: u32,
    pub random_seed: u64,
    pub created_at: TimestampMillis,
    pub last_stored_at: TimestampMillis,
    pub retain_until: Option<TimestampMillis>,
    pub retention_ms: i64,
    pub content_type: Option<String>,
    pub set_content_type_if_empty: bool,
    pub retries: u32,
    pub caller: Option<Caller>,
    pub awaiting: Vec<NotificationId>,
}

#[derive(Clone, Copy)]
pub struct ExecutionFence {
    pub(crate) address: ExecutionAddress,
    pub(crate) node: NodeIncarnation,
    pub(crate) generation: u64,
    pub(crate) marker: MarkerValue,
    pub(crate) version: Option<ReadVersion>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FenceVerdict {
    Current,
    AlreadyCommitted,
    Lost,
}

impl ExecutionFence {
    pub fn address(&self) -> ExecutionAddress {
        self.address
    }
    pub fn lease_due(&self) -> TimestampMillis {
        self.marker.lease_due
    }
    pub fn lapsed(&self, now: TimestampMillis) -> bool {
        self.marker.lapsed(now)
    }

    pub(crate) fn judge(&self, record: Option<&ExecutionRecord>) -> FenceVerdict {
        let Some(record) = record else {
            return FenceVerdict::Lost;
        };
        let Some(marker) = record.owner_marker else {
            return FenceVerdict::Lost;
        };
        let expected = self.marker.marker;
        if record.random_seed != self.generation
            || record.epoch != expected.epoch
            || marker.marker.epoch != expected.epoch
        {
            return FenceVerdict::Lost;
        }
        if record.phase != ExecutionPhase::Running(self.node) {
            return FenceVerdict::Lost;
        }
        if marker.marker == expected {
            return FenceVerdict::Current;
        }
        if expected.sequence.checked_add(1) == Some(marker.marker.sequence) {
            return FenceVerdict::AlreadyCommitted;
        }
        FenceVerdict::Lost
    }
}

/// The part of an owner record that a storage decision can change after
/// the SDK command has been planned. The target and payload stay borrowed.
#[derive(Clone, Copy)]
pub(crate) struct JournalProgress {
    pub entries: u32,
    pub bytes: u32,
    pub stored_at: TimestampMillis,
    pub retries: u32,
    pub phase: ExecutionPhase,
}

impl JournalProgress {
    pub fn append(&mut self, size: usize, now: TimestampMillis) {
        self.entries += 1;
        self.bytes += size as u32;
        self.stored_at = now;
        self.retries = 0;
    }
}

impl ExecutionRecord {
    pub(crate) fn progress(&self) -> JournalProgress {
        JournalProgress {
            entries: self.entries,
            bytes: self.journal_bytes,
            stored_at: self.last_stored_at,
            retries: self.retries,
            phase: self.phase,
        }
    }

    pub(crate) fn apply_progress(&mut self, progress: JournalProgress) {
        if self.phase == ExecutionPhase::Suspended
            && matches!(progress.phase, ExecutionPhase::Running(_))
        {
            self.suspension_count = self.suspension_count.saturating_sub(1);
            self.awaiting.clear();
        }
        self.entries = progress.entries;
        self.journal_bytes = progress.bytes;
        self.last_stored_at = progress.stored_at;
        self.retries = progress.retries;
        self.phase = progress.phase;
    }

    pub(crate) fn encode_progress(&self, progress: JournalProgress) -> bytes::Bytes {
        let mut out = BytesMut::new();
        out.put_u8(Self::VERSION);
        self.write_fields(&mut out, progress);
        out.freeze()
    }

    fn write_fields(&self, out: &mut BytesMut, progress: JournalProgress) {
        let resumed = self.phase == ExecutionPhase::Suspended
            && matches!(progress.phase, ExecutionPhase::Running(_));
        codec::put_bytes(out, self.target.service.as_str().as_bytes());
        codec::put_bytes(out, self.target.handler.as_str().as_bytes());
        for text in [
            &self.target.key,
            &self.target.scope,
            &self.target.idempotency_key,
        ] {
            codec::put_optional(out, text.as_deref(), |out, value| {
                codec::put_bytes(out, value.as_bytes())
            });
        }
        self.target.access.encode(out);
        progress.phase.encode(out);
        out.put_u32(self.epoch);
        codec::put_optional(out, self.pin, |out, pin| {
            out.put_slice(&pin.endpoint.0);
            out.put_u8(pin.version as u8);
        });
        out.put_u32(progress.entries);
        out.put_u32(self.commands);
        out.put_u32(progress.bytes);
        out.put_u64(self.random_seed);
        out.put_i64(self.created_at.timestamp_millis());
        out.put_i64(progress.stored_at.timestamp_millis());
        codec::put_optional(out, self.retain_until, |out, time| {
            out.put_i64(time.timestamp_millis())
        });
        out.put_i64(self.retention_ms);
        codec::put_optional(out, self.content_type.as_ref(), |out, value| {
            codec::put_bytes(out, value.as_bytes())
        });
        out.put_u8(u8::from(self.set_content_type_if_empty));
        out.put_u32(progress.retries);
        codec::put_optional(out, self.caller, |out, caller| caller.encode(out));
        codec::put_list(
            out,
            if resumed {
                &[]
            } else {
                self.awaiting.as_slice()
            },
            |out, id| id.encode(out),
        );
        out.put_u8(self.held);
        codec::put_optional(out, self.target.limit_key.as_deref(), |out, key| {
            codec::put_bytes(out, key.as_bytes())
        });
        codec::put_list(out, &self.target.rules, |out, rule| {
            codec::put_bytes(out, rule.path.as_bytes());
            out.put_u32(rule.capacity);
        });
        out.put_u32(self.suspension_count.saturating_sub(u32::from(resumed)));
        out.put_u8(u8::from(self.awaiting_reported));
        codec::put_optional(out, self.owner_marker, |out, value| {
            value.encode_fields(out)
        });
    }
}

impl Record for ExecutionRecord {
    const VERSION: u8 = 2;
    fn encode_fields(&self, out: &mut BytesMut) {
        self.write_fields(out, self.progress());
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let mut record = Self {
            owner_marker: None,
            target: ExecutionTarget {
                limit_key: None,
                rules: vec![],
                service: ServiceName::parse(codec::text(input)?)
                    .map_err(|_| CodecError::Invalid)?,
                handler: HandlerName::parse(codec::text(input)?)
                    .map_err(|_| CodecError::Invalid)?,
                key: codec::optional(input, codec::text)?,
                scope: codec::optional(input, codec::text)?,
                idempotency_key: codec::optional(input, codec::text)?,
                access: StateAccess::decode(input)?,
            },
            phase: ExecutionPhase::decode(input)?,
            epoch: codec::number(input)?,
            pin: codec::optional(input, |input| {
                let endpoint = EndpointId(codec::fixed(input)?);
                let n = u32::from(codec::byte(input)?);
                Ok(EndpointPin {
                    endpoint,
                    version: ProtocolVersion::negotiate(n, n).map_err(|_| CodecError::Invalid)?,
                })
            })?,
            entries: codec::number(input)?,
            commands: codec::number(input)?,
            journal_bytes: codec::number(input)?,
            random_seed: u64::from_be_bytes(codec::fixed(input)?),
            created_at: timestamp(input)?,
            last_stored_at: timestamp(input)?,
            retain_until: codec::optional(input, timestamp)?,
            retention_ms: i64::from_be_bytes(codec::fixed(input)?),
            content_type: codec::optional(input, codec::text)?,
            set_content_type_if_empty: codec::flag(input)?,
            retries: codec::number(input)?,
            caller: codec::optional(input, Caller::decode)?,
            awaiting: codec::list(input, NotificationId::decode)?,
            held: codec::byte(input)?,
            suspension_count: 0,
            awaiting_reported: false,
        };
        record.target.limit_key = codec::optional(input, codec::text)?;
        record.target.rules = codec::list(input, |input| {
            Ok(crate::rules::RuleLimit {
                path: codec::text(input)?,
                capacity: codec::number(input)?,
            })
        })?;
        record.suspension_count = codec::number(input)?;
        record.awaiting_reported = codec::flag(input)?;
        record.owner_marker = codec::optional(input, MarkerValue::decode_fields)?;
        if record.target.rules.len() > 3 || usize::from(record.held) > record.target.limit_count() {
            return Err(CodecError::Invalid);
        }
        Ok(record)
    }
}

fn timestamp(input: &mut &[u8]) -> Result<TimestampMillis, CodecError> {
    Ok(TimestampMillis::from_timestamp(i64::from_be_bytes(
        codec::fixed(input)?,
    )))
}

impl ExecutionPhase {
    fn encode(self, out: &mut BytesMut) {
        match self {
            Self::Running(node) => {
                out.put_u8(0);
                out.put_slice(&node.0);
            }
            Self::Queued => out.put_u8(7),
            Self::Ready => out.put_u8(1),
            Self::Completed => out.put_u8(2),
            Self::Suspended => out.put_u8(3),
            Self::Paused => out.put_u8(4),
            Self::PausedAdmission => out.put_u8(8),
            Self::Scheduled(time) => {
                out.put_u8(5);
                out.put_i64(time.timestamp_millis());
            }
            Self::BackingOff(time) => {
                out.put_u8(6);
                out.put_i64(time.timestamp_millis());
            }
        }
    }

    fn decode(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(match codec::byte(input)? {
            0 => Self::Running(NodeIncarnation(codec::fixed(input)?)),
            7 => Self::Queued,
            8 => Self::PausedAdmission,
            1 => Self::Ready,
            2 => Self::Completed,
            3 => Self::Suspended,
            4 => Self::Paused,
            5 => Self::Scheduled(timestamp(input)?),
            6 => Self::BackingOff(timestamp(input)?),
            _ => return Err(CodecError::Invalid),
        })
    }
}

impl ExecutionRecord {
    // A cancellation before first admission has no endpoint. Its failure
    // uses the common Output format shared by every supported version.
    pub(crate) fn output_version(&self) -> ProtocolVersion {
        self.pin.map_or(ProtocolVersion::V7, |pin| pin.version)
    }
}
