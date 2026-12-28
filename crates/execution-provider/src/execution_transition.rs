//! Phase changes and the rows that must commit with each one.
use bytes::Bytes;
use storage_types::TimestampMillis;

use crate::{
    codec::Record,
    errors::ExecutionError,
    execution_id::{NodeIncarnation, PendingId, Shard},
    execution_port::{ExecutionKey, ExecutionPart, ExecutionWrite, ExecutionWrites},
    execution_record::{EndpointPin, ExecutionPhase, ExecutionRecord},
    flush::FlushKind,
    namespace::NamespaceId,
    owner_lease::MarkerValue,
    shard_rows::{ReadyEntry, ReadyReason},
    wire::MessageKind,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TimerKind {
    OwnerLease = 0,
    Retention = 1,
    DelayedStart = 2,
    Backoff = 3,
    Sleep = 4,
    LimitHandover = 5,
    CompletionFanout = 6,
    PromiseFanout = 7,
    KillPropagation = 8,
    LimitAdmission = 9,
}

impl TryFrom<u8> for TimerKind {
    type Error = crate::errors::CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::OwnerLease),
            1 => Ok(Self::Retention),
            2 => Ok(Self::DelayedStart),
            3 => Ok(Self::Backoff),
            4 => Ok(Self::Sleep),
            5 => Ok(Self::LimitHandover),
            6 => Ok(Self::CompletionFanout),
            7 => Ok(Self::PromiseFanout),
            8 => Ok(Self::KillPropagation),
            9 => Ok(Self::LimitAdmission),
            _ => Err(crate::errors::CodecError::Invalid),
        }
    }
}

/// Facts already checked by the operation that owns admission or ownership.
pub(crate) enum PhaseEvent {
    Queue,
    Notified {
        awaited: bool,
        local: Option<NodeIncarnation>,
    },
    Schedule(TimestampMillis),
    Ready,
    Run(NodeIncarnation),
    Pause,
    Complete,
    Retry(TimestampMillis),
    Suspend,
}

pub(crate) fn next_phase(phase: ExecutionPhase, event: PhaseEvent) -> ExecutionPhase {
    match event {
        PhaseEvent::Notified {
            awaited: true,
            local,
        } if phase == ExecutionPhase::Suspended => {
            local.map_or(ExecutionPhase::Ready, ExecutionPhase::Running)
        }
        PhaseEvent::Notified { .. } => phase,
        PhaseEvent::Queue => ExecutionPhase::Queued,
        PhaseEvent::Schedule(due) => ExecutionPhase::Scheduled(due),
        PhaseEvent::Ready => ExecutionPhase::Ready,
        PhaseEvent::Run(node) => ExecutionPhase::Running(node),
        PhaseEvent::Pause => match phase {
            ExecutionPhase::Scheduled(_)
            | ExecutionPhase::Queued
            | ExecutionPhase::PausedAdmission => ExecutionPhase::PausedAdmission,
            _ => ExecutionPhase::Paused,
        },
        PhaseEvent::Complete => ExecutionPhase::Completed,
        PhaseEvent::Retry(due) => ExecutionPhase::BackingOff(due),
        PhaseEvent::Suspend => ExecutionPhase::Suspended,
    }
}

pub(crate) struct Transition {
    pub namespace: NamespaceId,
    pub id: PendingId,
    pub generation: u64,
    pub writes: ExecutionWrites,
}

impl Transition {
    pub fn create(namespace: NamespaceId, id: PendingId, generation: u64) -> Self {
        Self {
            namespace,
            id,
            generation,
            writes: Vec::new(),
        }
    }

    pub(crate) fn change_phase(&mut self, record: &mut ExecutionRecord, event: PhaseEvent) {
        record.phase = next_phase(record.phase, event);
    }

    pub(crate) fn admit(
        &mut self,
        record: &mut ExecutionRecord,
        rows: &mut impl Iterator<Item = Vec<Bytes>>,
    ) -> Result<(), crate::errors::CodecError> {
        let event = crate::limiter::admit(
            record,
            self.namespace,
            self.id,
            rows,
            &mut self.writes,
            false,
        )?;
        self.change_phase(record, event);
        Ok(())
    }

    pub(crate) fn admit_new_start(
        &mut self,
        record: &mut ExecutionRecord,
        rows: &mut impl Iterator<Item = Vec<Bytes>>,
    ) -> Result<(), crate::errors::CodecError> {
        let event = crate::limiter::admit(
            record,
            self.namespace,
            self.id,
            rows,
            &mut self.writes,
            true,
        )?;
        self.change_phase(record, event);
        Ok(())
    }

    pub fn put(&mut self, part: ExecutionPart, value: Bytes) {
        self.writes.push(ExecutionWrite::Put(
            ExecutionKey::Invocation(self.namespace, self.id, part),
            value,
        ));
    }

    pub(crate) fn timer_key(
        &self,
        due: TimestampMillis,
        kind: TimerKind,
        index: u32,
    ) -> ExecutionKey {
        ExecutionKey::Timer {
            namespace: self.namespace,
            id: self.id,
            due_ms: due.timestamp_millis() as u64,
            kind: kind as u8,
            index,
            generation: self.generation,
        }
    }

    pub fn schedule(
        &mut self,
        record: &mut ExecutionRecord,
        due: TimestampMillis,
        now: TimestampMillis,
    ) {
        self.change_phase(record, PhaseEvent::Schedule(due));
        self.put_timer(due, TimerKind::DelayedStart, 0, now);
    }

    fn shard(&self) -> Shard {
        match self.id {
            PendingId::Known(id) => id.routing.shard(),
            PendingId::Versionstamped(routing) => routing.shard(),
        }
    }

    fn hint(&mut self, wake: bool) {
        let shard = self.shard();
        self.writes.push(ExecutionWrite::Put(
            ExecutionKey::WorkHint(self.namespace, shard),
            Bytes::new(),
        ));
        if wake {
            let slot = storage_common::wake::WakeSlot::execution_shard(shard.0);
            self.writes.push(ExecutionWrite::TouchWake(slot));
        }
    }

    pub fn put_timer(
        &mut self,
        due: TimestampMillis,
        kind: TimerKind,
        index: u32,
        now: TimestampMillis,
    ) {
        self.put_timer_value(due, kind, index, now, Bytes::new());
    }

    pub fn put_timer_value(
        &mut self,
        due: TimestampMillis,
        kind: TimerKind,
        index: u32,
        now: TimestampMillis,
        value: Bytes,
    ) {
        self.writes
            .push(ExecutionWrite::Put(self.timer_key(due, kind, index), value));
        // A durable hint survives until both the ready queue and timer range
        // are empty. With two scan intervals of notice, the next scan can
        // schedule this timer. Waking immediately for every new owner would
        // fill the wheel with leases already cancelled by completion.
        self.hint(due < now + 2 * crate::constants::SHARD_RESCAN_MS as i64);
    }

    pub fn become_ready(&mut self, record: &mut ExecutionRecord, reason: ReadyReason) {
        let shard = self.shard();
        self.change_phase(record, PhaseEvent::Ready);
        let entry = ReadyEntry {
            id: self.id,
            generation: self.generation,
            reason,
            route: Some(crate::shard_rows::ReadyRoute {
                service: record.target.service.clone(),
                endpoint: record.pin.map(|pin| pin.endpoint),
            }),
        };
        self.writes.push(ExecutionWrite::Put(
            ExecutionKey::Ready(self.namespace, shard, None),
            entry.encode(),
        ));
        self.hint(true);
    }

    pub fn become_running(
        &mut self,
        record: &mut ExecutionRecord,
        node: NodeIncarnation,
        pin: EndpointPin,
        now: TimestampMillis,
    ) -> MarkerValue {
        record.epoch += 1;
        record.pin.get_or_insert(pin);
        self.change_phase(record, PhaseEvent::Run(node));
        record.awaiting.clear();
        let marker = MarkerValue::opened(record.epoch, now);
        record.owner_marker = Some(marker);
        self.put_timer(marker.lease_due, TimerKind::OwnerLease, record.epoch, now);
        marker
    }

    pub fn leave_running(&mut self, lease: MarkerValue) {
        let key = self.timer_key(lease.lease_due, TimerKind::OwnerLease, lease.marker.epoch);
        self.writes.push(ExecutionWrite::Delete(key));
    }

    pub fn extend_lease(
        &mut self,
        previous: MarkerValue,
        current: MarkerValue,
        now: TimestampMillis,
    ) {
        if previous.lease_due != current.lease_due {
            self.leave_running(previous);
            self.put_timer(
                current.lease_due,
                TimerKind::OwnerLease,
                current.marker.epoch,
                now,
            );
        }
    }
}

impl Transition {
    pub(crate) fn finish_owner(
        &mut self,
        record: &mut ExecutionRecord,
        kind: FlushKind,
        previous: MarkerValue,
        current: MarkerValue,
        now: TimestampMillis,
    ) -> Result<(), ExecutionError> {
        if matches!(kind, FlushKind::Commands | FlushKind::Renew) {
            self.extend_lease(previous, current, now);
            return Ok(());
        }
        self.leave_running(previous);
        if matches!(kind, FlushKind::Yield) {
            self.become_ready(record, crate::shard_rows::ReadyReason::Yielded);
            return Ok(());
        }
        let event = match kind {
            FlushKind::End(output) => {
                if output.header().kind() != MessageKind::Output {
                    return Err(ExecutionError::JournalMismatch);
                }
                let due = now.saturating_add_millis(record.retention_ms);
                record.retain_until = Some(due);
                self.put(ExecutionPart::Output, output.into_bytes());
                PhaseEvent::Complete
            }
            FlushKind::Retry(due) => {
                record.retries += 1;
                self.put_timer(due, TimerKind::Backoff, 0, now);
                PhaseEvent::Retry(due)
            }
            FlushKind::Pause => PhaseEvent::Pause,
            FlushKind::Suspend => {
                record.awaiting_reported |= !record.awaiting.is_empty();
                record.suspension_count = record.suspension_count.saturating_add(1);
                PhaseEvent::Suspend
            }
            FlushKind::Yield | FlushKind::Commands | FlushKind::Renew => unreachable!(),
        };
        self.change_phase(record, event);
        Ok(())
    }
}
