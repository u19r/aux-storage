//! A single owner's next immutable batch. Effects and acknowledgements become
//! visible only after the store returns its receipt.
use storage_common::telemetry::ExecutionOperation;
use storage_types::{ReadVersionPolicy, TimestampMillis};

use crate::{
    codec::Record,
    constants::{FLUSH_MAX_BYTES, FLUSH_TRIGGER_BYTES, MAX_JOURNAL_BYTES, MAX_WAVE_REQUESTS},
    errors::ExecutionError,
    execution_id::PendingId,
    execution_port::{ExecutionPart, ExecutionWrites},
    execution_record::{ExecutionFence, ExecutionPhase, ExecutionRecord},
    execution_store::{OwnedExecution, Takeover, handover::Release},
    execution_transition::Transition,
    object_state::{StateRead, stage_state},
    owner_lease::MarkerValue,
    wire::{Frame, StateCommand},
};

pub enum FlushKind {
    Commands,
    Renew,
    End(Frame),
    Suspend,
    Pause,
    Retry(TimestampMillis),
    Yield,
}

pub struct FlushPlan {
    pub(crate) now: TimestampMillis,
    pub(crate) caller_generation: Option<u64>,
    pub(crate) cancel: Option<Box<crate::execution_store::control::ControlPlan>>,
    pub(crate) command: Option<crate::execution_store::workflow::Command>,
    pub(crate) completion: Option<crate::execution_store::subscribers::Completion>,
    pub(crate) fence: ExecutionFence,
    pub(crate) next: MarkerValue,
    pub(crate) read_version: ReadVersionPolicy,
    pub(crate) entries: Vec<Frame>,
    pub(crate) from: u32,
    pub(crate) writes: ExecutionWrites,
    pub(crate) phase: ExecutionPhase,
    pub(crate) operation: ExecutionOperation,
    pub(crate) state_read: Option<StateRead>,
    pub(crate) completion_record: Option<std::sync::Arc<ExecutionRecord>>,
    pub(crate) release: Option<Release>,
    pub(crate) children: Vec<crate::execution_store::StartPlan>,
    pub(crate) reply: Option<(crate::execution_address::ExecutionAddress, Frame)>,
    pub(crate) inbox: Option<crate::inbox::Inbox>,
}

pub struct FlushReceipt {
    pub(crate) output: Option<Result<bytes::Bytes, crate::wire::Failure>>,
    pub(crate) now: TimestampMillis,
    pub fence: ExecutionFence,
    pub entries: Vec<Frame>,
    pub phase: ExecutionPhase,
    pub response: Option<Frame>,
    pub takeover: Option<Takeover>,
    pub children: Vec<OwnedExecution>,
    pub delivered: Vec<Frame>,
}

// Count all frames toward the byte limit, but only commands toward
// acknowledgement indices. Taking the batch resets both together.
#[derive(Default)]
pub(crate) struct PendingEntries {
    frames: Vec<Frame>,
    commands: u32,
    bytes: usize,
}

impl PendingEntries {
    fn count(&mut self, frame: &Frame) {
        self.commands += u32::from(frame.header().kind().is_command());
        self.bytes += frame.bytes().len();
    }

    pub(crate) fn push(&mut self, frame: Frame) {
        self.count(&frame);
        self.frames.push(frame);
    }

    pub(crate) fn full(&self) -> bool {
        self.frames.len() >= MAX_WAVE_REQUESTS / 2 || self.bytes >= FLUSH_TRIGGER_BYTES
    }

    pub(crate) fn frames(&self) -> &[Frame] {
        &self.frames
    }

    pub(crate) fn command_count(&self) -> u32 {
        self.commands
    }
}

impl FlushPlan {
    pub fn wake_after_commit(
        &self,
    ) -> impl Iterator<Item = crate::execution_address::ExecutionAddress> + use<> {
        let reply = self.reply.as_ref().map(|(address, _)| *address);
        let suspended = (self.inbox.is_some() && self.phase == ExecutionPhase::Suspended)
            .then(|| self.fence.address());
        let children: Vec<_> = self
            .children
            .iter()
            .filter_map(|child| match child.id {
                PendingId::Known(id) => Some(crate::execution_address::ExecutionAddress {
                    namespace: child.namespace,
                    id,
                }),
                PendingId::Versionstamped(_) => None,
            })
            .collect();
        [reply, suspended].into_iter().flatten().chain(children)
    }

    pub fn schedules_timer(&self) -> bool {
        self.writes.iter().any(|write| matches!(write, crate::execution_port::ExecutionWrite::Put(
            crate::execution_port::ExecutionKey::Timer { kind, .. }, _) if *kind == crate::execution_transition::TimerKind::Sleep as u8))
    }

    pub fn new(
        owned: &mut OwnedExecution,
        entries: Vec<Frame>,
        kind: FlushKind,
        now: TimestampMillis,
    ) -> Result<Self, ExecutionError> {
        let mut pending = PendingEntries::default();
        for frame in &entries {
            pending.count(frame);
        }
        pending.frames = entries;
        Self::with_state(owned, pending, kind, now, vec![])
    }

    pub(crate) fn with_state(
        owned: &mut OwnedExecution,
        pending: PendingEntries,
        kind: FlushKind,
        now: TimestampMillis,
        commands: Vec<StateCommand>,
    ) -> Result<Self, ExecutionError> {
        let fence = owned.fence;
        if fence.lapsed(now) {
            return Err(ExecutionError::Fenced);
        }
        if owned.record.phase != ExecutionPhase::Running(fence.node)
            || owned.record.epoch != fence.marker.marker.epoch
        {
            return Err(ExecutionError::Fenced);
        }
        let operation = match kind {
            FlushKind::End(_) => ExecutionOperation::End,
            FlushKind::Renew => ExecutionOperation::LeaseRenew,
            FlushKind::Yield => ExecutionOperation::Yield,
            FlushKind::Suspend => ExecutionOperation::Suspend,
            _ => ExecutionOperation::Flush,
        };
        let PendingEntries {
            frames: entries,
            commands: command_count,
            bytes,
        } = pending;
        let record = std::sync::Arc::make_mut(&mut owned.record);
        if bytes > FLUSH_MAX_BYTES || record.journal_bytes as usize + bytes > MAX_JOURNAL_BYTES {
            return Err(ExecutionError::EntryTooLarge);
        }
        let from = record.entries;
        let mut next = fence.marker.next(now)?;
        if matches!(kind, FlushKind::Renew) {
            next.lease_due = now + crate::constants::EXECUTION_LEASE_MS;
        }
        let address = fence.address();
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            fence.generation,
        );
        transition.writes.reserve(entries.len() + 2);
        for frame in &entries {
            transition.put(
                ExecutionPart::Journal(record.entries),
                frame.bytes().clone(),
            );
            record.entries += 1;
        }
        record.commands += command_count;
        record.journal_bytes += bytes as u32;
        if !entries.is_empty() {
            record.retries = 0;
            record.last_stored_at = now;
        }
        record.owner_marker = Some(next);
        let completion = if let FlushKind::End(frame) = &kind {
            Some(crate::execution_store::subscribers::Completion::new(
                frame,
                record,
                address.namespace,
                now,
                now.saturating_add_millis(record.retention_ms),
            )?)
        } else {
            None
        };
        let reply = match (&completion, record.caller) {
            (Some(output), Some(caller)) => Some((
                crate::execution_address::ExecutionAddress {
                    namespace: address.namespace,
                    id: caller.id,
                },
                Frame::call_result(caller.completion_id, output.result.clone())?,
            )),
            _ => None,
        };
        transition.finish_owner(record, kind, fence.marker, next, now)?;
        if record.phase == ExecutionPhase::Completed {
            transition
                .writes
                .push(crate::execution_port::ExecutionWrite::TouchWake(
                    address.output_slot(),
                ));
        }
        let state_read = if commands.is_empty() {
            None
        } else {
            let object = record
                .target
                .object(address.namespace)
                .ok_or(ExecutionError::JournalMismatch)?;
            stage_state(object, commands, &mut transition.writes)
        };
        let release = if record.phase == ExecutionPhase::Completed {
            let release = Release::held(
                record,
                address.namespace,
                record.pin.map(|pin| (fence.node, pin)),
                now,
            );
            record.held = 0;
            release
        } else {
            None
        };
        let durable_read = state_read.as_ref().is_some_and(StateRead::durable);
        if !durable_read {
            if matches!(record.phase, ExecutionPhase::Running(_)) {
                transition
                    .writes
                    .push(crate::execution_port::ExecutionWrite::RunningProgress(
                        address,
                        record.encode(),
                    ));
            } else {
                transition.put(ExecutionPart::Record, record.encode());
            }
        }
        Ok(Self {
            caller_generation: completion
                .as_ref()
                .and(record.caller)
                .map(|caller| caller.generation),
            now,
            cancel: None,
            command: None,
            completion,
            reply,
            children: vec![],
            inbox: None,
            release,
            state_read,
            completion_record: durable_read.then(|| owned.record.clone()),
            fence,
            next,
            from,
            operation,
            entries,
            writes: transition.writes,
            phase: owned.record.phase,
            read_version: fence
                .version
                .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned),
        })
    }
}

impl OwnedExecution {
    pub fn committed(&mut self, receipt: FlushReceipt) {
        self.fence = receipt.fence;
        let mut progress = self.record.progress();
        progress.phase = receipt.phase;
        // Entries planned by the owner were counted before commit. Only
        // completions decided from storage observations are additional.
        let planned = self.record.entries as usize - self.journal.len();
        for frame in receipt
            .entries
            .iter()
            .skip(planned)
            .chain(&receipt.delivered)
        {
            progress.append(frame.bytes().len(), receipt.now);
        }
        let record = std::sync::Arc::make_mut(&mut self.record);
        // An empty inbox may have skipped the proposed sequence increment.
        record.owner_marker = Some(self.fence.marker);
        record.apply_progress(progress);
        self.journal
            .reserve(receipt.entries.len() + receipt.delivered.len());
        self.journal.extend(receipt.entries);
        self.journal.extend(receipt.delivered);
    }
}
