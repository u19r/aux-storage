//! Ordered, deduplicated delivery of immutable inbound frames.
use std::collections::HashSet;

use bytes::Bytes;
use storage_types::ReadVersionPolicy;

use crate::{
    constants::{FLUSH_MAX_BYTES, MAX_JOURNAL_BYTES},
    errors::{CodecError, ExecutionError},
    execution_id::PendingId,
    execution_port::{ExecutionKey, ExecutionPart, ExecutionWrite, ExecutionWrites},
    execution_record::{ExecutionPhase, ExecutionRecord},
    execution_store::OwnedExecution,
    execution_transition::Transition,
    flush::FlushPlan,
    wire::{Frame, NotificationId},
};

pub(crate) struct Inbox {
    replayed_through: Option<[u8; 12]>,
    record: std::sync::Arc<ExecutionRecord>,
    present: HashSet<NotificationId>,
    resume: bool,
}

impl FlushPlan {
    pub(crate) fn read_inbox(
        &mut self,
        owner: &OwnedExecution,
        replay_len: usize,
        replayed_through: Option<[u8; 12]>,
    ) -> Result<(), ExecutionError> {
        let mut present = HashSet::new();
        let mut resume = false;
        let version = owner
            .record
            .pin
            .ok_or(ExecutionError::JournalMismatch)?
            .version;
        for (index, entry) in owner.journal.iter().chain(&self.entries).enumerate() {
            if (entry.header().kind() as u16) < 0x8000 {
                continue;
            }
            if let Some(id) = entry.notification_id(version)? {
                resume |= index >= replay_len
                    && (owner.record.awaiting.contains(&id) || id == NotificationId::Signal(1));
                present.insert(id);
            }
        }
        self.inbox = Some(Inbox {
            replayed_through,
            record: owner.record.clone(),
            present,
            resume,
        });
        // A notification can be newer than our last owner commit.
        self.read_version = ReadVersionPolicy::Fresh;
        Ok(())
    }

    pub(crate) fn absorb(
        &self,
        inbox: &Inbox,
        rows: Vec<Bytes>,
        writes: &mut ExecutionWrites,
    ) -> Result<(Vec<Frame>, ExecutionPhase), ExecutionError> {
        let address = self.fence.address();
        let record = &inbox.record;
        let mut progress = record.progress();
        let version = record.pin.ok_or(ExecutionError::JournalMismatch)?.version;
        let mut transition = Transition::create(
            address.namespace,
            PendingId::Known(address.id),
            self.fence.generation,
        );
        let mut more = false;
        // Backends return the first frame crossing the byte budget as
        // lookahead. Count duplicates and replayed frames too. Otherwise a
        // page of duplicates could hide an awaited notification on the next
        // page.
        let mut page_bytes = 0;
        let mut rows = rows.into_iter();
        let mut consumed = 0;
        let mut notifications = Vec::new();
        let mut seen = HashSet::new();
        let mut resume = inbox.resume;
        let mut bytes = self.entries.iter().map(|f| f.bytes().len()).sum::<usize>();
        while let Some(stamp) = rows.next() {
            if consumed == crate::constants::INBOUND_ABSORB_LIMIT {
                more = true;
                break;
            }
            consumed += 1;
            let stamp = stamp.as_ref().try_into().map_err(|_| CodecError::Invalid)?;
            let frame = Frame::from_bytes(rows.next().ok_or(CodecError::Invalid)?)?;
            page_bytes += frame.bytes().len();
            if page_bytes > FLUSH_MAX_BYTES {
                more = true;
                break;
            }
            if inbox.replayed_through.is_some_and(|last| stamp <= last) {
                continue;
            }
            let id = frame
                .notification_id(version)?
                .ok_or(ExecutionError::JournalMismatch)?;
            // A named signal is appended once by its sender's fenced command.
            // Distinct commits can deliver the same name multiple times.
            let unique = matches!(id, NotificationId::Named(_))
                || (!inbox.present.contains(&id) && seen.insert(id.clone()));
            if unique && bytes + frame.bytes().len() > FLUSH_MAX_BYTES {
                more = true;
                break;
            }
            transition
                .writes
                .push(ExecutionWrite::Delete(ExecutionKey::Inbound(
                    address.namespace,
                    address.id,
                    Some(stamp),
                )));
            if !unique {
                continue;
            }
            resume |= record.awaiting.contains(&id) || id == NotificationId::Signal(1);
            bytes += frame.bytes().len();
            if progress.bytes as usize + frame.bytes().len() > MAX_JOURNAL_BYTES {
                return Err(ExecutionError::EntryTooLarge);
            }
            transition.put(
                ExecutionPart::Journal(progress.entries),
                frame.bytes().clone(),
            );
            progress.append(frame.bytes().len(), self.now);
            notifications.push(frame);
        }
        if more {
            // Another page can contain the result the SDK is awaiting.
            transition
                .writes
                .push(ExecutionWrite::TouchWake(address.wake_slot()));
            resume = true;
        }
        let reinvoke = record.phase == ExecutionPhase::Suspended && resume;
        if reinvoke {
            // A result already available at commit keeps the slot and lease.
            // No observer can see a suspended execution in this case.
            progress.phase = ExecutionPhase::Running(self.fence.node);
            // The planned suspend removed the old lease. Keep the same epoch
            // and restore its timer.
            transition.put_timer(
                self.next.lease_due,
                crate::execution_transition::TimerKind::OwnerLease,
                record.epoch,
                self.next.lease_due,
            );
        }
        if !notifications.is_empty() || reinvoke {
            // The plan already staged the owner record. Replace its bytes in
            // place so suspension still invalidates competing child deliveries.
            let planned = writes
                .iter_mut()
                .find_map(|write| match write {
                    ExecutionWrite::RunningProgress(owner, value) if *owner == address => {
                        Some(value)
                    }
                    ExecutionWrite::Put(key, value)
                        if *key == address.key(ExecutionPart::Record) =>
                    {
                        Some(value)
                    }
                    _ => None,
                })
                .ok_or(ExecutionError::JournalMismatch)?;
            *planned = record.encode_progress(progress);
        }
        writes.extend(transition.writes);
        Ok((notifications, progress.phase))
    }
}
