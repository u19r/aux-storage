//! A duplicate Call joins the original invocation. End and later timer
//! transactions deliver bounded pages, then schedule retention.
use bytes::Bytes;
use storage_types::{ReadProtection::Conflict, TimestampMillis};

use super::{decision_attempt::point, workflow::WorkflowCleanup};
use crate::{
    codec::Record,
    constants::{FLUSH_MAX_BYTES, NOTIFY_FANOUT_LIMIT},
    errors::{CodecError, ExecutionError},
    execution_address::ExecutionAddress,
    execution_id::{ExecutionId, PendingId},
    execution_port::{ExecutionKey, ExecutionPart, ExecutionRead, ExecutionWrite, ExecutionWrites},
    execution_record::{ExecutionPhase, ExecutionRecord},
    execution_transition::{TimerKind, Transition},
    namespace::NamespaceId,
    notification_effects::{Caller, notify},
    wire::{Failure, Frame, Message, ProtocolVersion, decode_message},
};

type ResultBody = Result<Bytes, Failure>;

pub(crate) struct Completion {
    pub result: ResultBody,
    pub now: TimestampMillis,
    pub retain_until: TimestampMillis,
    generation: u64,
    cleanup: Option<WorkflowCleanup>,
}

pub(super) fn output(
    frame: &Frame,
    version: ProtocolVersion,
) -> Result<ResultBody, ExecutionError> {
    let Message::Output(result) = decode_message(frame, version)? else {
        return Err(ExecutionError::JournalMismatch);
    };
    Ok(result)
}

impl Completion {
    pub fn new(
        frame: &Frame,
        record: &ExecutionRecord,
        namespace: NamespaceId,
        now: TimestampMillis,
        retain_until: TimestampMillis,
    ) -> Result<Self, ExecutionError> {
        Ok(Self {
            result: output(frame, record.output_version())?,
            now,
            retain_until,
            generation: record.random_seed,
            cleanup: WorkflowCleanup::new(record, namespace),
        })
    }
}

pub(super) fn join_call(
    address: ExecutionAddress,
    caller: Caller,
    record: &ExecutionRecord,
    rows: Vec<Bytes>,
    writes: &mut ExecutionWrites,
) -> Result<(), ExecutionError> {
    if record.phase == ExecutionPhase::Completed {
        let frame = Frame::from_bytes(point(rows)?.ok_or(ExecutionError::JournalMismatch)?)?;
        let version = record.output_version();
        let result = Frame::call_result(caller.completion_id, output(&frame, version)?)?;
        // The caller's flush verifies its running owner in this transaction.
        crate::notification_effects::notify_running(
            ExecutionAddress {
                namespace: address.namespace,
                id: caller.id,
            },
            result,
            writes,
        );
    } else {
        writes.push(ExecutionWrite::Put(
            ExecutionKey::Subscriber(address, caller.id, caller.completion_id),
            Bytes::from([&[0][..], &caller.generation.to_be_bytes()].concat()),
        ));
    }
    Ok(())
}

struct Subscription {
    index: u32,
    attach: bool,
    generation: u64,
}

pub(super) struct Subscribers {
    source: ExecutionAddress,
    promise: Option<super::workflow::PromiseKey>,
    targets: Vec<(ExecutionAddress, Vec<Subscription>)>,
}

impl Subscribers {
    pub fn prepare(
        source: ExecutionAddress,
        completion: &Completion,
        rows: Vec<Bytes>,
        wave: &mut Vec<ExecutionRead>,
        writes: &mut ExecutionWrites,
    ) -> Result<Self, ExecutionError> {
        let (subscribers, more) = Self::recipients(source, None, &completion.result, rows, wave)?;
        let mut transition = Transition::create(
            source.namespace,
            PendingId::Known(source.id),
            completion.generation,
        );
        if more {
            transition.put_timer(
                completion.now,
                TimerKind::CompletionFanout,
                0,
                completion.now,
            );
        } else if completion.retain_until <= completion.now && completion.cleanup.is_none() {
            transition
                .writes
                .push(ExecutionWrite::ClearInvocation(source.namespace, source.id));
        } else {
            transition.put_timer_value(
                completion.retain_until,
                TimerKind::Retention,
                0,
                completion.now,
                completion
                    .cleanup
                    .as_ref()
                    .map(Record::encode)
                    .unwrap_or_default(),
            );
        }
        writes.extend(transition.writes);
        Ok(subscribers)
    }

    pub fn promise(
        source: ExecutionAddress,
        key: super::workflow::PromiseKey,
        result: &ResultBody,
        rows: Vec<Bytes>,
        wave: &mut Vec<ExecutionRead>,
    ) -> Result<(Self, bool), ExecutionError> {
        Self::recipients(source, Some(key), result, rows, wave)
    }

    pub(super) fn recipients(
        source: ExecutionAddress,
        promise: Option<super::workflow::PromiseKey>,
        result: &ResultBody,
        rows: Vec<Bytes>,
        wave: &mut Vec<ExecutionRead>,
    ) -> Result<(Self, bool), ExecutionError> {
        let mut targets = Vec::<(ExecutionAddress, Vec<Subscription>)>::new();
        // Call, attach and promise notifications share the same result layout.
        // Account for the largest completion id, metadata and frame header.
        let limit = if rows.len() <= 1 {
            1
        } else {
            let size = Frame::max_result_size(result);
            NOTIFY_FANOUT_LIMIT.min((FLUSH_MAX_BYTES / (size + 64)).max(1))
        };
        let more = rows.len() > limit;
        for row in rows.into_iter().take(limit) {
            let attach = match (promise.is_some(), row.len(), row.get(28)) {
                (true, 36, _) | (false, 37, Some(0)) => false,
                (false, 37, Some(1)) => true,
                _ => return Err(CodecError::Invalid.into()),
            };
            let id =
                ExecutionId::from_bytes(row[..24].try_into().map_err(|_| CodecError::Invalid)?);
            let index =
                u32::from_be_bytes(row[24..28].try_into().map_err(|_| CodecError::Invalid)?);
            let generation = u64::from_be_bytes(
                row[row.len() - 8..]
                    .try_into()
                    .map_err(|_| CodecError::Invalid)?,
            );
            let address = ExecutionAddress {
                namespace: source.namespace,
                id,
            };
            let subscription = Subscription {
                index,
                attach,
                generation,
            };
            if let Some((last, subscriptions)) = targets.last_mut()
                && *last == address
            {
                subscriptions.push(subscription);
            } else {
                targets.push((address, vec![subscription]));
                wave.push(ExecutionRead::Record(
                    address.key(ExecutionPart::Record),
                    Conflict,
                ));
            }
        }
        Ok((
            Self {
                source,
                targets,
                promise,
            },
            more,
        ))
    }

    pub fn finish(
        self,
        result: &ResultBody,
        rows: &mut impl Iterator<Item = Vec<Bytes>>,
        reply: &mut Option<(ExecutionAddress, Option<ExecutionRecord>)>,
        writes: &mut ExecutionWrites,
    ) -> Result<(), ExecutionError> {
        for (address, subscriptions) in self.targets {
            let row = rows.next().ok_or(CodecError::Invalid)?;
            // The first caller can be a subscriber too. Reuse its post-notify
            // phase so multiple signals cannot enqueue the same owner twice.
            let mut record = if reply.as_ref().is_some_and(|(target, _)| *target == address) {
                reply.take().and_then(|(_, record)| record)
            } else {
                point(row)?
                    .map(|row| ExecutionRecord::decode(&row))
                    .transpose()?
            };
            for Subscription {
                index,
                attach,
                generation,
            } in subscriptions
            {
                let (frame, key) = if let Some(key) = &self.promise {
                    (
                        Frame::promise_value(index, result.clone())?,
                        ExecutionKey::PromiseWaiter(
                            key.0.clone(),
                            key.1.clone(),
                            address.id,
                            index,
                        ),
                    )
                } else {
                    let frame = if attach {
                        Frame::attached(index, result.clone())?
                    } else {
                        Frame::call_result(index, result.clone())?
                    };
                    (
                        frame,
                        ExecutionKey::Subscriber(self.source, address.id, index),
                    )
                };
                if record
                    .as_ref()
                    .is_some_and(|record| record.random_seed == generation)
                {
                    notify(address, record.as_mut(), frame, writes)?;
                }
                writes.push(ExecutionWrite::Delete(key));
            }
        }
        Ok(())
    }
}
