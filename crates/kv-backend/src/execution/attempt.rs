use std::num::{NonZeroU32, NonZeroUsize};

use execution_provider::{
    constants::{FLUSH_MAX_BYTES, INBOUND_ABSORB_LIMIT, MAX_ENTRY_BYTES, VALUE_CHUNK_BYTES},
    execution_id::PendingId,
    execution_port::{
        ExecutionAttempt, ExecutionKey, ExecutionPart, ExecutionRead, ExecutionWrite,
        ExecutionWrites, ReadWave, WaveObservation,
    },
};
use storage_types::{ReadProtection, ReadVersion, StorageError, StorageResult};

use super::{
    chunking::{join_values, split_value},
    key_layout::{catalog_prefix, record_key},
};
use crate::{KvAttempt, KvMutation, KvWriteConflicts, NativeRead, NativeReadResult};

pub struct KvExecutionAttempt<'a, A> {
    pub(crate) native: &'a mut A,
    pub(crate) stamp_reserved: bool,
    pub(crate) wakes: Vec<storage_common::wake::WakeSlot>,
}

impl<A: KvAttempt> ExecutionAttempt for KvExecutionAttempt<'_, A> {
    fn stage_fence(
        &mut self,
        namespace: execution_provider::namespace::NamespaceId,
        id: execution_provider::execution_id::ExecutionId,
    ) -> StorageResult<()> {
        use execution_provider::execution_id::PendingId;
        self.native.native_protect_reads(
            &[record_key(&ExecutionKey::Invocation(
                namespace,
                PendingId::Known(id),
                ExecutionPart::Record,
            ))?],
            &[],
        )
    }
    async fn load_wave(&mut self, wave: &ReadWave) -> StorageResult<WaveObservation> {
        let requests = wave
            .iter()
            .map(|read| {
                let (begin, protection) = match read {
                    ExecutionRead::Caller(address) => {
                        let key = record_key(&address.key(ExecutionPart::Record))?;
                        let protection = if matches!(
                            self.native.backend_engine(),
                            storage_common::diagnostics::NativeEngine::FoundationDb
                        ) {
                            self.native.native_protect_reads(
                                &[super::key_layout::delivery_key(&key)],
                                &[],
                            )?;
                            ReadProtection::Snapshot
                        } else {
                            ReadProtection::Conflict
                        };
                        return Ok(NativeRead::Point { key, protection });
                    }
                    ExecutionRead::Record(
                        ExecutionKey::Invocation(
                            namespace,
                            PendingId::Known(id),
                            ExecutionPart::Journal(from),
                        ),
                        protection,
                    ) if *from != 0 => {
                        return super::journal::request(
                            execution_provider::execution_address::ExecutionAddress {
                                namespace: *namespace,
                                id: *id,
                            },
                            *from,
                            1,
                            MAX_ENTRY_BYTES,
                            *protection,
                        );
                    }
                    ExecutionRead::Record(key, protection) => {
                        if matches!(key, ExecutionKey::Invocation(_, _, ExecutionPart::Record)) {
                            return Ok(NativeRead::Point {
                                key: record_key(key)?,
                                protection: *protection,
                            });
                        }
                        (record_key(key)?, *protection)
                    }
                    ExecutionRead::JournalPage {
                        namespace,
                        id,
                        from,
                        limit,
                    }
                    | ExecutionRead::Journal {
                        namespace,
                        id,
                        from,
                        limit,
                    } => {
                        let bytes = if matches!(read, ExecutionRead::JournalPage { .. }) {
                            MAX_ENTRY_BYTES
                        } else {
                            FLUSH_MAX_BYTES
                        };
                        return super::journal::request(
                            execution_provider::execution_address::ExecutionAddress {
                                namespace: *namespace,
                                id: *id,
                            },
                            *from,
                            *limit,
                            bytes,
                            ReadProtection::Snapshot,
                        );
                    }
                    ExecutionRead::NamespaceDeletions(now) => {
                        let begin = b"\x7fe/d".to_vec();
                        let mut end = begin.clone();
                        end.extend_from_slice(&now.to_be_bytes());
                        end.extend_from_slice(&[255; 4]);
                        end.push(255);
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN.saturating_add(16 - 1),
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: ReadProtection::Snapshot,
                        });
                    }
                    ExecutionRead::Heartbeats | ExecutionRead::ShardLeases => {
                        let heartbeat = matches!(read, ExecutionRead::Heartbeats);
                        let begin = if heartbeat {
                            b"\x7fe/h".to_vec()
                        } else {
                            b"\x7fe/l".to_vec()
                        };
                        let end = crate::range::prefix_upper_bound(&begin).ok_or_else(|| {
                            StorageError::internal("invalid execution read bound")
                        })?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::new(if heartbeat {
                                execution_provider::constants::MAX_HEARTBEATS as u32 + 1
                            } else {
                                256
                            })
                            .ok_or_else(|| {
                                StorageError::internal("invalid execution read bound")
                            })?,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: if heartbeat {
                                ReadProtection::Conflict
                            } else {
                                ReadProtection::Snapshot
                            },
                        });
                    }
                    ExecutionRead::ObjectState(address) => {
                        let begin = super::key_layout::object_state_prefix(address)?;
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid state prefix"))?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN.saturating_add(65_536 - 1),
                            // EAGER_STATE_BYTES counts names and values. Allow
                            // for the keys of about a hundred rows. An object
                            // with more small rows can be partial sooner.
                            byte_limit: NonZeroUsize::MIN.saturating_add(
                                execution_provider::constants::EAGER_STATE_BYTES + 16 * 1024 - 1,
                            ),
                            protection: ReadProtection::Snapshot,
                        });
                    }
                    ExecutionRead::PromiseWaiters(address, name, protection) => {
                        let begin = super::key_layout::promise_waiter_prefix(address, name)?;
                        let end = crate::range::prefix_upper_bound(&begin).ok_or_else(|| {
                            StorageError::internal("invalid promise waiter prefix")
                        })?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::new(
                                execution_provider::constants::NOTIFY_FANOUT_LIMIT as u32 + 1,
                            )
                            .ok_or_else(|| {
                                StorageError::internal("invalid execution read bound")
                            })?,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: *protection,
                        });
                    }
                    ExecutionRead::ObjectWaiters(address) => {
                        let begin = super::key_layout::object_waiters_prefix(address)?;
                        let end = crate::range::prefix_upper_bound(&begin).ok_or_else(|| {
                            StorageError::internal("invalid object waiters prefix")
                        })?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN.saturating_add(
                                execution_provider::constants::NOTIFY_FANOUT_LIMIT as u32,
                            ),
                            // A full page fits, even when every promise name
                            // is as long as a physical key allows.
                            byte_limit: NonZeroUsize::MIN.saturating_add(1024 * 1024 - 1),
                            protection: ReadProtection::Conflict,
                        });
                    }
                    ExecutionRead::Subscribers(address, protection) => {
                        let begin = super::key_layout::subscriber_prefix(address);
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid subscriber prefix"))?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::new(
                                execution_provider::constants::NOTIFY_FANOUT_LIMIT as u32 + 1,
                            )
                            .ok_or_else(|| {
                                StorageError::internal("invalid execution read bound")
                            })?,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: *protection,
                        });
                    }
                    ExecutionRead::StateKeys(address) => (
                        super::key_layout::object_state_prefix(address)?,
                        ReadProtection::Snapshot,
                    ),
                    ExecutionRead::ReadyHead(namespace, shard) => {
                        let mut begin = record_key(&ExecutionKey::Ready(*namespace, *shard, None))?;
                        begin.truncate(begin.len() - 12);
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid ready prefix"))?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: ReadProtection::Snapshot,
                        });
                    }
                    ExecutionRead::WaitingHead(limit) => {
                        let begin = super::key_layout::waiting_prefix(limit)?;
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid waiting prefix"))?;
                        return Ok(NativeRead::RangeToFirst {
                            range: begin..end,
                            limit: NonZeroU32::new(execution_provider::constants::HANDOVER_SCAN)
                                .ok_or_else(|| {
                                    StorageError::internal("invalid execution read bound")
                                })?,
                            conflict: crate::RangeConflict::UpToReturned,
                        });
                    }
                    ExecutionRead::InboundHead(namespace, id) => {
                        let mut begin = super::key_layout::invocation_prefix(
                            *namespace,
                            execution_provider::execution_id::PendingId::Known(*id),
                        );
                        begin.push(b'b');
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid inbound prefix"))?;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: ReadProtection::Snapshot,
                        });
                    }
                    ExecutionRead::Inbound(namespace, id, protection) => {
                        let mut begin = super::key_layout::invocation_prefix(
                            *namespace,
                            execution_provider::execution_id::PendingId::Known(*id),
                        );
                        begin.push(b'b');
                        let end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid inbound prefix"))?;
                        // One head per notification plus all continuations
                        // through the first complete frame past the budget.
                        const PAYLOAD: usize = FLUSH_MAX_BYTES + MAX_ENTRY_BYTES + 8;
                        const CHUNKS: u32 =
                            INBOUND_ABSORB_LIMIT + 1 + PAYLOAD.div_ceil(VALUE_CHUNK_BYTES) as u32;
                        // The longest chunk key is 45 bytes. Allow for the
                        // head count and the backend's subspace prefix too.
                        const RANGE_BYTES: usize = PAYLOAD + CHUNKS as usize * 256;
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::MIN.saturating_add(CHUNKS - 1),
                            byte_limit: NonZeroUsize::MIN.saturating_add(RANGE_BYTES - 1),
                            protection: *protection,
                        });
                    }
                    ExecutionRead::Hints { shard, after } => {
                        let prefix = [b"\x7fe/k".as_slice(), &[shard.0]].concat();
                        let end = crate::range::prefix_upper_bound(&prefix)
                            .ok_or_else(|| StorageError::internal("invalid hint prefix"))?;
                        let mut begin = prefix;
                        if let Some(after) = after {
                            begin.extend_from_slice(&after.0.to_be_bytes());
                            begin.push(0);
                        }
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::new(execution_provider::constants::HINT_PAGE)
                                .ok_or_else(|| {
                                    StorageError::internal("invalid execution read bound")
                                })?,
                            byte_limit: NonZeroUsize::MIN.saturating_add(65536 - 1),
                            protection: ReadProtection::Snapshot,
                        });
                    }
                    ExecutionRead::Ready {
                        namespace,
                        shard,
                        limit,
                        protection,
                    }
                    | ExecutionRead::Timers {
                        namespace,
                        shard,
                        protection,
                        limit,
                        ..
                    } => {
                        let timer = matches!(read, ExecutionRead::Timers { .. });
                        let begin = [
                            &[super::key_layout::EXECUTION_ROOT][..],
                            &namespace.0.to_be_bytes(),
                            &[if timer { b't' } else { b'r' }, shard.0],
                        ]
                        .concat();
                        let mut end = crate::range::prefix_upper_bound(&begin)
                            .ok_or_else(|| StorageError::internal("invalid shard prefix"))?;
                        if let ExecutionRead::Timers { through_ms, .. } = read
                            && let Some(next) = through_ms.checked_add(1)
                        {
                            end = begin.clone();
                            end.extend_from_slice(&next.to_be_bytes());
                        }
                        return Ok(NativeRead::Range {
                            range: begin..end,
                            limit: NonZeroU32::new(*limit)
                                .ok_or_else(|| StorageError::internal("empty shard read"))?,
                            byte_limit: NonZeroUsize::MIN.saturating_add(64 * 1024 * 1024 - 1),
                            protection: *protection,
                        });
                    }
                    ExecutionRead::Rules(namespace, protection) => {
                        (catalog_prefix(*namespace, 7), *protection)
                    }
                    ExecutionRead::Endpoints(namespace) => {
                        (catalog_prefix(*namespace, b'e'), ReadProtection::Snapshot)
                    }
                    ExecutionRead::Services(namespace, protection) => {
                        (catalog_prefix(*namespace, b's'), *protection)
                    }
                };
                let end = crate::range::prefix_upper_bound(&begin)
                    .ok_or_else(|| StorageError::internal("execution range has no upper bound"))?;
                Ok(NativeRead::Range {
                    range: begin..end,
                    limit: NonZeroU32::MIN.saturating_add(65_536 - 1),
                    byte_limit: NonZeroUsize::MIN.saturating_add(64 * 1024 * 1024 - 1),
                    protection,
                })
            })
            .collect::<StorageResult<Vec<_>>>()?;
        let results = self.native.native_read_wave(&requests).await?;
        let values = results
            .into_iter()
            .zip(wave)
            .map(|(result, read)| match (result, read) {
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::Heartbeats | ExecutionRead::ShardLeases,
                ) => page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        let heartbeat = matches!(read, ExecutionRead::Heartbeats);
                        let suffix = entry
                            .key
                            .get(4..)
                            .filter(|suffix| suffix.len() == if heartbeat { 12 } else { 1 })
                            .ok_or_else(|| StorageError::internal("invalid membership key"))?;
                        let mut row = suffix[..if heartbeat { 10 } else { 1 }].to_vec();
                        let value = join_values(vec![(entry.key, entry.value)])?.remove(0);
                        if value.len() != if heartbeat { 8 } else { 26 } {
                            return Err(StorageError::internal("invalid membership value"));
                        }
                        row.extend_from_slice(&value);
                        Ok(bytes::Bytes::from(row))
                    })
                    .collect(),
                (NativeReadResult::Range(page), ExecutionRead::JournalPage { from, limit, .. }) => {
                    super::journal::read(page, *from, *limit, true)
                }
                (NativeReadResult::Range(page), ExecutionRead::Journal { from, limit, .. }) => {
                    super::journal::read(page, *from, *limit, false)
                }
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::Record(
                        ExecutionKey::Invocation(
                            _,
                            PendingId::Known(_),
                            ExecutionPart::Journal(from),
                        ),
                        _,
                    ),
                ) if *from != 0 => super::journal::read(page, *from, 1, false),
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::PromiseWaiters(address, name, _),
                ) => {
                    let prefix = super::key_layout::promise_waiter_prefix(address, name)?;
                    page.entries
                        .into_iter()
                        .map(|entry| {
                            let suffix = entry
                                .key
                                .get(prefix.len()..)
                                .filter(|suffix| suffix.len() == 28)
                                .ok_or_else(|| {
                                    StorageError::internal("invalid promise waiter key")
                                })?;
                            if entry.value.len() != 10 || entry.value[..2] != [0, 1] {
                                return Err(StorageError::internal("invalid promise waiter value"));
                            }
                            let mut row = suffix.to_vec();
                            row.extend_from_slice(&entry.value[2..]);
                            Ok(bytes::Bytes::from(row))
                        })
                        .collect()
                }
                (NativeReadResult::Range(page), ExecutionRead::ObjectWaiters(address)) => {
                    let prefix = super::key_layout::object_waiters_prefix(address)?;
                    page.entries
                        .into_iter()
                        .map(|entry| {
                            let (name, waiter) = entry
                                .key
                                .get(prefix.len() + 2..)
                                .and_then(|suffix| suffix.split_last_chunk::<28>())
                                .ok_or_else(|| {
                                    StorageError::internal("invalid promise waiter key")
                                })?;
                            if entry.value.len() != 10 || entry.value[..2] != [0, 1] {
                                return Err(StorageError::internal("invalid promise waiter value"));
                            }
                            Ok(bytes::Bytes::from(
                                [&waiter[..], &entry.value[2..], name].concat(),
                            ))
                        })
                        .collect()
                }
                (NativeReadResult::Range(page), ExecutionRead::Subscribers(..)) => page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        let mut row = entry
                            .key
                            .get(31..59)
                            .filter(|_| entry.key.len() == 59)
                            .ok_or_else(|| StorageError::internal("invalid subscriber key"))?
                            .to_vec();
                        if entry.value.len() != 11 || entry.value[..2] != [0, 1] {
                            return Err(StorageError::internal("invalid subscriber value"));
                        }
                        row.extend_from_slice(&entry.value[2..]);
                        Ok(bytes::Bytes::from(row))
                    })
                    .collect(),
                (NativeReadResult::Point(value), _) => value
                    .map(|value| join_values(vec![(Vec::new(), value)]))
                    .unwrap_or_else(|| Ok(Vec::new())),
                (NativeReadResult::Range(page), ExecutionRead::InboundHead(..)) => page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        entry
                            .key
                            .get(31..43)
                            .map(bytes::Bytes::copy_from_slice)
                            .ok_or_else(|| StorageError::internal("invalid inbound head key"))
                    })
                    .collect(),
                (NativeReadResult::Range(page), ExecutionRead::Hints { .. }) => page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        entry
                            .key
                            .get(5..9)
                            .map(bytes::Bytes::copy_from_slice)
                            .ok_or_else(|| StorageError::internal("invalid hint key"))
                    })
                    .collect(),
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::Inbound(..)
                    | ExecutionRead::Ready { .. }
                    | ExecutionRead::Timers { .. },
                ) => {
                    let more = page.more;
                    let mut rows = page.entries.into_iter();
                    let mut values = Vec::new();
                    let mut records = 0;
                    let mut inbound_bytes = 0;
                    let limit = match read {
                        ExecutionRead::Inbound(..) => {
                            execution_provider::constants::INBOUND_ABSORB_LIMIT + 1
                        }
                        ExecutionRead::Ready { limit, .. }
                        | ExecutionRead::Timers { limit, .. } => *limit,
                        _ => unreachable!(),
                    };
                    while let Some(head) = rows.next() {
                        let count = head
                            .value
                            .get(..2)
                            .ok_or_else(|| StorageError::internal("invalid execution chunk"))?;
                        let count = u16::from_be_bytes([count[0], count[1]]);
                        let prefix = match read {
                            ExecutionRead::Inbound(..) => 31,
                            _ => 7,
                        };
                        let ordering = head
                            .key
                            .get(prefix..)
                            .ok_or_else(|| {
                                StorageError::internal("invalid execution ordering key")
                            })?
                            .to_vec();
                        let mut chunks = vec![(head.key, head.value)];
                        for _ in 1..count {
                            let row = rows
                                .next()
                                .ok_or_else(|| StorageError::internal("missing execution chunk"))?;
                            chunks.push((row.key, row.value));
                        }
                        let value = join_values(chunks)?.remove(0);
                        if records < limit {
                            if matches!(read, ExecutionRead::Inbound(..)) {
                                inbound_bytes += value.len();
                                values.push(bytes::Bytes::from(ordering));
                                values.push(value);
                            } else {
                                let mut row = ordering;
                                row.extend_from_slice(&value);
                                values.push(bytes::Bytes::from(row));
                            }
                        }
                        records += 1;
                        if records == limit || inbound_bytes > FLUSH_MAX_BYTES {
                            break;
                        }
                    }
                    if more && records < limit && inbound_bytes <= FLUSH_MAX_BYTES {
                        return Err(StorageError::internal(
                            "execution range exceeds physical bound",
                        ));
                    }
                    Ok(values)
                }
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::WaitingHead(_) | ExecutionRead::ReadyHead(..),
                ) => page
                    .entries
                    .into_iter()
                    .map(|entry| {
                        let stamp = entry
                            .key
                            .get(entry.key.len().saturating_sub(12)..)
                            .ok_or_else(|| StorageError::internal("invalid waiting key"))?;
                        let mut values = join_values(vec![(entry.key.clone(), entry.value)])?;
                        let mut value = stamp.to_vec();
                        value.extend_from_slice(&values.remove(0));
                        Ok(bytes::Bytes::from(value))
                    })
                    .collect(),
                (
                    NativeReadResult::Range(page),
                    ExecutionRead::ObjectState(address) | ExecutionRead::StateKeys(address),
                ) => {
                    let more = page.more;
                    let prefix = super::key_layout::object_state_prefix(address)?;
                    let mut rows = page.entries.into_iter().peekable();
                    let mut values = Vec::new();
                    let mut bytes = 0;
                    let mut partial = false;
                    while let Some(head) = rows.next() {
                        let suffix = &head.key[prefix.len()..];
                        let length = suffix
                            .get(..2)
                            .ok_or_else(|| StorageError::internal("invalid state name"))?;
                        let length = usize::from(u16::from_be_bytes([length[0], length[1]]));
                        let name = suffix
                            .get(2..2 + length)
                            .ok_or_else(|| StorageError::internal("invalid state name"))?;
                        let name = bytes::Bytes::copy_from_slice(name);
                        let count = head
                            .value
                            .get(..2)
                            .ok_or_else(|| StorageError::internal("invalid state chunks"))?;
                        let count = u16::from_be_bytes([count[0], count[1]]);
                        let mut chunks = vec![(head.key, head.value)];
                        if rows.len() < usize::from(count.saturating_sub(1)) && more {
                            partial = true;
                            break;
                        }
                        for _ in 1..count {
                            let row = rows
                                .next()
                                .ok_or_else(|| StorageError::internal("missing state chunk"))?;
                            chunks.push((row.key, row.value));
                        }
                        let value = join_values(chunks)?.remove(0);
                        if matches!(read, ExecutionRead::ObjectState(_)) {
                            bytes += name.len() + value.len();
                            if bytes > execution_provider::constants::EAGER_STATE_BYTES {
                                partial = true;
                                break;
                            }
                            values.push(name);
                            values.push(value);
                        } else {
                            values.push(name);
                        }
                    }
                    if matches!(read, ExecutionRead::ObjectState(_)) && (partial || more) {
                        values.push(bytes::Bytes::new());
                    }
                    if matches!(read, ExecutionRead::StateKeys(_)) && more {
                        return Err(StorageError::internal("state keys exceed physical bound"));
                    }
                    Ok(values)
                }
                (NativeReadResult::Range(page), ExecutionRead::NamespaceDeletions(_)) => {
                    join_values(
                        page.entries
                            .into_iter()
                            .map(|entry| (entry.key, entry.value))
                            .collect(),
                    )
                }
                (NativeReadResult::Range(page), _) if !page.more => join_values(
                    page.entries
                        .into_iter()
                        .map(|entry| (entry.key, entry.value))
                        .collect(),
                ),
                _ => Err(StorageError::internal(
                    "execution catalog range exceeds physical bound",
                )),
            })
            .collect::<StorageResult<Vec<_>>>()?;
        Ok(WaveObservation(values))
    }

    fn stage_writes(&mut self, writes: ExecutionWrites) -> StorageResult<()> {
        let mut mutations = Vec::new();
        let mut stamped = Vec::new();
        let mut covered = Vec::new();
        let mut ready_written = false;
        let mut writes = writes.into_iter();
        while let Some(write) = writes.next() {
            if let Some(group) = super::journal::pack(&write, &mut writes)? {
                covered.push(group);
                continue;
            }
            if let ExecutionWrite::ClearNamespace(ns) = &write {
                let begin = [
                    vec![super::key_layout::EXECUTION_ROOT],
                    ns.0.to_be_bytes().to_vec(),
                ]
                .concat();
                let end = crate::range::prefix_upper_bound(&begin)
                    .ok_or_else(|| StorageError::internal("invalid execution read bound"))?;
                self.native
                    .native_stage(vec![KvMutation::ClearPhysicalRange { begin, end }])?;
                for shard in 0..=255 {
                    mutations.push(KvMutation::DeleteUnchunked {
                        key: record_key(&ExecutionKey::WorkHint(
                            *ns,
                            execution_provider::execution_id::Shard(shard),
                        ))?,
                    });
                }
                continue;
            }
            if matches!(
                &write,
                ExecutionWrite::ClearObject(_)
                    | ExecutionWrite::ClearObjectState(_)
                    | ExecutionWrite::ClearInvocation(..)
            ) {
                if !mutations.is_empty() {
                    self.native.native_stage(std::mem::take(&mut mutations))?;
                }
                if !covered.is_empty() {
                    self.native.native_stage_with_conflicts(
                        std::mem::take(&mut covered),
                        KvWriteConflicts::Covered,
                    )?;
                }
                let begin = match &write {
                    ExecutionWrite::ClearObject(address) => {
                        super::key_layout::object_prefix(address)?
                    }
                    ExecutionWrite::ClearObjectState(address) => {
                        super::key_layout::object_state_prefix(address)?
                    }
                    ExecutionWrite::ClearInvocation(namespace, id) => {
                        super::key_layout::invocation_prefix(
                            *namespace,
                            execution_provider::execution_id::PendingId::Known(*id),
                        )
                    }
                    _ => unreachable!(),
                };
                let end = crate::range::prefix_upper_bound(&begin)
                    .ok_or_else(|| StorageError::internal("invalid state prefix"))?;
                if matches!(
                    &write,
                    ExecutionWrite::ClearObject(_) | ExecutionWrite::ClearInvocation(..)
                ) {
                    self.native
                        .native_stage(vec![KvMutation::ClearPhysicalRange { begin, end }])?;
                } else {
                    self.native.native_stage_with_conflicts(
                        vec![KvMutation::ClearPhysicalRange { begin, end }],
                        KvWriteConflicts::Covered,
                    )?;
                }
                continue;
            }
            if let ExecutionWrite::TouchWake(slot) = write {
                self.wakes.push(slot);
                #[cfg(feature = "foundationdb")]
                if matches!(
                    self.native.backend_engine(),
                    storage_common::diagnostics::NativeEngine::FoundationDb
                ) {
                    self.native.native_stage_versionstamped_value(
                        super::key_layout::wake_key(slot.index()),
                        vec![0; 10],
                        0,
                    )?;
                }
                let _ = slot;
                continue;
            }
            let progress = matches!(write, ExecutionWrite::RunningProgress(..));
            let write = match write {
                ExecutionWrite::RunningProgress(address, value) => {
                    ExecutionWrite::Put(address.key(ExecutionPart::Record), value)
                }
                other => other,
            };
            let logical = match &write {
                ExecutionWrite::Put(key, _) | ExecutionWrite::Delete(key) => key,
                ExecutionWrite::ClearNamespace(_)
                | ExecutionWrite::RunningProgress(..)
                | ExecutionWrite::TouchWake(_)
                | ExecutionWrite::ClearObject(_)
                | ExecutionWrite::ClearObjectState(_)
                | ExecutionWrite::ClearInvocation(..) => unreachable!(),
            };
            let key = record_key(logical)?;
            if matches!(
                logical,
                ExecutionKey::Invocation(_, _, ExecutionPart::Record)
            ) && matches!(&write, ExecutionWrite::Put(_, value) if value.len() > execution_provider::constants::VALUE_CHUNK_BYTES)
            {
                return Err(StorageError::validation(
                    "execution record exceeds point-read size",
                ));
            }
            if matches!(
                &write,
                ExecutionWrite::Put(
                    ExecutionKey::Invocation(_, PendingId::Known(_), ExecutionPart::WaitingStamp),
                    _
                )
            ) {
                if !self.stamp_reserved {
                    if self.native.reserve_system_event_number()? != 0 {
                        return Err(StorageError::internal(
                            "execution requires versionstamp ordinal zero",
                        ));
                    }
                    self.stamp_reserved = true;
                }
                let mut value = vec![0; 14];
                value[1] = 1;
                self.native
                    .native_stage_versionstamped_value(key, value, 2)?;
                continue;
            }
            if let Some(offset) = super::key_layout::stamp_offset(logical) {
                if !self.stamp_reserved {
                    if self.native.reserve_system_event_number()? != 0 {
                        return Err(StorageError::internal(
                            "execution requires versionstamp ordinal zero",
                        ));
                    }
                    self.stamp_reserved = true;
                }
                let additional_ready = matches!(logical, ExecutionKey::Ready(..))
                    && std::mem::replace(&mut ready_written, true);
                let ordinal = if additional_ready || matches!(logical, ExecutionKey::Inbound(..)) {
                    self.native.reserve_system_event_number()?
                } else {
                    0
                };
                let ExecutionWrite::Put(_, value) = write else {
                    return Err(StorageError::internal(
                        "cannot delete unresolved execution key",
                    ));
                };
                for chunk in split_value(key, &value)? {
                    let KvMutation::PutUnchunked { key, value } = chunk else {
                        unreachable!()
                    };
                    stamped.push(crate::KvVersionstampedMutation {
                        prefix: key[..offset].to_vec(),
                        user_bytes: ordinal.to_be_bytes(),
                        suffix: key[offset + 12..].to_vec(),
                        value,
                    });
                }
                continue;
            }
            // Every ordinary known-ID record mutation invalidates child
            // deliveries, including transitions away from Running. A purge
            // already clears the entire invocation prefix. Versionstamped
            // creation allocates a new identity that no child can yet name.
            if !progress
                && matches!(
                    logical,
                    ExecutionKey::Invocation(_, _, ExecutionPart::Record)
                )
                && matches!(
                    self.native.backend_engine(),
                    storage_common::diagnostics::NativeEngine::FoundationDb
                )
            {
                let begin = super::key_layout::delivery_key(&key);
                let mut end = begin.clone();
                end.push(0);
                self.native.native_stage_with_conflicts(
                    Vec::new(),
                    KvWriteConflicts::Range { begin, end },
                )?;
            }
            let immutable = matches!(
                logical,
                ExecutionKey::Invocation(_, _, ExecutionPart::Journal(_) | ExecutionPart::Output)
            );
            let fixed = matches!(
                logical,
                ExecutionKey::Invocation(_, _, ExecutionPart::Record)
                    | ExecutionKey::WorkHint(..)
                    | ExecutionKey::Ready(..)
                    | ExecutionKey::Timer { .. }
            );
            let mutations = if immutable || matches!(logical, ExecutionKey::State(..)) {
                &mut covered
            } else {
                &mut mutations
            };
            if fixed && matches!(&write, ExecutionWrite::Delete(_)) {
                mutations.push(KvMutation::DeleteUnchunked { key });
                continue;
            }
            if !fixed && !(immutable && matches!(&write, ExecutionWrite::Put(_, _))) {
                let end = crate::range::prefix_upper_bound(&key)
                    .ok_or_else(|| StorageError::internal("execution range has no upper bound"))?;
                mutations.push(KvMutation::ClearPhysicalRange {
                    begin: key.clone(),
                    end,
                });
            }
            if let ExecutionWrite::Put(_, value) = write {
                mutations.extend(split_value(key, &value)?);
            }
        }
        if !mutations.is_empty() {
            self.native.native_stage(mutations)?;
        }
        if !covered.is_empty() {
            self.native
                .native_stage_with_conflicts(covered, KvWriteConflicts::Covered)?;
        }
        if stamped.is_empty() {
            Ok(())
        } else {
            self.native.native_stage_versionstamped(stamped)
        }
    }

    async fn native_read_version(&self) -> StorageResult<Option<ReadVersion>> {
        self.native
            .native_read_version()
            .await?
            .map(|version| {
                let version = i64::try_from(version)
                    .map_err(|_| StorageError::internal("execution read version exceeds range"))?;
                ReadVersion::try_new(version)
            })
            .transpose()
    }
}
