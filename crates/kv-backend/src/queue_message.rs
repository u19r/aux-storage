//! One ordered queue message layout for RocksDB and FoundationDB.

use std::{collections::HashSet, num::NonZeroU32};

use queue_provider::{
    MESSAGE_ID_LEN, MessageGroupId, MessageId, QUEUE_LEASE_SAMPLE, QueueCatalogRecord,
    QueueCleanupPage, QueueCleanupRequest, QueueDueBatch, QueueDueHead, QueueDueMark,
    QueueDueRequest, QueueIncarnation, QueueMessageRecord, QueueMessageState,
};
use storage_types::{
    Exact, MissExpectation, ReadProtection, StorageError, StorageResult, TimestampMillis,
    storage_serde,
};

use crate::{
    KvAttempt, KvMutation, KvRange, KvWriteConflicts,
    constants::{DUE_PREFIX, MESSAGE_PREFIX, MESSAGE_READ_BYTES, READY_STATE_PREFIX},
    queue_catalog,
    queue_message_row::{INLINE_LIMIT, StateRow},
    range::prefix_upper_bound,
};

/// A first message read that carried the check of a hinted catalog row
/// (W7-H). `Moved` holds the row read in the same native call when it
/// differs from the hint; none of the call's other values were decoded and
/// no dependent read was made.
pub(crate) enum Checked<T> {
    Read(T),
    Moved(Option<Box<QueueCatalogRecord>>),
}

/// A body and a hinted queue share the same read version as the protected
/// states. Neither needs its own conflict key.
async fn get_conflict_checked<A: KvAttempt>(
    native: &A,
    mut keys: Vec<Vec<u8>>,
    states: usize,
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<Exact<Option<Vec<u8>>>>> {
    if check.is_none() && states == keys.len() {
        return native
            .get_batch_exact(keys, ReadProtection::Conflict)
            .await
            .map(Checked::Read);
    }
    if let Some(expected) = check {
        keys.push(queue_catalog::name_key(&expected.queue.queue_name));
    }
    let mut protections = vec![ReadProtection::Snapshot; keys.len()];
    protections[..states].fill(ReadProtection::Conflict);
    let (values, catalog) = native
        .get_batch_mixed_exact(keys, protections)
        .await?
        .split_last_if(check.is_some());
    if let Some(expected) = check {
        let current = catalog
            .flatten()
            .map(|bytes| queue_catalog::decode_named_value(&bytes, &expected.queue.queue_name))
            .transpose()?;
        if current.as_ref() != Some(expected) {
            return Ok(Checked::Moved(current.map(Box::new)));
        }
    }
    Ok(Checked::Read(values))
}

/// Check the catalog hint before interpreting any data from the scan.
async fn scan_checked<A: KvAttempt>(
    native: &A,
    mut ranges: Vec<KvRange>,
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<Exact<crate::KvRangePage>>> {
    if let Some(expected) = check {
        ranges.push(queue_catalog::queue_name_range(&expected.queue.queue_name));
    }
    let pages = native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?;
    let (pages, catalog) = pages.split_last_if(check.is_some());
    if let Some((expected, page)) = check.zip(catalog) {
        let current = queue_catalog::decode_named_page(page, &expected.queue.queue_name)?;
        if current.as_ref() != Some(expected) {
            return Ok(Checked::Moved(current.map(Box::new)));
        }
    }
    Ok(Checked::Read(pages))
}

// A random starting bucket spreads receivers over immediate messages.
// Timers stay in time order. A skew-protected lease never hides a delayed send.
const DELAYED: u8 = 0;
const LEASED: u8 = 1;
const READY: u8 = 2;
const TIMER_SAMPLE: NonZeroU32 = NonZeroU32::MIN.saturating_add(128 - 1);
const NAMED: u8 = 4;
pub(crate) const TENANT_PREFIX: &[u8] = b"\x7fq/g/";

fn due_prefixes(incarnation: QueueIncarnation, grouped: bool) -> impl Iterator<Item = Vec<u8>> {
    [0, NAMED]
        .into_iter()
        .take(if grouped { 2 } else { 1 })
        .flat_map(move |base| {
            [READY, DELAYED, LEASED].map(|kind| {
                if base + kind == READY {
                    [READY_STATE_PREFIX, incarnation.as_bytes()].concat()
                } else {
                    [DUE_PREFIX, incarnation.as_bytes(), &[base + kind]].concat()
                }
            })
        })
}

fn immediate(prefix: &[u8]) -> bool {
    prefix.starts_with(READY_STATE_PREFIX)
        || prefix.last().is_some_and(|code| code % NAMED == READY)
}

/// Look between busy tenants, including when their ready rows fill the
/// entire time-ordered sample. The zero delimiter cannot occur in an ID.
fn tenant_ranges(
    incarnation: QueueIncarnation,
    noisy: &[MessageGroupId],
    limit: NonZeroU32,
    out: &mut Vec<(Vec<u8>, KvRange)>,
) -> StorageResult<()> {
    for leased in [0, 1] {
        let prefix = [TENANT_PREFIX, incarnation.as_bytes(), &[leased]].concat();
        let mut begin = prefix.clone();
        for group in noisy {
            let end = [prefix.as_slice(), group.as_bytes(), &[0]].concat();
            let after = upper_bound(&end)?;
            out.push((
                prefix.clone(),
                KvRange::forward(begin, end, limit, MESSAGE_READ_BYTES),
            ));
            begin = after;
        }
        let end = upper_bound(&prefix)?;
        out.push((
            prefix,
            KvRange::forward(begin, end, limit, MESSAGE_READ_BYTES),
        ));
    }
    Ok(())
}

pub(crate) fn upper_bound(prefix: &[u8]) -> StorageResult<Vec<u8>> {
    prefix_upper_bound(prefix)
        .ok_or_else(|| StorageError::internal("KV queue index has no upper bound"))
}

/// Read each timer head and both sides of the immediate-message seek in
/// one snapshot. Use the wrap only to fill a short sample.
pub(crate) async fn read_due_messages<A: KvAttempt>(
    native: &mut A,
    request: &QueueDueRequest<'_>,
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<QueueDueBatch>> {
    let limit = request.limit.saturating_add(1);
    let mut ranges = Vec::new();
    let mut prefixes = Vec::new();
    for prefix in due_prefixes(request.incarnation, request.has_message_groups) {
        let end = upper_bound(&prefix)?;
        if immediate(&prefix) {
            let pivot = [
                prefix.as_slice(),
                &((request.rotation >> 16) as u16).to_be_bytes(),
            ]
            .concat();
            ranges.push(KvRange::forward(
                pivot.clone(),
                end,
                limit,
                MESSAGE_READ_BYTES,
            ));
            ranges.push(KvRange::forward(
                prefix.clone(),
                pivot,
                limit,
                MESSAGE_READ_BYTES,
            ));
        } else {
            let leased = prefix.last().is_some_and(|code| code % NAMED == LEASED);
            let cutoff = if leased {
                request.leased_due_by()
            } else {
                request.captured_at
            };
            let split = due_split(&prefix, cutoff)?;
            let active = if leased && request.has_message_groups {
                NonZeroU32::new(QUEUE_LEASE_SAMPLE as u32 / 2).unwrap_or(NonZeroU32::MIN)
            } else {
                NonZeroU32::MIN
            };
            ranges.push(KvRange::forward(
                prefix.clone(),
                split.clone(),
                TIMER_SAMPLE.max(limit),
                MESSAGE_READ_BYTES,
            ));
            ranges.push(KvRange::forward(split, end, active, MESSAGE_READ_BYTES));
        }
        prefixes.push(prefix);
    }
    if let Some(name) = &request.dead_letter_target {
        // The value rides in the existing snapshot wave. Protect its point
        // key so a concurrent permission change aborts this claim's writes.
        native.native_protect_reads(&[queue_catalog::name_key(name)], &[])?;
        ranges.push(queue_catalog::queue_name_range(name));
    }
    // On a busy standard queue the first range usually fills the request.
    // Reserve one in eight selections for due timers even during sustained
    // sends. Use different bits for the bucket and candidate slot.
    let sampled = request.backlogged
        && !request.has_message_groups
        && request.dead_letter_target.is_none()
        && (request.rotation >> 13) & 7 != 0;
    let deferred = sampled.then(|| {
        ranges[0].limit = request.limit;
        ranges.split_off(1)
    });
    let pages = match scan_checked(native, ranges, check).await? {
        Checked::Read(pages) => pages,
        Checked::Moved(current) => return Ok(Checked::Moved(current)),
    };
    let (pages, dead_letter_page) = pages.split_last_if(request.dead_letter_target.is_some());
    let dead_letter_target = match request.dead_letter_target.as_ref().zip(dead_letter_page) {
        Some((name, page)) => queue_catalog::decode_named_page(page, name)?,
        None => None,
    };
    let mut pages = pages.into_vec();
    if let Some(deferred) = deferred {
        if pages[0].entries.len() >= request.limit.get() as usize {
            // The wrap and timer rows remain unknown. Never turn a short
            // selection (e.g. a sender ahead of our clock) into a drained hint.
            prefixes.truncate(1);
            pages.push(crate::KvRangePage {
                entries: Vec::new(),
                more: true,
            });
        } else {
            pages.extend(
                native
                    .scan_batch_exact(deferred, ReadProtection::Snapshot)
                    .await?,
            );
        }
    }
    let mut pages = pages.into_iter();
    let mut entries = Vec::new();
    let mut uncertain = false;
    let mut active = Vec::new();
    for prefix in &prefixes {
        let page = pages.next().ok_or_else(missing_page)?;
        let rest = pages.next().ok_or_else(missing_page)?;
        let mut rows = page.entries;
        if immediate(prefix) {
            let left = (limit.get() as usize).saturating_sub(rows.len());
            uncertain |= page.more || rest.more || rest.entries.len() > left;
            rows.extend(rest.entries.into_iter().take(left));
        } else {
            // Pick a batch across the due timers, without letting a backlog
            // of expired leases crowd out new sends.
            let slot = storage_types::ClaimSlot {
                limit,
                rotation: request.rotation >> 8,
            };
            for row in &rows[slot.positions(rows.len())] {
                entries.push(decode_head(prefix, row)?);
            }
            for (i, row) in rest.entries.iter().enumerate() {
                let head = decode_head(prefix, row)?;
                if let Some(received) = head.received_at
                    && head.mark.due_at > request.captured_at
                {
                    active.push((head.group.clone(), received));
                }
                if i == 0 {
                    entries.push(head);
                }
            }
            continue;
        }
        for row in rows {
            entries.push(decode_head(prefix, &row)?);
        }
    }
    let noisy = request.noisy_groups(active);
    if !noisy.is_empty() {
        include_quiet(native, request, &noisy, &mut entries).await?;
    }
    let mut selection = request.select(entries, &noisy);
    // A sender's clock can be ahead. Future rows in the sample cannot
    // prove an unsampled bucket is empty.
    if uncertain && selection.drained {
        selection.drained = false;
        selection.next_due = Some(request.captured_at);
    }
    let selected = selection.selected;
    let mut versions = selected
        .iter()
        .map(|entry| entry.retention_version)
        .filter(|version| *version < request.retention.version)
        .collect::<Vec<_>>();
    versions.sort_unstable();
    versions.dedup();
    let mut retention_cutoffs = Vec::new();
    if !versions.is_empty() {
        let changes =
            crate::queue_retention::read_changes(native, request.incarnation, versions.clone())
                .await?;
        retention_cutoffs.extend(versions.into_iter().zip(changes).filter_map(
            |(version, change)| change.map(|change| (version, change.expired_through)),
        ));
    }
    let cutoff_of = |version| {
        retention_cutoffs
            .iter()
            .find_map(|(known, cutoff)| (*known == version).then_some(*cutoff))
    };
    let live = selected
        .iter()
        .map(|entry| {
            !request
                .retention
                .is_expired(entry.created_at, cutoff_of(entry.retention_version))
        })
        .collect::<Vec<_>>();
    // All mutations, including expiry and redrive, change the state key.
    // Protect only the chosen states. The same read version supplies the
    // immutable bodies and any delivery history missing from the index.
    let protected = selected
        .iter()
        .map(|entry| {
            let address = if entry.fresh && entry.group.is_none() {
                StateRow::Ready
            } else {
                StateRow::Scheduled
            };
            address.key(request.incarnation, entry.message_id)
        })
        .collect::<Vec<_>>();
    if !protected.is_empty() {
        native.native_protect_reads(&protected, &[])?;
    }
    let mut keys = Vec::with_capacity(selected.len() * 2);
    for ((entry, live), state) in selected.iter().zip(&live).zip(protected) {
        if !entry.fresh {
            keys.push(state);
        }
        if *live && entry.inline_body.is_none() {
            keys.push(body_key(request.incarnation, entry.message_id));
        }
    }
    let values = native
        .get_batch_exact(keys, ReadProtection::Snapshot)
        .await?;
    let mut values = values.into_iter();
    let mut records = Vec::with_capacity(selected.len());
    let mut expired = Vec::new();
    for (entry, live) in selected.into_iter().zip(live) {
        let requested_body = live && entry.inline_body.is_none();
        let state = if entry.fresh {
            QueueMessageState {
                incarnation: request.incarnation,
                message_id: entry.message_id,
                inline_body: entry.inline_body,
                delivery: queue_provider::QueueDelivery::new(
                    request.queue_name,
                    entry.group,
                    entry.created_at,
                    entry.mark.due_at,
                    entry.retention_version,
                ),
            }
        } else {
            let bytes = values
                .next()
                .flatten()
                .ok_or_else(|| StorageError::internal("KV due index has no state"))?;
            let state =
                StateRow::Scheduled.decode(request.incarnation, entry.message_id, &bytes)?;
            let delivery = &state.delivery;
            if delivery.visible_at != entry.mark.due_at
                || delivery.created_at != entry.created_at
                || delivery.message_group_id != entry.group
                || delivery.retention_version != entry.retention_version
                || delivery.lease.is_some() != entry.mark.leased
            {
                return Err(StorageError::internal("KV due index differs from message"));
            }
            state
        };
        if live {
            let body = if requested_body {
                values.next().flatten()
            } else {
                None
            };
            records.push(record_with_body(state, body)?);
        } else {
            expired.push(state);
        }
    }
    Ok(Checked::Read(QueueDueBatch {
        records,
        expired,
        drained: selection.drained,
        next_due: selection.next_due,
        dead_letter_target,
    }))
}

fn missing_page() -> StorageError {
    StorageError::internal("missing queue due page")
}

async fn include_quiet<A: KvAttempt>(
    native: &A,
    request: &QueueDueRequest<'_>,
    noisy: &[MessageGroupId],
    entries: &mut Vec<QueueDueHead>,
) -> StorageResult<()> {
    let enough = |entries: &[QueueDueHead]| {
        entries
            .iter()
            .filter(|h| h.is_quiet(noisy) && request.is_due(h.mark))
            .take(request.limit.get() as usize)
            .count()
            == request.limit.get() as usize
    };
    if enough(entries) {
        return Ok(());
    }
    let limit = request.limit;
    let mut reads = Vec::new();
    tenant_ranges(request.incarnation, noisy, limit, &mut reads)?;
    let mut seen: HashSet<_> = entries.iter().map(|h| h.message_id).collect();
    let mut remaining = request.window.get() as usize;
    while !reads.is_empty() && reads.len() * limit.get() as usize <= remaining {
        remaining -= reads.len() * limit.get() as usize;
        let (bounds, ranges): (Vec<_>, Vec<_>) = reads
            .drain(..)
            .map(|(prefix, range)| ((prefix, range.end.clone()), range))
            .unzip();
        let pages = native
            .scan_batch_exact(ranges, ReadProtection::Snapshot)
            .await?;
        for ((prefix, end), page) in bounds.into_iter().zip(pages) {
            let count = page.entries.len();
            for (i, row) in page.entries.iter().enumerate() {
                let head = decode_head(&prefix, row)?;
                // A future row at the end means this tenant can be skipped.
                if page.more
                    && i + 1 == count
                    && !request.is_due(head.mark)
                    && let Some(group) = &head.group
                {
                    let begin = upper_bound(&[prefix.as_slice(), group.as_bytes(), &[0]].concat())?;
                    if begin < end {
                        reads.push((
                            prefix.clone(),
                            KvRange::forward(begin, end.clone(), limit, MESSAGE_READ_BYTES),
                        ));
                    }
                }
                if seen.insert(head.message_id) {
                    entries.push(head);
                }
            }
        }
        if enough(entries) {
            break;
        }
    }
    Ok(())
}

fn decode_head(prefix: &[u8], entry: &crate::KvEntry) -> StorageResult<QueueDueHead> {
    let invalid = || StorageError::internal("invalid KV queue due row");
    let row = entry.key.strip_prefix(prefix).ok_or_else(invalid)?;
    if let Some(incarnation) = prefix.strip_prefix(READY_STATE_PREFIX) {
        let message_id = MessageId::from_bytes(row.try_into().map_err(|_| invalid())?);
        let state = StateRow::Ready.decode(
            QueueIncarnation::try_from(incarnation)?,
            message_id,
            &entry.value,
        )?;
        let created_at = state.delivery.created_at;
        return Ok(QueueDueHead {
            message_id,
            fresh: true,
            inline_body: state.inline_body,
            group: None,
            received_at: None,
            mark: QueueDueMark {
                due_at: created_at,
                leased: false,
            },
            created_at,
            retention_version: state.delivery.retention_version,
        });
    }
    let code = *prefix.last().ok_or_else(invalid)?;
    let leased = code % 2 == 1;
    let (time_id, group) = if prefix.starts_with(TENANT_PREFIX) {
        let (name, rest) = row
            .split_at_checked(row.iter().position(|b| *b == 0).ok_or_else(invalid)?)
            .ok_or_else(invalid)?;
        (&rest[1..], Some(name))
    } else {
        let row = if immediate(prefix) {
            row.get(2..).ok_or_else(invalid)?
        } else {
            row
        };
        let (time_id, name) = row
            .split_at_checked(8 + MESSAGE_ID_LEN)
            .ok_or_else(invalid)?;
        if code < NAMED && !name.is_empty() {
            return Err(invalid());
        }
        (time_id, (code >= NAMED).then_some(name))
    };
    let group = group
        .map(|bytes| {
            MessageGroupId::try_from(String::from_utf8(bytes.to_vec()).map_err(|_| invalid())?)
                .map_err(|_| invalid())
        })
        .transpose()?;
    let (due, id) = time_id.split_first_chunk::<8>().ok_or_else(invalid)?;
    let message_id = MessageId::from_bytes(id.try_into().map_err(|_| invalid())?);
    let due_at = TimestampMillis::from_timestamp((u64::from_be_bytes(*due) ^ (1_u64 << 63)) as i64);
    let (created, rest) = entry.value.split_first_chunk::<8>().ok_or_else(invalid)?;
    let (received_at, version) = if leased {
        let (received, version) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
        (
            Some(TimestampMillis::from_timestamp(i64::from_be_bytes(
                *received,
            ))),
            version,
        )
    } else {
        (None, rest)
    };
    let retention_version = if version.is_empty() {
        0
    } else {
        u64::from_be_bytes(version.try_into().map_err(|_| invalid())?)
    };
    Ok(QueueDueHead {
        message_id,
        group,
        received_at,
        fresh: immediate(prefix),
        inline_body: None,
        mark: QueueDueMark { due_at, leased },
        created_at: TimestampMillis::from_timestamp(i64::from_be_bytes(*created)),
        retention_version,
    })
}

pub(crate) async fn read_due_head<A: KvAttempt>(
    native: &A,
    incarnation: QueueIncarnation,
    has_message_groups: bool,
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<Vec<QueueDueMark>>> {
    let prefixes = due_prefixes(incarnation, has_message_groups).collect::<Vec<_>>();
    let ranges = prefixes
        .iter()
        .map(|prefix| KvRange::try_for_prefix(prefix.clone(), NonZeroU32::MIN, MESSAGE_READ_BYTES))
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = match scan_checked(native, ranges, check).await? {
        Checked::Read(pages) => pages,
        Checked::Moved(current) => return Ok(Checked::Moved(current)),
    };
    // One minimum per lease class is sufficient, including during group
    // activation.
    let mut heads = Vec::<QueueDueMark>::with_capacity(2);
    for (prefix, page) in pages.zip(prefixes) {
        if let Some(entry) = page.entries.first() {
            let mut mark = decode_head(&prefix, entry)?.mark;
            if immediate(&prefix) && page.more {
                mark.due_at = TimestampMillis::from_timestamp(0);
            }
            if let Some(head) = heads.iter_mut().find(|head| head.leased == mark.leased) {
                head.due_at = head.due_at.min(mark.due_at);
            } else {
                heads.push(mark);
            }
        }
    }
    Ok(Checked::Read(heads))
}

pub(crate) fn state_keys(incarnation: QueueIncarnation, id: MessageId) -> [Vec<u8>; 2] {
    StateRow::ALL.map(|row| row.key(incarnation, id))
}

/// Exactly one address is live, including across the first lease transition.
fn decode_pair(
    incarnation: QueueIncarnation,
    id: MessageId,
    values: &[Option<Vec<u8>>; 2],
) -> StorageResult<Option<QueueMessageState>> {
    let (row, bytes) = match values {
        [None, None] => return Ok(None),
        [Some(bytes), None] => (StateRow::Ready, bytes),
        [None, Some(bytes)] => (StateRow::Scheduled, bytes),
        _ => return Err(StorageError::internal("KV message occupies two states")),
    };
    row.decode(incarnation, id, bytes).map(Some)
}

fn record_with_body(
    state: QueueMessageState,
    separate: Option<Vec<u8>>,
) -> StorageResult<QueueMessageRecord> {
    let bytes = match (state.inline_body.as_deref(), separate.as_deref()) {
        (Some(bytes), None) | (None, Some(bytes)) => bytes,
        _ => {
            return Err(StorageError::internal(
                "KV queue message needs exactly one body",
            ));
        }
    };
    let body = storage_serde::from_bytes(bytes)?;
    Ok(QueueMessageRecord { state, body })
}

pub(crate) async fn read_message_states_by_id<A: KvAttempt>(
    native: &A,
    incarnation: QueueIncarnation,
    ids: &[MessageId],
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<Exact<Option<QueueMessageState>>>> {
    let keys = ids
        .iter()
        .flat_map(|id| state_keys(incarnation, *id))
        .collect();
    let values = match get_conflict_checked(native, keys, ids.len() * 2, check).await? {
        Checked::Read(values) => values,
        Checked::Moved(current) => return Ok(Checked::Moved(current)),
    };
    let states = ids
        .iter()
        .zip(values.as_slice().as_chunks::<2>().0)
        .map(|(id, pair)| decode_pair(incarnation, *id, pair))
        .collect::<StorageResult<_>>()?;
    Exact::try_new(ids.len(), states).map(Checked::Read)
}

pub(crate) async fn read_cleanup_states<A: KvAttempt>(
    native: &A,
    addresses: Vec<queue_provider::QueueCleanupCursor>,
    protection: ReadProtection,
) -> StorageResult<Exact<Option<QueueMessageState>>> {
    let keys = addresses
        .iter()
        .flat_map(|address| state_keys(address.incarnation, address.message_id))
        .collect();
    let values = native.get_batch_exact(keys, protection).await?;
    let states = addresses
        .iter()
        .zip(values.as_slice().as_chunks::<2>().0)
        .map(|(address, pair)| decode_pair(address.incarnation, address.message_id, pair))
        .collect::<StorageResult<_>>()?;
    Exact::try_new(addresses.len(), states)
}

/// Fetch protected states and any separate immutable bodies together.
pub(crate) async fn read_messages_by_id<A: KvAttempt>(
    native: &A,
    incarnation: QueueIncarnation,
    ids: &[MessageId],
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<Exact<Option<QueueMessageRecord>>>> {
    let mut keys = Vec::with_capacity(ids.len() * 3);
    keys.extend(ids.iter().flat_map(|id| state_keys(incarnation, *id)));
    keys.extend(ids.iter().map(|id| body_key(incarnation, *id)));
    let mut values = match get_conflict_checked(native, keys, ids.len() * 2, check).await? {
        Checked::Read(values) => values.into_vec(),
        Checked::Moved(current) => return Ok(Checked::Moved(current)),
    };
    let (states, bodies) = values.split_at_mut(ids.len() * 2);
    let records = ids
        .iter()
        .zip(states.as_chunks::<2>().0)
        .zip(bodies)
        .map(
            |((id, pair), body)| match decode_pair(incarnation, *id, pair)? {
                Some(state) => record_with_body(state, body.take()).map(Some),
                None if body.is_none() => Ok(None),
                None => Err(StorageError::internal("KV queue body has no state")),
            },
        )
        .collect::<StorageResult<_>>()?;
    Exact::try_new(ids.len(), records).map(Checked::Read)
}

/// One protected presence read of the state keys of new messages. A message
/// deleted earlier in this attempt reads as absent (the attempt reads its own
/// writes). With `check`, the hinted catalog key rides in the same call (W7-H).
pub(crate) async fn require_absent<A: KvAttempt>(
    native: &mut A,
    records: &[QueueMessageRecord],
    check: Option<&QueueCatalogRecord>,
) -> StorageResult<Checked<KvWriteConflicts>> {
    let mut conflicts = KvWriteConflicts::All;
    let present = if let [first, .., last] = records
        && records.windows(2).all(|pair| {
            let (a, left) = pair[0].identity();
            let (b, right) = pair[1].identity();
            a == b && u128::from_be_bytes(*left).checked_add(1) == Some(u128::from_be_bytes(*right))
        }) {
        let ranges = StateRow::ALL.map(|row| {
            let begin = row.key(first.state.incarnation, first.state.message_id);
            let mut end = row.key(last.state.incarnation, last.state.message_id);
            end.push(0);
            KvRange::forward(begin, end, NonZeroU32::MIN, MESSAGE_READ_BYTES)
        });
        native.native_protect_reads(&[], &ranges)?;
        let row = StateRow::of(&first.state);
        if records
            .iter()
            .all(|record| StateRow::of(&record.state) == row)
        {
            let range = if row == StateRow::Ready {
                &ranges[0]
            } else {
                &ranges[1]
            };
            conflicts = KvWriteConflicts::Range {
                begin: range.begin.clone(),
                end: range.end.clone(),
            };
        }
        match scan_checked(native, Vec::from(ranges), check).await? {
            Checked::Read(pages) => pages.iter().any(|page| !page.entries.is_empty()),
            Checked::Moved(current) => return Ok(Checked::Moved(current)),
        }
    } else {
        reject_repeated(records, QueueMessageRecord::identity)?;
        let keys = records
            .iter()
            .flat_map(|record| state_keys(record.state.incarnation, record.state.message_id))
            .collect();
        match get_conflict_checked(native, keys, records.len() * 2, check).await? {
            Checked::Read(values) => values.iter().any(Option::is_some),
            Checked::Moved(current) => return Ok(Checked::Moved(current)),
        }
    };
    if present {
        return Err(StorageError::write_miss(
            "queue_message",
            MissExpectation::Absent,
        ));
    }
    Ok(Checked::Read(conflicts))
}

/// The insert check of `records` from an absence read that an earlier wave
/// of this attempt made under `incarnation` (W8-E-e); `checked` holds each
/// read id and whether its state key was present. `None` when a record is
/// not covered: the caller reads as `require_absent` does. Nothing of this
/// attempt wrote message keys between that read and this insert.
pub(crate) fn checked_absence(
    records: &[QueueMessageRecord],
    incarnation: QueueIncarnation,
    checked: &[(MessageId, bool)],
) -> Option<StorageResult<()>> {
    let mut present = false;
    for record in records {
        if record.state.incarnation != incarnation {
            return None;
        }
        // At most 32 ids: a linear scan.
        let (_, is_present) = checked
            .iter()
            .find(|(id, _)| *id == record.state.message_id)?;
        present |= *is_present;
    }
    if let Err(error) = reject_repeated(records, QueueMessageRecord::identity) {
        return Some(Err(error));
    }
    if present {
        return Some(Err(StorageError::write_miss(
            "queue_message",
            MissExpectation::Absent,
        )));
    }
    Some(Ok(()))
}

/// Every insert, move and delete changes the state. An immutable body,
/// its chunks and the scheduling indexes never change independently.
struct MessageWrites {
    states: Vec<KvMutation>,
    dependent: Vec<KvMutation>,
}

impl MessageWrites {
    fn new(count: usize) -> Self {
        Self {
            states: Vec::with_capacity(count),
            dependent: Vec::with_capacity(count * 2),
        }
    }

    fn stage(self, native: &mut impl KvAttempt, conflicts: KvWriteConflicts) -> StorageResult<()> {
        if !self.states.is_empty() {
            native.stage_mutations(self.states, &mut [], conflicts)?;
        }
        if !self.dependent.is_empty() {
            native.stage_mutations(self.dependent, &mut [], KvWriteConflicts::Covered)?;
        }
        Ok(())
    }
}

pub(crate) fn stage_inserts(
    native: &mut impl KvAttempt,
    records: Vec<QueueMessageRecord>,
    conflicts: KvWriteConflicts,
) -> StorageResult<()> {
    let mut writes = MessageWrites::new(records.len());
    for QueueMessageRecord { mut state, body } in records {
        let bytes = storage_serde::to_bytes(&body)?;
        state.inline_body =
            if StateRow::of(&state) == StateRow::Ready && bytes.len() <= INLINE_LIMIT {
                Some(bytes.into())
            } else {
                let key = body_key(state.incarnation, state.message_id);
                writes.dependent.push(KvMutation::insert(key, bytes));
                None
            };
        put_state(&state, None, &mut writes)?;
    }
    writes.stage(native, conflicts)
}

pub(crate) fn write_message_states(
    native: &mut impl KvAttempt,
    changes: Vec<(QueueMessageState, QueueMessageState)>,
) -> StorageResult<()> {
    reject_repeated(&changes, |(state, _)| state.identity())?;
    let mut writes = MessageWrites::new(changes.len());
    for (mut state, previous) in changes {
        if state.identity() != previous.identity() {
            return Err(StorageError::internal(
                "KV queue state change names two messages",
            ));
        }
        state.inline_body.clone_from(&previous.inline_body);
        put_state(&state, Some(&previous), &mut writes)?;
    }
    writes.stage(native, KvWriteConflicts::All)
}

pub(crate) fn delete_messages(
    native: &mut impl KvAttempt,
    states: Vec<QueueMessageState>,
) -> StorageResult<()> {
    reject_repeated(&states, QueueMessageState::identity)?;
    let mut writes = MessageWrites::new(states.len());
    for state in states {
        delete_indexes(&state, &mut writes.dependent);
        writes.states.push(KvMutation::DeleteUnchunked {
            key: StateRow::of(&state).key(state.incarnation, state.message_id),
        });
        if state.inline_body.is_none() {
            writes.dependent.push(KvMutation::Delete {
                key: body_key(state.incarnation, state.message_id),
            });
        }
    }
    writes.stage(native, KvWriteConflicts::All)
}

pub(crate) fn reject_repeated<T>(
    records: &[T],
    identity: impl Fn(&T) -> (QueueIncarnation, MessageId),
) -> StorageResult<()> {
    if records.iter().enumerate().any(|(i, record)| {
        let id = identity(record);
        records[..i].iter().any(|earlier| identity(earlier) == id)
    }) {
        return Err(StorageError::internal(
            "KV queue write batch repeats a message key",
        ));
    }
    Ok(())
}

fn put_state(
    state: &QueueMessageState,
    previous: Option<&QueueMessageState>,
    writes: &mut MessageWrites,
) -> StorageResult<()> {
    let row = StateRow::of(state);
    writes.states.push(KvMutation::PutUnchunked {
        key: row.key(state.incarnation, state.message_id),
        value: row.encode(state)?,
    });
    if let Some(old) = previous {
        let old_row = StateRow::of(old);
        if old_row != row {
            writes.states.push(KvMutation::DeleteUnchunked {
                key: old_row.key(old.incarnation, old.message_id),
            });
        }
        // A checkpoint changes no scheduling key or covering value.
        if old_row == row
            && state.delivery.visible_at == old.delivery.visible_at
            && state.delivery.lease == old.delivery.lease
            && state.delivery.message_group_id == old.delivery.message_group_id
            && state.delivery.created_at == old.delivery.created_at
            && state.delivery.retention_version == old.delivery.retention_version
        {
            return Ok(());
        }
        delete_indexes(old, &mut writes.dependent);
    }
    if row == StateRow::Scheduled {
        for key in due_keys(state) {
            writes.dependent.push(KvMutation::PutUnchunked {
                key,
                value: due_value(state),
            });
        }
    }
    Ok(())
}

fn delete_indexes(state: &QueueMessageState, out: &mut Vec<KvMutation>) {
    if StateRow::of(state) == StateRow::Scheduled {
        out.extend(due_keys(state).map(|key| KvMutation::DeleteUnchunked { key }));
    }
}

/// Two bounded regions (decision D6): due (`<= captured_at`) and later.
/// Each stops after `scan_limit` entries; pages are sized by bytes. Each entry
/// gives its physical facts to the provider's bucket rule. The ready rows are
/// ordered by id, not by due time, so their ranges hold rows of both regions:
/// each row uses the limit of its own region, and later rows do not hide due
/// ones.
pub(crate) async fn read_queue_count_records<A: KvAttempt>(
    native: &A,
    incarnation: QueueIncarnation,
    has_message_groups: bool,
    captured_at: TimestampMillis,
    scan_limit: queue_provider::QueueCountLimits,
) -> StorageResult<Vec<queue_provider::QueueMessageCountRecord>> {
    let mut counts = Vec::new();
    let limits = [scan_limit.due.get(), scan_limit.later.get()];
    // Entries to scan: the due ranges, the later ranges, the mixed ranges.
    let mut remaining = [limits[0], limits[1], limits[0].saturating_add(limits[1])];
    let mut uncounted = limits;
    let mut pending = Vec::new();
    for prefix in due_prefixes(incarnation, has_message_groups) {
        if immediate(&prefix) {
            pending.push((MIXED, prefix.clone(), prefix.clone(), upper_bound(&prefix)?));
            continue;
        }
        let split = due_split(&prefix, captured_at)?;
        let end = prefix_upper_bound(&prefix)
            .ok_or_else(|| StorageError::internal("KV queue count has no upper bound"))?;
        pending.push((0, prefix.clone(), prefix.clone(), split.clone()));
        pending.push((1, prefix, split, end));
    }
    // Divide each remaining budget across its unfinished ranges. An empty
    // shard releases its unused share to the next batch.
    while !pending.is_empty() {
        let mut budget = remaining;
        let mut active = [0u32; 3];
        for (region, ..) in &pending {
            active[*region] += 1;
        }
        let mut deferred = Vec::new();
        let mut requested = Vec::with_capacity(pending.len());
        for (region, prefix, begin, end) in pending {
            let share = budget[region]
                .div_ceil(active[region])
                .min(COUNT_PAGE_ENTRIES);
            active[region] -= 1;
            let Some(limit) = NonZeroU32::new(share) else {
                deferred.push((region, prefix, begin, end));
                continue;
            };
            budget[region] -= share;
            requested.push((
                region,
                prefix,
                KvRange::forward(begin, end, limit, MESSAGE_READ_BYTES),
            ));
        }
        let pages = read_count_pages(native, &requested).await?;
        for ((region, prefix, range), page) in pages.zip(requested) {
            for entry in &page.entries {
                let row = decode_head(&prefix, entry)?;
                remaining[region] -= 1;
                let due = row.mark.due_at <= captured_at;
                let left = &mut uncounted[usize::from(!due)];
                if *left == 0 {
                    continue;
                }
                *left -= 1;
                counts.push(queue_provider::QueueMessageCountRecord {
                    due,
                    leased: row.mark.leased,
                    created_at: row.created_at,
                    retention_version: row.retention_version,
                });
            }
            if page.more && remaining[region] > 0 {
                let last = page
                    .entries
                    .last()
                    .ok_or_else(|| StorageError::internal("KV queue count page cannot advance"))?;
                let mut begin = last.key.clone();
                begin.push(0);
                deferred.push((region, prefix, begin, range.end));
            }
        }
        deferred.retain(|(region, ..)| {
            remaining[*region] > 0
                && match *region {
                    MIXED => uncounted != [0, 0],
                    region => uncounted[region] > 0,
                }
        });
        pending = deferred;
    }
    Ok(counts)
}

/// Join only touching spans. The smallest share fits every possible
/// distribution of the returned rows. Finish any unread suffix before
/// redistributing shares.
async fn read_count_pages<A: KvAttempt>(
    native: &A,
    requested: &[(usize, Vec<u8>, KvRange)],
) -> StorageResult<Exact<crate::KvRangePage>> {
    let runs = || requested.chunk_by(|left, right| left.2.end == right.2.begin);
    let mut ranges = Vec::new();
    for run in runs() {
        let first = &run[0].2;
        let last = &run[run.len() - 1].2;
        let limit = run
            .iter()
            .fold(first.limit, |limit, r| limit.min(r.2.limit));
        ranges.push(KvRange::forward(
            first.begin.clone(),
            last.end.clone(),
            limit,
            MESSAGE_READ_BYTES,
        ));
    }
    let results = native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?;
    let mut pages = Vec::with_capacity(requested.len());
    let mut suffix = Vec::new();
    let mut destinations = Vec::new();
    for (run, page) in results.zip(runs()) {
        let mut entries = page.entries;
        for (_, _, range) in run {
            let n = entries.partition_point(|entry| entry.key < range.end);
            let rest = if n == 0 {
                std::mem::take(&mut entries)
            } else {
                entries.split_off(n)
            };
            let mut more = page.more && rest.is_empty();
            if more && run.len() > 1 {
                let used: usize = entries.iter().map(|e| e.key.len() + e.value.len()).sum();
                let bytes = range.max_bytes.get().saturating_sub(used);
                if let (Some(limit), Some(max_bytes)) = (
                    NonZeroU32::new(range.limit.get() - n as u32),
                    std::num::NonZeroUsize::new(bytes),
                ) {
                    let mut tail = range.clone();
                    if let Some(last) = entries.last() {
                        tail.begin.clone_from(&last.key);
                        tail.begin.push(0);
                    }
                    tail.limit = limit;
                    tail.max_bytes = max_bytes;
                    suffix.push(tail);
                    destinations.push((pages.len(), bytes));
                    more = false;
                }
            }
            pages.push(crate::KvRangePage { entries, more });
            entries = rest;
        }
    }
    if !suffix.is_empty() {
        let tails = native
            .scan_batch_exact(suffix, ReadProtection::Snapshot)
            .await?;
        for ((index, bytes), tail) in tails.zip(destinations) {
            let page = &mut pages[index];
            // Native reads allow an oversized first row for progress. A
            // continuation of a partial page has already made that progress.
            if page.entries.is_empty() {
                *page = tail;
            } else if tail
                .entries
                .first()
                .is_some_and(|e| e.key.len() + e.value.len() > bytes)
            {
                page.more = true;
            } else {
                page.entries.extend(tail.entries);
                page.more = tail.more;
            }
        }
    }
    Exact::try_new(requested.len(), pages)
}

fn due_split(prefix: &[u8], at: TimestampMillis) -> StorageResult<Vec<u8>> {
    prefix_upper_bound(&[prefix, &crate::range::ordered_timestamp(at)].concat())
        .ok_or_else(|| StorageError::internal("KV queue due upper bound overflowed"))
}

/// The region of the ready ranges in a count.
const MIXED: usize = 2;

/// Bound one native page of covering due-index entries.
const COUNT_PAGE_ENTRIES: u32 = 20_000;

pub(crate) async fn read_message_cleanup_page<A: KvAttempt>(
    native: &A,
    request: &QueueCleanupRequest,
    protection: ReadProtection,
) -> StorageResult<QueueCleanupPage> {
    let ranges = StateRow::ALL
        .into_iter()
        .map(|row| {
            let mut begin = row.prefix().to_vec();
            if let Some(cursor) = request.exclusive_start {
                begin = row.key(cursor.incarnation, cursor.message_id);
                begin.push(0);
            }
            // A native scan may report more when it returns exactly the limit.
            // One lookahead avoids an empty continuation at an exact boundary.
            Ok(KvRange::forward(
                begin,
                upper_bound(row.prefix())?,
                request.limit.saturating_add(1),
                MESSAGE_READ_BYTES,
            ))
        })
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = native.scan_batch_exact(ranges, protection).await?;
    let mut rows = Vec::new();
    let mut through = None;
    for (row, page) in StateRow::ALL.into_iter().zip(pages) {
        // A range may end at its byte limit before its row limit. Advancing
        // farther in the other range would skip the unread suffix.
        if page.more && page.entries.is_empty() {
            return Err(StorageError::internal("KV queue cleanup cannot advance"));
        }
        for entry in page.entries {
            rows.push(decode_state_entry(row, &entry.key, &entry.value)?);
        }
        if page.more
            && let Some(last) = rows.last()
        {
            let cursor = last.cleanup_cursor();
            through = Some(through.map_or(cursor, |earlier| cursor.min(earlier)));
        }
    }
    if let Some(end) = through {
        rows.retain(|state| state.cleanup_cursor() <= end);
    }
    rows.sort_unstable_by_key(QueueMessageState::cleanup_cursor);
    let limit = request.limit.get() as usize;
    let more = through.is_some() || rows.len() > limit;
    rows.truncate(limit);
    Ok(QueueCleanupPage { rows, more })
}

pub(crate) fn decode_state_entry(
    row: StateRow,
    key: &[u8],
    value: &[u8],
) -> StorageResult<QueueMessageState> {
    let suffix = key
        .strip_prefix(row.prefix())
        .ok_or_else(|| StorageError::internal("invalid KV queue state prefix"))?;
    let (incarnation, id) = suffix
        .split_at_checked(16)
        .ok_or_else(|| StorageError::internal("KV queue state key is too short"))?;
    let id = MessageId::from_bytes(
        id.try_into()
            .map_err(|_| StorageError::internal("invalid KV queue state ID"))?,
    );
    row.decode(QueueIncarnation::try_from(incarnation)?, id, value)
}

pub(crate) fn body_key(incarnation: QueueIncarnation, id: MessageId) -> Vec<u8> {
    [MESSAGE_PREFIX, incarnation.as_bytes(), id.as_bytes()].concat()
}

pub(crate) fn due_keys(state: &QueueMessageState) -> impl Iterator<Item = Vec<u8>> {
    let leased = u8::from(state.delivery.lease.is_some());
    let kind = if leased != 0 {
        LEASED
    } else if state.delivery.visible_at == state.delivery.created_at
        && state.delivery.dead_letter_source_arn.is_none()
    {
        READY
    } else {
        DELAYED
    };
    let group = state
        .delivery
        .message_group_id
        .as_deref()
        .map(str::as_bytes);
    let code = kind + if group.is_some() { NAMED } else { 0 };
    let incarnation = state.incarnation.as_bytes();
    let due = crate::range::ordered_timestamp(state.delivery.visible_at);
    let id = state.message_id.as_bytes();
    // An odd multiplier permutes the low 16 bits, spreading adjacent
    // send-batch entries over the available buckets.
    let slot = u16::from_be_bytes([id[14], id[15]])
        .wrapping_mul(40_503)
        .to_be_bytes();
    let bucket = if kind == READY { slot.as_slice() } else { &[] };
    let primary = [
        DUE_PREFIX,
        incarnation,
        &[code],
        bucket,
        &due,
        id,
        group.unwrap_or_default(),
    ]
    .concat();
    std::iter::once(primary).chain(
        group.map(|name| [TENANT_PREFIX, incarnation, &[leased], name, &[0], &due, id].concat()),
    )
}

pub(crate) fn due_value(state: &QueueMessageState) -> Vec<u8> {
    let mut value = Vec::with_capacity(24);
    value.extend_from_slice(&state.delivery.created_at.timestamp_millis().to_be_bytes());
    if let Some(lease) = state.delivery.lease {
        value.extend_from_slice(&lease.received_at.timestamp_millis().to_be_bytes());
    }
    if state.delivery.retention_version != 0 {
        value.extend_from_slice(&state.delivery.retention_version.to_be_bytes());
    }
    value
}
