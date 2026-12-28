//! The delivery payload and state keys for RocksDB and FoundationDB (W3S
//! plan 5.5). A payload key is written once and deleted with its state. A
//! state key is `<prefix><destination id:16><due:8, sign flipped><id>`: the
//! key holds the only due time (R2), and a state change deletes the old key
//! and puts the new one in the same attempt. A fenced write reads the
//! locator key with conflict protection first.

use std::num::NonZeroU32;

use pubsub_provider::{
    AskMode, ClaimRows, ClaimScan, DeliveryFence, DeliveryLocator, DeliveryPayload,
    DeliveryRecordId, DeliveryState, DestinationHead, DestinationId, PayloadRow,
    RecordObservations, RecordReads, StateChange, StateRow, SweepCursor, SweepLane, SweepPage,
};
use queue_provider::QueueIncarnation;
use storage_types::{
    MissExpectation, ReadProtection, StorageError, StorageResult, TimestampMillis,
};

use crate::{
    KvAttempt, KvMutation, KvRange,
    constants::{CATALOG_BYTES, PUBSUB_DELIVERY_PAYLOAD_PREFIX, PUBSUB_DELIVERY_STATE_PREFIX},
    range::prefix_upper_bound,
};

/// Due entries that a claim reads per ask at `Snapshot` before it selects
/// its slot (design 7.1).
const CLAIM_WINDOW: NonZeroU32 = NonZeroU32::MIN.saturating_add(256 - 1);
/// The sweep splits the destination space by the high 4 bits of the id;
/// each wave reads the next destination of every open lane.
const SWEEP_LANES: u8 = 16;

pub(crate) async fn store_new_deliveries<A: KvAttempt>(
    native: &mut A,
    rows: Vec<pubsub_provider::EncodedDelivery>,
) -> StorageResult<()> {
    let keys = rows.iter().map(|row| payload_key(&row.state.id)).collect();
    let existing = native.get_batch(keys, ReadProtection::Conflict).await?;
    if existing.iter().any(Option::is_some) {
        return Err(StorageError::write_miss(
            "pubsub_delivery",
            MissExpectation::Absent,
        ));
    }
    let mut changes = Vec::with_capacity(rows.len() * 2);
    for pubsub_provider::EncodedDelivery { payload, state } in rows {
        changes.push(KvMutation::insert(payload_key(&state.id), payload));
        changes.push(KvMutation::insert(
            state_key(&state.locator()),
            state.encode_value()?,
        ));
    }
    native.stage(changes)
}

/// Select from the state rows at one read version. Protect only the selected
/// keys. A lease change or deletion always clears the old state key, so the
/// same snapshot can supply the immutable payload without another state read.
pub(crate) async fn scan_claimable<A: KvAttempt>(
    native: &mut A,
    scan: &ClaimScan,
) -> StorageResult<storage_types::Exact<ClaimRows>> {
    let ranges = scan
        .asks
        .iter()
        .map(|ask| partition_range(ask.destination.id(), CLAIM_WINDOW))
        .collect::<StorageResult<Vec<_>>>()?;
    let pages = native
        .scan_batch_exact(ranges, ReadProtection::Snapshot)
        .await?;
    let mut chosen = Vec::with_capacity(scan.asks.len());
    let mut protected = Vec::new();
    let mut payloads = Vec::new();
    for (ask, page) in scan.asks.iter().zip(pages) {
        let entries = page
            .entries
            .into_iter()
            .map(|entry| decode_locator(&entry.key).map(|locator| (locator, entry)))
            .collect::<StorageResult<Vec<_>>>()?;
        let candidates: Vec<_> = entries
            .iter()
            .enumerate()
            .filter_map(|(index, (locator, row))| {
                // The deadline of an undecodable state is unknown here: the
                // provider decides whether to drop it or set it aside.
                let due = locator.due_at <= scan.now
                    && (ask.mode != AskMode::DeadlineOnly
                        || DeliveryState::decode_value(locator, &row.value)
                            .map_or(true, |state| state.retry_deadline <= scan.now));
                due.then_some(index)
            })
            .collect();
        let picked = &candidates[scan.slot(ask).positions(candidates.len())];
        let mut next_due = None;
        let mut states = Vec::with_capacity(picked.len());
        let mut selected = picked.iter().copied().peekable();
        for (i, (locator, entry)) in entries.into_iter().enumerate() {
            if selected.next_if_eq(&i).is_some() {
                protected.push(entry.key);
                payloads.push(payload_key(&locator.id));
                states.push((locator, entry.value));
            } else if next_due.is_none() {
                next_due = Some(locator.due_at);
            }
        }
        chosen.push((ask.destination.id(), states, next_due));
    }
    native.native_protect_reads(&protected, &[])?;
    let mut values = native
        .get_batch_exact(payloads, ReadProtection::Snapshot)
        .await?
        .into_iter();
    let claims = chosen
        .into_iter()
        .map(|(destination, states, next_due)| {
            let rows = states
                .into_iter()
                .zip(values.by_ref())
                .map(|((locator, state), payload)| decode_rows(locator, &state, payload.as_deref()))
                .collect();
            ClaimRows {
                destination,
                rows,
                next_due,
            }
        })
        .collect();
    storage_types::Exact::try_new(scan.asks.len(), claims)
}

/// The claim read these keys with conflict protection in this attempt.
pub(crate) async fn store_claimed_states<A: KvAttempt>(
    native: &mut A,
    claims: Vec<(DeliveryState, DeliveryState)>,
    http_windows: Vec<pubsub_provider::HttpDeliveryWindowChange>,
) -> StorageResult<()> {
    let mut changes = Vec::with_capacity(claims.len() * 2 + http_windows.len());
    for window in http_windows {
        changes.push(KvMutation::PutUnchunked {
            key: crate::pubsub_schedule_key_layout::http_delivery_window_key(
                &window.subscription_arn,
            ),
            value: storage_types::storage_serde::to_bytes(&window.current)?,
        });
    }
    for (previous, next) in claims {
        changes.extend(move_state(&previous.locator(), &next)?);
    }
    if changes.is_empty() {
        return Ok(());
    }
    native.stage(changes)
}

pub(crate) async fn store_delivery_states<A: KvAttempt>(
    native: &mut A,
    changes: Vec<StateChange>,
) -> StorageResult<Vec<bool>> {
    let held = read_fences(native, changes.iter().map(|change| &change.expected)).await?;
    let mut mutations = Vec::with_capacity(changes.len() * 2);
    for (change, is_held) in changes.iter().zip(&held) {
        if *is_held {
            mutations.extend(move_state(&change.expected.locator, &change.next)?);
        }
    }
    if !mutations.is_empty() {
        native.stage(mutations)?;
    }
    Ok(held)
}

pub(crate) async fn delete_deliveries<A: KvAttempt>(
    native: &mut A,
    fences: Vec<DeliveryFence>,
) -> StorageResult<Vec<bool>> {
    let held = read_fences(native, fences.iter()).await?;
    stage_delivery_deletes(
        native,
        fences
            .into_iter()
            .zip(&held)
            .filter(|(_, is_held)| **is_held)
            .map(|(fence, _)| fence)
            .collect(),
    )?;
    Ok(held)
}

/// The state and payload deletes of fences read as held in this attempt.
pub(crate) fn stage_delivery_deletes<A: KvAttempt>(
    native: &mut A,
    fences: Vec<DeliveryFence>,
) -> StorageResult<()> {
    if fences.is_empty() {
        return Ok(());
    }
    let mutations = fences
        .iter()
        .flat_map(|fence| {
            [
                KvMutation::Delete {
                    key: state_key(&fence.locator),
                },
                KvMutation::Delete {
                    key: payload_key(&fence.locator.id),
                },
            ]
        })
        .collect();
    native.stage(mutations)
}

/// The fence states (`Conflict`), the queue catalog row (`Snapshot`) and,
/// with `hinted`, the state keys of `reads.message_ids` under that
/// incarnation (`Conflict`) in one `get_batch_mixed` (W3 C8, W8-E-e). The
/// second value is the presence of each message id, in input order; empty
/// without `hinted`.
pub(crate) async fn load_records<A: KvAttempt>(
    native: &mut A,
    reads: RecordReads<'_>,
    hinted: Option<QueueIncarnation>,
) -> StorageResult<(RecordObservations, Vec<bool>)> {
    let absence = hinted.filter(|_| reads.queue_name.is_some());
    let absence_count = absence.map_or(0, |_| reads.message_ids.len() * 2);
    let count = reads.fences.len() + usize::from(reads.queue_name.is_some()) + absence_count;
    if count == 0 {
        return Ok((
            RecordObservations {
                held: storage_types::Exact::empty(),
                queue: None,
            },
            Vec::new(),
        ));
    }
    let mut keys = Vec::with_capacity(count);
    let mut protections = Vec::with_capacity(count);
    for fence in reads.fences {
        keys.push(state_key(&fence.locator));
        protections.push(ReadProtection::Conflict);
    }
    if let Some(name) = reads.queue_name {
        keys.push(crate::queue_catalog::name_key(name));
        protections.push(ReadProtection::Snapshot);
    }
    if let Some(incarnation) = absence {
        for id in reads.message_ids {
            keys.extend(crate::queue_message::state_keys(incarnation, *id));
            protections.extend([ReadProtection::Conflict; 2]);
        }
    }
    let mut values = native
        .get_batch_mixed_exact(keys, protections)
        .await?
        .into_vec();
    let present = values[count - absence_count..]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| pair.iter().any(Option::is_some))
        .collect();
    values.truncate(count - absence_count);
    let queue = match reads.queue_name {
        Some(name) => values
            .pop()
            .flatten()
            .map(|bytes| crate::queue_catalog::decode_named_value(&bytes, name))
            .transpose()?,
        None => None,
    };
    let held = reads
        .fences
        .iter()
        .zip(values)
        .map(|(fence, value)| fence_holds(fence, value.as_deref()))
        .collect();
    Ok((
        RecordObservations {
            held: storage_types::Exact::try_new(reads.fences.len(), held)?,
            queue,
        },
        present,
    ))
}

/// One conflict wave of the fence locators: `true` where the stored state
/// still has the fence's generation and nonce.
async fn read_fences<'a, A: KvAttempt>(
    native: &mut A,
    fences: impl Iterator<Item = &'a DeliveryFence> + Clone,
) -> StorageResult<Vec<bool>> {
    let keys: Vec<_> = fences
        .clone()
        .map(|fence| state_key(&fence.locator))
        .collect();
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let values = native
        .get_batch_exact(keys, ReadProtection::Conflict)
        .await?;
    Ok(fences
        .zip(values)
        .map(|(fence, value)| fence_holds(fence, value.as_deref()))
        .collect())
}

fn fence_holds(fence: &DeliveryFence, value: Option<&[u8]>) -> bool {
    value.is_some_and(|bytes| {
        DeliveryState::decode_value(&fence.locator, bytes).is_ok_and(|state| fence.holds(&state))
    })
}

/// The key moves; its value bytes stay as they are.
pub(crate) async fn move_undecodable_state<A: KvAttempt>(
    native: &mut A,
    locator: &DeliveryLocator,
    until: TimestampMillis,
) -> StorageResult<()> {
    let Some(value) = native
        .get(&state_key(locator), ReadProtection::Conflict)
        .await?
    else {
        return Err(StorageError::write_miss(
            "pubsub_delivery_state",
            MissExpectation::Present,
        ));
    };
    let moved = DeliveryLocator {
        due_at: until,
        ..locator.clone()
    };
    native.stage(vec![
        KvMutation::Delete {
            key: state_key(locator),
        },
        KvMutation::Put {
            key: state_key(&moved),
            value,
        },
    ])
}

/// Delete one state key that must still be there, and the record's payload
/// (one state key per record).
pub(crate) async fn delete_state_at<A: KvAttempt>(
    native: &mut A,
    locator: &DeliveryLocator,
) -> StorageResult<()> {
    if native
        .get(&state_key(locator), ReadProtection::Conflict)
        .await?
        .is_none()
    {
        return Err(StorageError::write_miss(
            "pubsub_delivery_state",
            MissExpectation::Present,
        ));
    }
    native.stage(vec![
        KvMutation::Delete {
            key: state_key(locator),
        },
        KvMutation::Delete {
            key: payload_key(&locator.id),
        },
    ])
}

/// Waves of one `scan(limit 1)` per open lane, each starting after the last
/// destination of its lane, until `limit` destinations are visited or every
/// lane is done; read-only at `Snapshot`.
pub(crate) async fn scan_destination_heads<A: KvAttempt>(
    native: &mut A,
    after: &SweepCursor,
    limit: NonZeroU32,
) -> StorageResult<SweepPage> {
    let mut lanes = lanes_of(after);
    let mut heads = Vec::new();
    let mut unnamed = Vec::new();
    let mut visited = 0_usize;
    while visited < limit.get() as usize {
        let open: Vec<usize> = (0..lanes.len())
            .filter(|lane| lanes[*lane] != SweepLane::Done)
            .collect();
        if open.is_empty() {
            break;
        }
        let ranges = open
            .iter()
            .map(|lane| lane_range(*lane, lanes[*lane]))
            .collect::<StorageResult<Vec<_>>>()?;
        let pages = native.scan_batch(ranges, ReadProtection::Snapshot).await?;
        let mut undecodable = Vec::new();
        for (lane, page) in open.into_iter().zip(pages) {
            let Some(entry) = page.entries.first() else {
                lanes[lane] = SweepLane::Done;
                continue;
            };
            let locator = decode_locator(&entry.key)?;
            lanes[lane] = SweepLane::After(Some(locator.destination));
            visited += 1;
            match DeliveryState::decode_value(&locator, &entry.value) {
                Ok(state) => heads.push(DestinationHead {
                    destination: state.destination,
                    head_due: locator.due_at,
                    head_retry_deadline: state.retry_deadline,
                }),
                Err(_) => undecodable.push(locator),
            }
        }
        undecodable_heads(native, undecodable, &mut heads, &mut unnamed).await?;
    }
    let is_done = lanes.iter().all(|lane| *lane == SweepLane::Done);
    Ok(SweepPage {
        heads,
        unnamed,
        next: (!is_done).then_some(SweepCursor(lanes)),
    })
}

/// A head whose state does not decode still names its destination, so that
/// a claim is asked and sets the head aside (W3S review finding 2). The
/// destination text comes from the record's payload, which carries it; the
/// head's own due time stands for its retry deadline. A head whose payload
/// does not decode either goes to `unnamed`.
async fn undecodable_heads<A: KvAttempt>(
    native: &mut A,
    locators: Vec<DeliveryLocator>,
    heads: &mut Vec<DestinationHead>,
    unnamed: &mut Vec<DeliveryLocator>,
) -> StorageResult<()> {
    if locators.is_empty() {
        return Ok(());
    }
    let payloads = native
        .get_batch(
            locators
                .iter()
                .map(|locator| payload_key(&locator.id))
                .collect(),
            ReadProtection::Snapshot,
        )
        .await?;
    for (locator, bytes) in locators.into_iter().zip(payloads) {
        let destination = bytes
            .and_then(|bytes| DeliveryPayload::decode(&bytes, &locator.id).ok())
            .map(|payload| payload.destination)
            .filter(|destination| destination.id() == locator.destination);
        match destination {
            Some(destination) => heads.push(DestinationHead {
                destination,
                head_due: locator.due_at,
                head_retry_deadline: locator.due_at,
            }),
            None => unnamed.push(locator),
        }
    }
    Ok(())
}

/// A cursor of one lane (a pass start) becomes one lane per id range: lanes
/// below the start are done for this pass, the start's lane continues after
/// it, and later lanes start at their beginning.
fn lanes_of(after: &SweepCursor) -> Vec<SweepLane> {
    if after.0.len() == usize::from(SWEEP_LANES) {
        return after.0.clone();
    }
    let start = match after.0.first() {
        Some(SweepLane::After(Some(id))) => Some(*id),
        Some(SweepLane::Done) => return vec![SweepLane::Done; usize::from(SWEEP_LANES)],
        _ => None,
    };
    (0..SWEEP_LANES)
        .map(|lane| match start {
            None => SweepLane::After(None),
            Some(id) => match lane.cmp(&(id.as_bytes()[0] >> 4)) {
                std::cmp::Ordering::Less => SweepLane::Done,
                std::cmp::Ordering::Equal => SweepLane::After(Some(id)),
                std::cmp::Ordering::Greater => SweepLane::After(None),
            },
        })
        .collect()
}

fn lane_range(lane: usize, position: SweepLane) -> StorageResult<KvRange> {
    let lane = u8::try_from(lane).map_err(|_| StorageError::internal("sweep lane is invalid"))?;
    let begin = match position {
        SweepLane::After(Some(id)) => upper_bound(&partition_prefix(id))?,
        SweepLane::After(None) | SweepLane::Done => {
            [PUBSUB_DELIVERY_STATE_PREFIX, &[lane << 4]].concat()
        }
    };
    let end = if lane + 1 == SWEEP_LANES {
        upper_bound(PUBSUB_DELIVERY_STATE_PREFIX)?
    } else {
        [PUBSUB_DELIVERY_STATE_PREFIX, &[(lane + 1) << 4]].concat()
    };
    Ok(KvRange::forward(begin, end, NonZeroU32::MIN, CATALOG_BYTES))
}

/// One delivery: the partition that the caller or the payload names is
/// scanned for the id. With neither, every partition is scanned (audits).
pub(crate) async fn load_delivery<A: KvAttempt>(
    native: &mut A,
    protection: ReadProtection,
    id: &DeliveryRecordId,
    destination: Option<DestinationId>,
) -> StorageResult<Option<(StateRow, PayloadRow)>> {
    let native = &*native;
    let payload_key = payload_key(id);
    let read_payload = native.get(&payload_key, protection);
    // One wave when the partition is known.
    let (payload, prefix, mut first) = match destination {
        Some(destination) => {
            let prefix = partition_prefix(destination);
            let page = native.scan(delivery_range(prefix.clone(), &prefix)?, protection);
            let (payload, page) = futures::try_join!(read_payload, page)?;
            (payload, prefix, Some(page))
        }
        None => {
            let payload = read_payload.await?;
            let prefix = match PayloadRow::decode(payload.as_deref(), id) {
                PayloadRow::Decoded(payload) => partition_prefix(payload.destination.id()),
                PayloadRow::Undecodable | PayloadRow::Missing => {
                    PUBSUB_DELIVERY_STATE_PREFIX.to_vec()
                }
            };
            (payload, prefix, None)
        }
    };
    let mut begin = prefix.clone();
    loop {
        let page = match first.take() {
            Some(page) => page,
            None => {
                native
                    .scan(delivery_range(begin, &prefix)?, protection)
                    .await?
            }
        };
        for entry in &page.entries {
            let locator = decode_locator(&entry.key)?;
            if &locator.id == id {
                return Ok(Some(decode_rows(locator, &entry.value, payload.as_deref())));
            }
        }
        let Some(last) = page.entries.last().filter(|_| page.more) else {
            return Ok(None);
        };
        begin = [last.key.as_slice(), &[0]].concat();
    }
}

fn delivery_range(begin: Vec<u8>, prefix: &[u8]) -> StorageResult<KvRange> {
    let end = upper_bound(prefix)?;
    Ok(KvRange::forward(begin, end, CLAIM_WINDOW, CATALOG_BYTES))
}

fn decode_rows(
    locator: DeliveryLocator,
    state: &[u8],
    payload: Option<&[u8]>,
) -> (StateRow, PayloadRow) {
    let payload = PayloadRow::decode(payload, &locator.id);
    let state = DeliveryState::decode_value(&locator, state)
        .map_or(StateRow::Undecodable(locator), StateRow::Decoded);
    (state, payload)
}

fn move_state(from: &DeliveryLocator, next: &DeliveryState) -> StorageResult<[KvMutation; 2]> {
    Ok([
        KvMutation::Delete {
            key: state_key(from),
        },
        KvMutation::Put {
            key: state_key(&next.locator()),
            value: next.encode_value()?,
        },
    ])
}

fn partition_range(destination: DestinationId, limit: NonZeroU32) -> StorageResult<KvRange> {
    let begin = partition_prefix(destination);
    let end = upper_bound(&begin)?;
    Ok(KvRange::forward(begin, end, limit, CATALOG_BYTES))
}

fn partition_prefix(destination: DestinationId) -> Vec<u8> {
    [PUBSUB_DELIVERY_STATE_PREFIX, destination.as_bytes()].concat()
}

pub(crate) fn state_key(locator: &DeliveryLocator) -> Vec<u8> {
    let ordered = (locator.due_at.timestamp_millis() as u64) ^ (1_u64 << 63);
    [
        partition_prefix(locator.destination).as_slice(),
        &ordered.to_be_bytes(),
        locator.id.0.as_bytes(),
    ]
    .concat()
}

pub(crate) fn payload_key(id: &DeliveryRecordId) -> Vec<u8> {
    [PUBSUB_DELIVERY_PAYLOAD_PREFIX, id.0.as_bytes()].concat()
}

fn decode_locator(key: &[u8]) -> StorageResult<DeliveryLocator> {
    let invalid = || StorageError::internal("KV delivery state key is invalid");
    let suffix = key
        .strip_prefix(PUBSUB_DELIVERY_STATE_PREFIX)
        .ok_or_else(invalid)?;
    let destination: [u8; 16] = suffix
        .get(..16)
        .and_then(|id| id.try_into().ok())
        .ok_or_else(invalid)?;
    let due: [u8; 8] = suffix
        .get(16..24)
        .and_then(|due| due.try_into().ok())
        .ok_or_else(invalid)?;
    let id = std::str::from_utf8(suffix.get(24..).ok_or_else(invalid)?).map_err(|_| invalid())?;
    Ok(DeliveryLocator {
        destination: DestinationId::from_bytes(destination),
        due_at: TimestampMillis::from_timestamp((u64::from_be_bytes(due) ^ (1_u64 << 63)) as i64),
        id: DeliveryRecordId(id.to_owned()),
    })
}

fn upper_bound(prefix: &[u8]) -> StorageResult<Vec<u8>> {
    prefix_upper_bound(prefix).ok_or_else(|| StorageError::internal("KV delivery bound is invalid"))
}

pub(crate) async fn load_http_delivery_rows<A: KvAttempt>(
    native: &mut A,
    arns: &[pubsub_provider::SubscriptionArn],
) -> StorageResult<storage_types::Exact<Option<pubsub_provider::HttpDeliveryWindow>>> {
    let keys = arns
        .iter()
        .map(crate::pubsub_schedule_key_layout::http_delivery_window_key)
        .collect();
    native
        .get_batch_exact(keys, ReadProtection::Conflict)
        .await?
        .try_map(|bytes| {
            bytes
                .as_deref()
                .map(storage_types::storage_serde::from_bytes)
                .transpose()
        })
}

pub(crate) async fn read_http_delivery_window_page<A: KvAttempt>(
    native: &mut A,
    after: Option<&pubsub_provider::SubscriptionArn>,
    limit: NonZeroU32,
) -> StorageResult<pubsub_provider::HttpDeliveryWindowPage> {
    let prefix = crate::pubsub_schedule_key_layout::HTTP_DELIVERY_WINDOW_PREFIX;
    let mut begin = after
        .map(crate::pubsub_schedule_key_layout::http_delivery_window_key)
        .unwrap_or_else(|| prefix.to_vec());
    if after.is_some() {
        begin.push(0);
    }
    let page = crate::range::scan_catalog_page(
        native,
        begin,
        upper_bound(prefix)?,
        limit.saturating_add(1),
    )
    .await?;
    let more = page.more || page.entries.len() > limit.get() as usize;
    let rows = page
        .entries
        .into_iter()
        .take(limit.get() as usize)
        .map(|entry| {
            let suffix = entry
                .key
                .strip_prefix(prefix)
                .ok_or_else(|| StorageError::internal("KV HTTP window prefix differs"))?;
            let arn = std::str::from_utf8(suffix)
                .map_err(|_| StorageError::internal("KV HTTP window ARN is not UTF-8"))?;
            let arn = pubsub_provider::SubscriptionArn::new(arn.to_owned())
                .map_err(|_| StorageError::internal("KV HTTP window ARN is invalid"))?;
            Ok((arn, storage_types::storage_serde::from_bytes(&entry.value)?))
        })
        .collect::<StorageResult<_>>()?;
    Ok(pubsub_provider::HttpDeliveryWindowPage { rows, more })
}

pub(crate) async fn delete_http_delivery_windows<A: KvAttempt>(
    native: &mut A,
    rows: Vec<(
        pubsub_provider::SubscriptionArn,
        pubsub_provider::HttpDeliveryWindow,
    )>,
) -> StorageResult<()> {
    native.stage(
        rows.into_iter()
            .map(|(arn, _)| KvMutation::DeleteUnchunked {
                key: crate::pubsub_schedule_key_layout::http_delivery_window_key(&arn),
            })
            .collect(),
    )
}
