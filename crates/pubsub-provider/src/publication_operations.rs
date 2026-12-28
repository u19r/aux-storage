//! Create deliveries and consume their subscription chunks in one attempt.

use std::sync::{Arc, Mutex};

use queue_provider::{MessageId, QueueAttempt, QueueOperation};
use storage_types::{AttemptKind, ClaimSlot, StorageError, StorageResult, TimestampMillis};

use crate::{
    DueRow, EncodedDelivery, LocalQueueRenderer, MaterializeReport, PublishChunkClaimRequest,
    PublishDueRequest, PubsubAttempt, PubsubError, PubsubPort, PubsubResult, UndecodableRow,
    constants::{CHUNK_ITEMS, PUBLISH_DUE_PROBE, PUBSUB_CLAIM_WINDOW},
    publication_transition::read_audience_pages,
};

pub(crate) async fn materialize<P: PubsubPort>(
    port: &P,
    request: PublishChunkClaimRequest,
    local: Option<Arc<dyn LocalQueueRenderer>>,
) -> PubsubResult<MaterializeReport> {
    // Every pass selects the same intents, so a smaller pass repeats the
    // work of the one that did not fit.
    let rotation = storage_types::ambient::random_u64() as u32;
    let input_of = |max_bytes| {
        Arc::new(ChunkInput {
            request: request.clone(),
            local: local.clone(),
            rotation,
            max_bytes,
            single: Mutex::new(None),
        })
    };
    let mut input = input_of(PUBLISH_CHUNK_BYTES);
    let result = loop {
        let result = port
            .run(CHUNK_ITEMS, Arc::clone(&input), |attempt, input, _| {
                Box::pin(write_deliveries(attempt, input))
            })
            .await;
        if !matches!(&result, Err(error) if error.attempt_kind() == Some(AttemptKind::Capacity)) {
            break result;
        }
        if input.max_bytes == 0 {
            let single = input
                .single
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            let Some(row) = single else {
                break result;
            };
            // One record of this intent does not fit in a transaction. It
            // must not stop the intents after it.
            port.run(
                CHUNK_ITEMS,
                Arc::new((row, request.now)),
                |attempt, input, _| Box::pin(set_intent_aside(attempt, &input.0, input.1)),
            )
            .await?;
            return Ok(MaterializeReport {
                more: true,
                ..MaterializeReport::default()
            });
        }
        input = input_of(if input.max_bytes == PUBLISH_CHUNK_BYTES {
            PUBLISH_CHUNK_BYTES / 4
        } else {
            0
        });
    };
    match result {
        Ok((report, filtered)) => {
            if filtered != 0 {
                storage_common::telemetry::record_provider_count(
                    "pubsub",
                    "delivery_filtered_out",
                    filtered,
                );
            }
            let sent = report.records - report.written.len();
            if sent > 0 {
                storage_common::telemetry::record_provider_count(
                    "pubsub",
                    "delivery_delivered",
                    sent,
                );
            }
            Ok(report)
        }
        Err(error) if error.attempt_kind() == Some(AttemptKind::Conflict) => {
            Ok(MaterializeReport::default())
        }
        Err(error) => Err(error.into()),
    }
}

/// The bytes of delivery payloads that one chunk attempt writes. It leaves
/// room for keys, schedules and conflict ranges below the FoundationDB
/// transaction limit.
const PUBLISH_CHUNK_BYTES: usize = 4 * 1024 * 1024;

struct ChunkInput {
    request: PublishChunkClaimRequest,
    local: Option<Arc<dyn LocalQueueRenderer>>,
    rotation: u32,
    /// A chunk ends before the record that goes over this. Zero: one record.
    max_bytes: usize,
    /// The intent that a one-record attempt tried to write.
    single: Mutex<Option<UndecodableRow>>,
}

async fn write_deliveries<A: PubsubAttempt + QueueAttempt>(
    attempt: &mut A,
    input: &ChunkInput,
) -> StorageResult<(MaterializeReport, usize)> {
    let request = &input.request;
    let local = input.local.as_deref();
    let limit = request.limit.get();
    let due = PublishDueRequest {
        now: request.now,
        limit,
        window: PUBSUB_CLAIM_WINDOW,
        slot: ClaimSlot {
            limit,
            rotation: input.rotation,
        },
    };
    let crate::PublishPage { rows, mut more } = attempt.read_due_publish_chunks(&due).await?;
    if rows.len() > limit.get() as usize {
        return Err(StorageError::internal(
            "publication page exceeded its limit",
        ));
    }
    let pages = read_audience_pages(attempt, &rows).await?;
    let mut progress = Vec::with_capacity(rows.len());
    let mut filtered = 0;
    let mut deliveries = Vec::new();
    let mut rendered = Vec::new();
    let mut queue_name = None;
    let mut rendered_bytes = 0;
    let mut bytes = 0;
    for row in rows {
        let candidate = match row {
            DueRow::Decoded(candidate) => candidate,
            DueRow::Undecodable(row) => {
                set_intent_aside(attempt, &row, request.now).await?;
                continue;
            }
        };
        let Some(mut prepared) = candidate.prepare(&pages) else {
            let row = UndecodableRow {
                key: candidate.intent.acceptance.message_id.to_string(),
                due_at: candidate.due_at,
                reason: "publication or accepted subscription page is invalid",
                is_decodable: true,
            };
            set_intent_aside(attempt, &row, request.now).await?;
            continue;
        };
        let start = deliveries.len();
        if input.max_bytes == 0 && deliveries.is_empty() {
            *input
                .single
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(UndecodableRow {
                key: candidate.intent.acceptance.message_id.to_string(),
                due_at: candidate.due_at,
                reason: "one delivery of the publication exceeds a transaction",
                is_decodable: true,
            });
        }
        let mut is_full = false;
        for record in std::mem::take(&mut prepared.records) {
            if rendered.len() == deliveries.len()
                && rendered.len() < crate::LOCAL_BATCH_MAX_RECORDS
                && let Some((queue, item)) = local.and_then(|renderer| renderer.render(&record.0))
                && queue_name.get_or_insert_with(|| queue.queue_name().to_owned())
                    == queue.queue_name()
            {
                rendered_bytes +=
                    queue_provider::message_payload_bytes(&item.body, item.attributes.as_ref());
                if rendered_bytes <= crate::LOCAL_BATCH_MAX_BODY_BYTES {
                    rendered.push(item);
                }
            }
            let delivery = EncodedDelivery::try_from(record)?;
            bytes += delivery.payload.len();
            if bytes > input.max_bytes && !deliveries.is_empty() {
                is_full = true;
                break;
            }
            deliveries.push(delivery);
        }
        if is_full {
            more = true;
            // The first publication keeps what fits, so it always advances.
            // A later one waits for the next claim as a whole.
            if !progress.is_empty() {
                deliveries.truncate(start);
                rendered.truncate(start);
                break;
            }
            prepared.end_after(deliveries.len())?;
            rendered.truncate(deliveries.len());
        }
        filtered += prepared.filtered;
        progress.push(prepared.position);
        if is_full {
            break;
        }
    }
    let records = deliveries.len();
    let mut sent_to_queue = None;
    if rendered.len() == records
        && let Some(name) = queue_name
        && let Some(queue) = QueueOperation::load_for_messages(attempt, &name).await?
    {
        let messages = rendered
            .into_iter()
            .map(|message| (MessageId::random(), message));
        let (url, inserted) =
            crate::delivery_settlement::insert_notifications(queue, messages, request.now).await?;
        let mut inserted = inserted.into_iter();
        deliveries.retain(|_| !inserted.next().unwrap_or(false));
        if deliveries.len() < records {
            sent_to_queue = Some(url);
        }
    }
    let report = MaterializeReport {
        chunks: progress.len(),
        records,
        sent_to_queue,
        more: more || progress.iter().any(|chunk| chunk.next.is_some()),
        written: deliveries
            .iter()
            .map(|row| (row.state.destination.clone(), row.state.due_at))
            .collect(),
    };
    if !deliveries.is_empty() {
        attempt.store_new_deliveries(deliveries).await?;
    }
    if !progress.is_empty() {
        attempt.finish_publish_chunks(progress).await?;
    }
    Ok((report, filtered))
}

pub(crate) async fn next_publish_due<P: PubsubPort>(
    port: &P,
) -> PubsubResult<Option<TimestampMillis>> {
    port.run(PUBLISH_DUE_PROBE, Arc::new(()), |attempt, _, _| {
        Box::pin(async move { attempt.read_next_publish_due().await })
    })
    .await
    .map_err(PubsubError::from)
}

/// An undecodable intent at the head of the due index would stop every
/// chunk claim on every node (review D4). Count it and move its due entry one
/// hour ahead in the caller's attempt.
async fn set_intent_aside<A: PubsubAttempt>(
    attempt: &mut A,
    row: &UndecodableRow,
    now: TimestampMillis,
) -> StorageResult<()> {
    let until = crate::after(now.max(row.due_at), crate::constants::POISON_DEFERRAL);
    attempt.move_publish_due(row, until).await?;
    metrics::counter!("pubsub.publish.poison").increment(1);
    tracing::error!(
        reason = row.reason,
        "pubsub due row cannot be decoded; moved one hour ahead"
    );
    Ok(())
}
