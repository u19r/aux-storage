//! One controller runs independent writers, then opens a fresh reader. The
//! record itself identifies its call even if the commit reply was lost.

use std::rc::Rc;

use futures::future::try_join_all;
use storage_types::{StreamItemId, StreamName, UserStreamName};
use stream_provider::{
    CursorName, CursorPosition, StreamAddress, StreamDataType, StreamError, StreamItem,
    StreamOperations, StreamPartitioningMode, StreamResult,
};

use crate::{
    common::{
        consume_noop_options, metric_val_u64, option_or_default, simulation_store,
        storage_error_detail,
    },
    constants::{OPTION_NODE_COUNT, OPTION_OPERATION_COUNT, WORKLOAD_USER_STREAM},
    imports::*,
    simulation_clock::{SimulationClock, drive_operation},
};

const PREFIX: &[u8] = b"aux-storage/fdb-chaos/user-stream/";

pub(crate) struct UserStreamWorkload {
    context: Rc<WorkloadContext>,
    writers: u8,
    operations: u8,
    audited: u64,
    unknown: u64,
}

impl UserStreamWorkload {
    pub(crate) fn new(context: WorkloadContext) -> Self {
        let writers = option_or_default(&context, OPTION_NODE_COUNT, 5);
        let operations = option_or_default(&context, OPTION_OPERATION_COUNT, 6);
        consume_noop_options(&context);
        Self {
            context: Rc::new(context),
            writers,
            operations,
            audited: 0,
            unknown: 0,
        }
    }

    async fn exercise(
        &mut self,
        db: &SimDatabase,
        clock: &Arc<SimulationClock>,
    ) -> StreamResult<()> {
        let open = || async {
            simulation_store(db, PREFIX, Some(clock))
                .await
                .map_err(StreamError::internal)
        };
        let owner = open().await?;
        let name = UserStreamName::new("shared");
        let cursor = CursorName::new("reader");
        for mode in [
            StreamPartitioningMode::Single,
            StreamPartitioningMode::KeyOrdered,
        ] {
            let id = owner.create_stream(name.clone(), None, mode).await?;
            let address = StreamAddress::User(name.clone());
            if !read(|| owner.read_forward(address.clone(), None, 1))
                .await?
                .items
                .is_empty()
                || read(|| owner.get_cursor(address.clone(), cursor.clone()))
                    .await?
                    .is_some()
            {
                return Err(StreamError::internal(
                    "recreated stream inherited records or a cursor",
                ));
            }
            owner
                .create_cursor(address.clone(), cursor.clone(), CursorPosition::Head)
                .await?;
            let operations = self.operations;
            let calls = try_join_all((0..self.writers).map(|writer| {
                let name = name.clone();
                async move {
                    let node = open().await?;
                    let key = format!("key-{writer}");
                    let partition =
                        (mode == StreamPartitioningMode::KeyOrdered).then_some(key.as_str());
                    let mut replies = Vec::new();
                    for sequence in 0..operations {
                        let reply = node
                            .append_item(name.clone(), payload(writer, sequence), partition)
                            .await;
                        replies.push(match reply.map_err(StreamError::into_storage_error) {
                            Ok(id) => Some(id),
                            Err(error) if error.is_commit_unknown() => None,
                            Err(error) => return Err(StreamError::from_storage_error(error)),
                        });
                    }
                    Ok(replies)
                }
            }))
            .await?;
            self.unknown += calls
                .iter()
                .flatten()
                .filter(|reply| reply.is_none())
                .count() as u64;
            let reader = open().await?;
            let rows = read_all(&reader, &id, false).await?;
            verify_appends(&calls, &rows, &id)?;
            let mut backwards = read_all(&reader, &id, true).await?;
            backwards.reverse();
            if !same_rows(&rows, &backwards) {
                return Err(StreamError::internal("reverse stream read changed records"));
            }
            for expected in rows.chunks(3) {
                let page = owner
                    .read_from_cursor(address.clone(), cursor.clone(), 3)
                    .await?;
                let stored = read(|| reader.get_cursor(id.clone().into(), cursor.clone())).await?;
                if !same_rows(expected, &page.items)
                    || expected.last().map(|row| row.id) != Some(page.cursor_position)
                    || stored.map(|cursor| cursor.position) != Some(page.cursor_position)
                {
                    return Err(StreamError::internal(
                        "cursor lost its position or returned the wrong page",
                    ));
                }
            }
            if !reader
                .read_from_cursor(address, cursor.clone(), 1)
                .await?
                .items
                .is_empty()
            {
                return Err(StreamError::internal(
                    "drained cursor returned an extra record",
                ));
            }
            owner.delete_stream(name.clone()).await?;
            if read(|| reader.get_stream(name.clone())).await?.is_some() {
                return Err(StreamError::internal(
                    "deleted stream remained visible on another client",
                ));
            }
            self.audited += rows.len() as u64;
        }
        Ok(())
    }
}

pub(crate) fn payload(writer: u8, sequence: u8) -> Vec<u8> {
    let mut bytes = vec![writer, sequence];
    bytes.resize(
        [64, 1_024, 130 * 1_024][usize::from(sequence % 3)],
        writer ^ sequence,
    );
    bytes
}

pub(crate) fn verify_appends(
    calls: &[Vec<Option<StreamItemId>>],
    rows: &[StreamItem],
    stream: &StreamName,
) -> StreamResult<()> {
    let mut seen = BTreeSet::new();
    let mut last = vec![None; calls.len()];
    let mut acknowledged = 0;
    for row in rows {
        let Some(&[writer, sequence]) = row.data.first_chunk::<2>() else {
            return Err(StreamError::internal("truncated stream record"));
        };
        let node = usize::from(writer);
        let Some(reply) = calls
            .get(node)
            .and_then(|log| log.get(usize::from(sequence)))
        else {
            return Err(StreamError::internal("unissued stream record"));
        };
        if row.stream_name.as_ref() != Some(stream)
            || row.data_type != StreamDataType::Text
            || row.data != payload(writer, sequence)
            || !seen.insert(row.id)
            || last[node].is_some_and(|previous| previous >= sequence)
            || reply.is_some_and(|id| id != row.id)
        {
            return Err(StreamError::internal(
                "stream record changed identity, bytes or append order",
            ));
        }
        last[node] = Some(sequence);
        acknowledged += usize::from(reply.is_some());
    }
    if acknowledged == 0 || acknowledged != calls.iter().flatten().flatten().count() {
        return Err(StreamError::internal(
            "stream audit missing acknowledged appends",
        ));
    }
    Ok(())
}

/// A read-only API call can be refused while FoundationDB is overloaded.
/// Reissue only that page. Reading from a cursor also writes its position
/// and therefore cannot use this helper.
async fn read<T, F: Future<Output = StreamResult<T>>>(
    mut call: impl FnMut() -> F,
) -> StreamResult<T> {
    let mut result = call().await;
    for _ in 1..crate::constants::KV_SMOKE_NATIVE_ATTEMPTS {
        let Err(error) = &result else { break };
        let stream_provider::StreamEnum::StorageError(source) = error.as_ref() else {
            break;
        };
        if !source.class().is_retryable() || source.is_commit_unknown() {
            break;
        }
        result = call().await;
    }
    result
}

async fn read_all(
    store: &impl StreamOperations,
    id: &StreamName,
    reverse: bool,
) -> StreamResult<Vec<StreamItem>> {
    let mut rows = Vec::new();
    let mut after = None;
    loop {
        let page = read(|| {
            let address = StreamAddress::Internal(id.clone());
            if reverse {
                store.read_backward(address, after, 4)
            } else {
                store.read_forward(address, after, 4)
            }
        })
        .await?;
        if page.items.len() > 4
            || page.last_evaluated_key != page.items.last().map(|row| row.id)
            || page.has_more && page.items.is_empty()
        {
            return Err(StreamError::internal("invalid stream page boundary"));
        }
        after = page.last_evaluated_key;
        rows.extend(page.items);
        if !page.has_more {
            return Ok(rows);
        }
    }
}

fn same_rows(left: &[StreamItem], right: &[StreamItem]) -> bool {
    left.len() == right.len()
        && left.iter().zip(right).all(|(a, b)| {
            a.id == b.id
                && a.stream_name == b.stream_name
                && a.data == b.data
                && a.created_at == b.created_at
                && a.data_type == b.data_type
        })
}

impl RustWorkload for UserStreamWorkload {
    async fn setup(&mut self, _db: SimDatabase) {}

    async fn start(&mut self, db: SimDatabase) {
        if self.context.client_id() != 0 {
            return;
        }
        let (clock, requests) = SimulationClock::new();
        drive_operation(Rc::clone(&self.context), requests, async {
            if let Err(error) = self.exercise(&db, &clock).await {
                self.context.trace(
                    Severity::Error,
                    "AuxStorageFdbChaosUserStreamError",
                    details![
                        "Workload" => WORKLOAD_USER_STREAM,
                        "Error" => storage_error_detail(&error.into_storage_error()),
                    ],
                );
            }
        })
        .await;
    }

    async fn check(&mut self, _db: SimDatabase) {
        if self.context.client_id() == 0 && self.audited == 0 {
            self.context.trace(
                Severity::Error,
                "AuxStorageFdbChaosUserStreamEmpty",
                details![
                    "Workload" => WORKLOAD_USER_STREAM,
                ],
            );
        }
    }

    fn get_metrics(&self, mut out: Metrics) {
        out.extend([
            metric_val_u64("aux_storage_user_stream_audited", self.audited),
            metric_val_u64("aux_storage_user_stream_unknown", self.unknown),
        ]);
    }

    fn get_check_timeout(&self) -> f64 {
        60.0
    }
}
