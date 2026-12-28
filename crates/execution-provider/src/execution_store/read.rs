use std::sync::Arc;

use storage_types::{NativeCommit, ReadProtection::Snapshot, ReadVersionPolicy};

use super::{ExecutionStore, decision_attempt::point};
use crate::{
    codec::Record,
    constants::OWNER_READ,
    errors::ExecutionError,
    execution_address::ExecutionAddress,
    execution_port::{
        ExecutionAttempt, ExecutionPart, ExecutionPort, ExecutionRead, WaveObservation,
    },
    execution_record::{ExecutionPhase, ExecutionRecord},
    wire::{Failure, Frame},
};

pub struct CompletedResult {
    pub result: Result<bytes::Bytes, Failure>,
    pub content_type: Option<String>,
    pub idempotency_expires: Option<storage_types::TimestampMillis>,
}

impl CompletedResult {
    pub(crate) fn new(record: &ExecutionRecord, result: Result<bytes::Bytes, Failure>) -> Self {
        let content_type = record.content_type.clone().filter(|_| {
            record.set_content_type_if_empty || result.as_ref().is_ok_and(|body| !body.is_empty())
        });
        let idempotency_expires = record
            .retain_until
            .filter(|_| record.target.idempotency_key.is_some());
        Self {
            result,
            content_type,
            idempotency_expires,
        }
    }
}

pub struct InboundProbe {
    pub version: Option<storage_types::ReadVersion>,
    pub ready: Vec<ExecutionAddress>,
}

pub enum OutputState {
    Pending,
    Completed(CompletedResult),
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub(super) async fn read_at(
        &self,
        version: ReadVersionPolicy,
        wave: Vec<ExecutionRead>,
    ) -> Result<(WaveObservation, NativeCommit), ExecutionError> {
        let plan = OWNER_READ.with_first_read_version(version);
        Ok(self
            .port
            .run_committed(plan, Arc::new(wave), |attempt, wave, _| {
                Box::pin(async move { attempt.load_wave(wave).await })
            })
            .await?)
    }

    pub async fn probe_inbound(
        &self,
        addresses: &[ExecutionAddress],
    ) -> Result<InboundProbe, ExecutionError> {
        let mut probe = InboundProbe {
            version: None,
            ready: Vec::new(),
        };
        for chunk in addresses.chunks(crate::constants::MAX_WAVE_REQUESTS) {
            let wave = chunk
                .iter()
                .map(|address| ExecutionRead::InboundHead(address.namespace, address.id))
                .collect();
            let policy = probe
                .version
                .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned);
            let (rows, commit) = self.read_at(policy, wave).await?;
            probe.version = commit.read_version.or(probe.version);
            if rows.0.len() != chunk.len() {
                return Err(ExecutionError::JournalMismatch);
            }
            for (address, rows) in chunk.iter().zip(rows.0) {
                if !rows.is_empty() {
                    probe.ready.push(*address);
                }
            }
        }
        Ok(probe)
    }

    pub async fn find_record(
        &self,
        address: ExecutionAddress,
    ) -> Result<ExecutionRecord, ExecutionError> {
        let (observed, _) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                vec![ExecutionRead::Record(
                    address.key(ExecutionPart::Record),
                    Snapshot,
                )],
            )
            .await?;
        let [row] = observed.groups()?;
        Ok(ExecutionRecord::decode(
            &point(row)?.ok_or(ExecutionError::NotFound)?,
        )?)
    }

    pub async fn find_output(
        &self,
        address: ExecutionAddress,
    ) -> Result<OutputState, ExecutionError> {
        let (observed, _) = self
            .read_at(
                ReadVersionPolicy::Fresh,
                vec![
                    ExecutionRead::Record(address.key(ExecutionPart::Record), Snapshot),
                    ExecutionRead::Record(address.key(ExecutionPart::Output), Snapshot),
                ],
            )
            .await?;
        let [record, output] = observed.groups()?;
        let record = ExecutionRecord::decode(&point(record)?.ok_or(ExecutionError::NotFound)?)?;
        if record.phase != ExecutionPhase::Completed {
            return Ok(OutputState::Pending);
        }
        let frame = Frame::from_bytes(point(output)?.ok_or(ExecutionError::JournalMismatch)?)?;
        let result = super::subscribers::output(&frame, record.output_version())?;
        Ok(OutputState::Completed(CompletedResult::new(
            &record, result,
        )))
    }
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn load_owned(
        &self,
        takeover: super::Takeover,
    ) -> Result<super::OwnedExecution, ExecutionError> {
        use crate::limiter::InitialState;
        let super::Takeover {
            fence,
            record,
            mut journal,
            inbound,
            ..
        } = takeover;
        let address = fence.address();
        let mut policy = fence
            .version
            .map_or(ReadVersionPolicy::Fresh, ReadVersionPolicy::Pinned);
        let mut inbound = inbound;
        let mut state = None;
        let mut first = true;
        while first || journal.len() < record.entries as usize {
            let from = journal.len() as u32;
            let mut wave = Vec::new();
            if from < record.entries {
                wave.push(ExecutionRead::JournalPage {
                    namespace: address.namespace,
                    id: address.id,
                    from,
                    limit: crate::constants::CLAIM_JOURNAL_ENTRIES.min(record.entries - from),
                });
            }
            if first && inbound.is_none() {
                wave.push(ExecutionRead::Inbound(
                    address.namespace,
                    address.id,
                    Snapshot,
                ));
            }
            if first && record.target.access.eager() {
                wave.push(ExecutionRead::ObjectState(
                    record
                        .target
                        .object(address.namespace)
                        .ok_or(ExecutionError::JournalMismatch)?,
                ));
            }
            let payload_reads = wave.len();
            wave.push(ExecutionRead::Record(
                address.key(ExecutionPart::Record),
                Snapshot,
            ));
            let plan = OWNER_READ.with_first_read_version(policy);
            let ((rows, validates_owner), commit) = self.port.run_committed(
                plan,
                Arc::new(wave),
                move |attempt, wave, _| {
                    Box::pin(async move {
                        let actual_version = attempt.native_read_version().await?;
                        let validates_owner = !matches!(policy,
                            ReadVersionPolicy::Pinned(expected) if actual_version == Some(expected));
                        let wave = if validates_owner { &wave[..] } else { &wave[..payload_reads] };
                        let rows = if wave.is_empty() {
                            WaveObservation(Vec::new())
                        } else {
                            attempt.load_wave(wave).await?
                        };
                        Ok((rows, validates_owner))
                    })
                },
            ).await?;
            let mut rows = rows;
            if validates_owner {
                let owner = rows.0.pop().ok_or(ExecutionError::JournalMismatch)?;
                let owner = point(owner)?
                    .map(|row| ExecutionRecord::decode(&row))
                    .transpose()?;
                if !owner.is_some_and(|owner| {
                    owner.random_seed == fence.generation
                        && owner.epoch == fence.marker.marker.epoch
                        && owner.phase == ExecutionPhase::Running(fence.node)
                }) {
                    return Err(ExecutionError::Fenced);
                }
            }
            if let Some(version) = commit.read_version {
                policy = ReadVersionPolicy::Pinned(version);
            }
            let mut groups = rows.0.into_iter();
            if from < record.entries {
                let entries = groups.next().ok_or(ExecutionError::JournalMismatch)?;
                if entries.is_empty() {
                    return Err(ExecutionError::JournalMismatch);
                }
                for entry in entries {
                    journal.push(Frame::from_bytes(entry)?);
                }
            }
            if first && inbound.is_none() {
                inbound = Some(groups.next().ok_or(ExecutionError::JournalMismatch)?);
            }
            if first && record.target.access.eager() {
                state = Some(InitialState::from_rows(
                    groups.next().ok_or(ExecutionError::JournalMismatch)?,
                )?);
            }
            first = false;
        }
        if journal.len() != record.entries as usize {
            return Err(ExecutionError::JournalMismatch);
        }
        let rows = inbound.unwrap_or_default();
        let mut decoded_inbound = Vec::with_capacity(rows.len() / 2);
        let (pairs, remainder) = rows.as_chunks::<2>();
        for pair in pairs {
            let stamp = pair[0]
                .as_ref()
                .try_into()
                .map_err(|_| ExecutionError::JournalMismatch)?;
            decoded_inbound.push((stamp, Frame::from_bytes(pair[1].clone())?));
        }
        if !remainder.is_empty() {
            return Err(ExecutionError::JournalMismatch);
        }
        let state = state.unwrap_or(InitialState {
            values: vec![],
            partial: record.target.key.is_some(),
        });
        Ok(super::OwnedExecution {
            fence,
            record,
            journal,
            inbound: decoded_inbound,
            state,
        })
    }
}
