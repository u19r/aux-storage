//! A heartbeat decides only how many shards to scan. Each lease change
//! still checks that shard in a separate transaction.
use std::{convert::Infallible, sync::Arc};

use bytes::Bytes;
use storage_types::{AttemptPlan, AttemptTry, TimestampMillis};

use super::{
    ExecutionStore,
    decision_attempt::{Decision, DecisionPlan, DecisionStep},
};
use crate::{
    constants::{
        MAX_HEARTBEATS, MAX_UNKNOWN_RESOLUTIONS, NODE_EXPIRY_MS, OWNER_WRITE, SHARD_COUNT,
    },
    errors::{CodecError, ExecutionError},
    execution_id::{NodeIncarnation, Shard},
    execution_port::{ExecutionKey, ExecutionPort, ExecutionRead, ExecutionWrite, WaveObservation},
};

pub struct MembershipView {
    pub live_nodes: usize,
    pub held: Vec<Shard>,
    pub available: Vec<Shard>,
}

struct Heartbeat {
    node: Option<NodeIncarnation>,
    now: TimestampMillis,
}

impl<P: ExecutionPort + 'static> ExecutionStore<P> {
    pub async fn register_node(
        &self,
        now: TimestampMillis,
    ) -> Result<NodeIncarnation, ExecutionError> {
        for _ in 0..MAX_UNKNOWN_RESOLUTIONS {
            match self
                .commit_plan(Arc::new(Heartbeat { node: None, now }))
                .await
            {
                Err(ExecutionError::UnknownOutcome) => continue,
                Ok((_, receipt)) => {
                    return receipt
                        .versionstamp
                        .map(NodeIncarnation)
                        .ok_or(ExecutionError::UnknownOutcome);
                }
                Err(error) => return Err(error),
            }
        }
        Err(ExecutionError::UnknownOutcome)
    }

    pub async fn heartbeat(
        &self,
        node: NodeIncarnation,
        now: TimestampMillis,
    ) -> Result<MembershipView, ExecutionError> {
        self.commit_plan(Arc::new(Heartbeat {
            node: Some(node),
            now,
        }))
        .await
        .map(|(view, _)| view)
    }
}

impl DecisionPlan for Heartbeat {
    type Output = MembershipView;
    type Pending = Infallible;
    const ATTEMPT: AttemptPlan = OWNER_WRITE;

    fn reads(&self, _: AttemptTry) -> Vec<ExecutionRead> {
        if self.node.is_some() {
            vec![ExecutionRead::Heartbeats, ExecutionRead::ShardLeases]
        } else {
            vec![ExecutionRead::Heartbeats]
        }
    }

    fn decide(
        &self,
        observed: WaveObservation,
    ) -> Result<DecisionStep<MembershipView, Infallible>, ExecutionError> {
        let mut rows = observed.0.into_iter();
        let now = self.now.timestamp_millis();
        let mut writes = vec![];
        let mut view = MembershipView {
            live_nodes: 1,
            held: vec![],
            available: vec![],
        };
        for row in rows.next().ok_or(CodecError::Invalid)? {
            if row.len() != 18 {
                return Err(CodecError::Invalid.into());
            }
            let peer = NodeIncarnation(row[..10].try_into().map_err(|_| CodecError::Invalid)?);
            if Some(peer) == self.node {
                continue;
            }
            let expiry = i64::from_be_bytes(row[10..].try_into().map_err(|_| CodecError::Invalid)?);
            if expiry <= now {
                writes.push(ExecutionWrite::Delete(ExecutionKey::Heartbeat(Some(peer))));
            } else {
                view.live_nodes += 1;
            }
        }
        if view.live_nodes > MAX_HEARTBEATS {
            return Err(ExecutionError::Capacity);
        }
        let expiry = (self.now + NODE_EXPIRY_MS).timestamp_millis();
        writes.push(ExecutionWrite::Put(
            ExecutionKey::Heartbeat(self.node),
            Bytes::copy_from_slice(&expiry.to_be_bytes()),
        ));
        if let Some(node) = self.node {
            let mut busy = [false; SHARD_COUNT];
            for row in rows.next().ok_or(CodecError::Invalid)? {
                if row.len() != 27 {
                    return Err(CodecError::Invalid.into());
                }
                let expiry =
                    i64::from_be_bytes(row[19..].try_into().map_err(|_| CodecError::Invalid)?);
                if expiry <= now {
                    continue;
                }
                busy[usize::from(row[0])] = true;
                if row[1..11] == node.0 {
                    view.held.push(Shard(row[0]));
                }
            }
            view.available
                .extend((0..=u8::MAX).filter(|i| !busy[usize::from(*i)]).map(Shard));
        }
        Ok(DecisionStep::Done(Decision {
            value: view,
            writes,
        }))
    }
}
