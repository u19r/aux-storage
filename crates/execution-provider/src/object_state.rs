//! A lazy read observes the changes before it in the same flush.
use std::collections::BTreeSet;

use bytes::Bytes;
use storage_types::ReadProtection::Snapshot;

use crate::{
    errors::{CodecError, ExecutionError},
    execution_port::{ExecutionKey, ExecutionRead, ExecutionWrite, ExecutionWrites},
    limiter::ObjectAddress,
    wire::{Frame, StateCommand},
};

pub(crate) enum StateRead {
    Value {
        address: ObjectAddress,
        key: Bytes,
        completion_id: u32,
        ephemeral: bool,
    },
    Keys {
        address: ObjectAddress,
        completion_id: u32,
    },
}

impl StateRead {
    pub fn durable(&self) -> bool {
        !matches!(
            self,
            Self::Value {
                ephemeral: true,
                ..
            }
        )
    }

    pub fn request(&self) -> ExecutionRead {
        match self {
            Self::Value { address, key, .. } => {
                ExecutionRead::Record(ExecutionKey::State(address.clone(), key.clone()), Snapshot)
            }
            Self::Keys { address, .. } => ExecutionRead::StateKeys(address.clone()),
        }
    }

    pub fn complete(
        &self,
        mut rows: Vec<Bytes>,
        writes: &ExecutionWrites,
    ) -> Result<Frame, ExecutionError> {
        use ExecutionWrite::{ClearObjectState, Delete, Put};
        match self {
            Self::Value {
                address,
                key,
                completion_id,
                ephemeral,
            } => {
                if rows.len() > 1 {
                    return Err(CodecError::Invalid.into());
                }
                let mut value = rows.pop();
                for write in writes {
                    match write {
                        Put(ExecutionKey::State(a, k), v) if a == address && k == key => {
                            value = Some(v.clone())
                        }
                        Delete(ExecutionKey::State(a, k)) if a == address && k == key => {
                            value = None
                        }
                        ClearObjectState(a) if a == address => value = None,
                        _ => {}
                    }
                }
                Ok(Frame::state_result(*completion_id, *ephemeral, value)?)
            }
            Self::Keys {
                address,
                completion_id,
            } => {
                let mut keys: BTreeSet<_> = rows.into_iter().collect();
                for write in writes {
                    match write {
                        Put(ExecutionKey::State(a, k), _) if a == address => {
                            keys.insert(k.clone());
                        }
                        Delete(ExecutionKey::State(a, k)) if a == address => {
                            keys.remove(k);
                        }
                        ClearObjectState(a) if a == address => keys.clear(),
                        _ => {}
                    }
                }
                Ok(Frame::state_keys(
                    *completion_id,
                    keys.into_iter().collect(),
                )?)
            }
        }
    }
}

pub(crate) fn stage_state(
    address: ObjectAddress,
    commands: Vec<StateCommand>,
    writes: &mut ExecutionWrites,
) -> Option<StateRead> {
    for command in commands {
        match command {
            StateCommand::Set(k, v) => writes.push(ExecutionWrite::Put(
                ExecutionKey::State(address.clone(), k),
                v,
            )),
            StateCommand::Clear(k) => writes.push(ExecutionWrite::Delete(ExecutionKey::State(
                address.clone(),
                k,
            ))),
            StateCommand::ClearAll => {
                writes.push(ExecutionWrite::ClearObjectState(address.clone()))
            }
            StateCommand::Get {
                key,
                completion_id,
                ephemeral,
            } => {
                return Some(StateRead::Value {
                    address,
                    key,
                    completion_id,
                    ephemeral,
                });
            }
            StateCommand::Keys { completion_id } => {
                return Some(StateRead::Keys {
                    address,
                    completion_id,
                });
            }
            StateCommand::Eager => {}
        }
    }
    None
}
