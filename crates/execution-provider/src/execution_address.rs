use crate::{
    execution_id::{ExecutionId, PendingId},
    execution_port::{ExecutionKey, ExecutionPart},
    namespace::NamespaceId,
};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExecutionAddress {
    pub namespace: NamespaceId,
    pub id: ExecutionId,
}

impl ExecutionAddress {
    fn wake_hash(self) -> u64 {
        let mut bytes = [0; 28];
        bytes[..4].copy_from_slice(&self.namespace.0.to_be_bytes());
        bytes[4..].copy_from_slice(&self.id.to_bytes());
        xxhash_rust::xxh3::xxh3_64(&bytes)
    }

    pub fn wake_slot(self) -> storage_common::wake::WakeSlot {
        storage_common::wake::WakeSlot::execution_owner(self.wake_hash())
    }

    pub fn output_slot(self) -> storage_common::wake::WakeSlot {
        storage_common::wake::WakeSlot::execution_output(self.wake_hash())
    }

    pub fn key(self, part: ExecutionPart) -> ExecutionKey {
        ExecutionKey::Invocation(self.namespace, PendingId::Known(self.id), part)
    }
}
