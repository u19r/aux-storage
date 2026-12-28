use sha2::{Digest, Sha256};

use crate::{constants::FIRST_CALLBACK_SIGNAL, wire::ProtocolFault};

#[derive(Clone, PartialEq, Eq)]
pub struct Scope(String);
impl Scope {
    pub fn try_new(value: String) -> Result<Self, ProtocolFault> {
        if value.is_empty() {
            return Err(ProtocolFault::InvalidId);
        }
        Ok(Self(value))
    }
    pub fn into_string(self) -> String {
        self.0
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Shard(pub u8);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RoutingKey(pub u64);
impl RoutingKey {
    pub fn shard(self) -> Shard {
        Shard((self.0 >> 56) as u8)
    }
    pub fn of_key(scope: Option<&Scope>, key: &[u8]) -> Self {
        let key = scope.map_or(key, |scope| scope.as_str().as_bytes());
        let mut input = smallvec::SmallVec::<[u8; 64]>::with_capacity(key.len() + 1);
        input.extend_from_slice(key);
        input.push(255);
        Self(xxhash_rust::xxh3::xxh3_64(&input))
    }
    pub fn in_shard(shard: Shard, random: u64) -> Self {
        Self((random & 0x00ff_ffff_ffff_ffff) | (u64::from(shard.0) << 56))
    }
    fn service(service: &str, key: &str) -> Self {
        let bucket = Self::of_key(None, key.as_bytes()).0 % 512;
        let suffix = b"\xffunscoped/service\xff";
        let mut input =
            smallvec::SmallVec::<[u8; 64]>::with_capacity(service.len() + suffix.len() + 8);
        input.extend_from_slice(service.as_bytes());
        input.extend_from_slice(suffix);
        input.extend_from_slice(&bucket.to_le_bytes());
        Self(xxhash_rust::xxh3::xxh3_64(&input))
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExecutionId {
    pub routing: RoutingKey,
    pub uuid: [u8; 16],
}
pub enum IdOrigin<'a> {
    WorkflowRun {
        scope: Option<&'a Scope>,
        service: &'a str,
        key: &'a str,
    },
    Idempotent {
        scope: Option<&'a Scope>,
        service: &'a str,
        key: Option<&'a str>,
        handler: &'a str,
        idempotency_key: &'a str,
    },
    Command {
        caller: ExecutionId,
        generation: u64,
        command_index: u32,
    },
    Versionstamped,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingId {
    Known(ExecutionId),
    Versionstamped(RoutingKey),
}
impl ExecutionId {
    pub fn to_bytes(self) -> [u8; 24] {
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&self.routing.0.to_be_bytes());
        bytes[8..].copy_from_slice(&self.uuid);
        bytes
    }
    pub fn from_bytes(bytes: [u8; 24]) -> Self {
        let mut routing = [0; 8];
        routing.copy_from_slice(&bytes[..8]);
        let mut uuid = [0; 16];
        uuid.copy_from_slice(&bytes[8..]);
        Self {
            routing: RoutingKey(u64::from_be_bytes(routing)),
            uuid,
        }
    }
    pub fn versionstamped(routing: RoutingKey, stamp: [u8; 10], ordinal: u16) -> Self {
        let mut uuid = [0; 16];
        uuid[..10].copy_from_slice(&stamp);
        uuid[10..12].copy_from_slice(&ordinal.to_be_bytes());
        Self { routing, uuid }
    }
    pub fn derive(origin: IdOrigin<'_>, placement: RoutingKey) -> PendingId {
        let mut hash = Sha256::new();
        let routing = match origin {
            IdOrigin::Versionstamped => return PendingId::Versionstamped(placement),
            IdOrigin::Command {
                caller,
                generation,
                command_index,
            } => {
                hash.update(b"cc");
                hash.update(caller.to_bytes());
                hash.update(generation.to_be_bytes());
                hash.update(command_index.to_be_bytes());
                placement
            }
            IdOrigin::WorkflowRun {
                scope,
                service,
                key,
            } => {
                hash.update(b"wf");
                for part in scope.map(Scope::as_str).into_iter().chain([service, key]) {
                    hash.update(b",");
                    hash.update(part.as_bytes());
                }
                RoutingKey::of_key(scope, key.as_bytes())
            }
            IdOrigin::Idempotent {
                scope,
                service,
                key,
                handler,
                idempotency_key,
            } => {
                hash.update(b"ik");
                for part in scope
                    .map(Scope::as_str)
                    .into_iter()
                    .chain([service])
                    .chain(key)
                    .chain([handler, idempotency_key])
                {
                    hash.update(b",");
                    hash.update(part.as_bytes());
                }
                match (scope, key) {
                    (Some(scope), _) => RoutingKey::of_key(Some(scope), b""),
                    (_, Some(key)) => RoutingKey::of_key(None, key.as_bytes()),
                    _ => RoutingKey::service(service, idempotency_key),
                }
            }
        };
        let mut uuid = [0; 16];
        uuid.copy_from_slice(&hash.finalize()[..16]);
        PendingId::Known(Self { routing, uuid })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignalIndex(pub(crate) u32);
impl SignalIndex {
    pub fn try_new(value: u32) -> Result<Self, ProtocolFault> {
        if value != 1 && value < FIRST_CALLBACK_SIGNAL {
            return Err(ProtocolFault::InvalidId);
        }
        Ok(Self(value))
    }
    pub fn get(self) -> u32 {
        self.0
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CallbackId {
    pub(crate) execution: ExecutionId,
    pub(crate) signal: SignalIndex,
}
impl CallbackId {
    pub fn try_new(execution: ExecutionId, signal: SignalIndex) -> Result<Self, ProtocolFault> {
        if signal.0 < FIRST_CALLBACK_SIGNAL {
            return Err(ProtocolFault::InvalidId);
        }
        Ok(Self { execution, signal })
    }
    pub fn execution(self) -> ExecutionId {
        self.execution
    }
    pub fn signal(self) -> SignalIndex {
        self.signal
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EndpointId(pub [u8; 16]);
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct NodeIncarnation(pub [u8; 10]);
