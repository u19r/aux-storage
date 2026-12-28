use execution_provider::{
    execution_id::PendingId,
    execution_port::{ExecutionKey, ExecutionPart},
    namespace::NamespaceId,
};
use storage_types::{StorageError, StorageResult};

pub(crate) const EXECUTION_ROOT: u8 = 0x19;

// Reverse slot bits to spread global hints across the first namespace's
// invocation shards. Short keys sort before matching IDs. Clearing namespace
// 1 may also wake waiters in other namespaces.
#[cfg(feature = "foundationdb")]
pub(crate) fn wake_key(index: u16) -> Vec<u8> {
    let [high, low] = index.reverse_bits().to_be_bytes();
    vec![EXECUTION_ROOT, 0, 0, 0, 1, b'i', high, low]
}

pub(crate) fn catalog_prefix(namespace: NamespaceId, family: u8) -> Vec<u8> {
    [
        &[EXECUTION_ROOT][..],
        &namespace.0.to_be_bytes(),
        b"c",
        &[family],
    ]
    .concat()
}

pub(crate) fn record_key(key: &ExecutionKey) -> StorageResult<Vec<u8>> {
    let out = match key {
        ExecutionKey::Invocation(namespace, id, part) => {
            let mut out = invocation_prefix(*namespace, *id);
            match part {
                ExecutionPart::Record => out.push(b's'),
                ExecutionPart::WaitingStamp => out.push(b'w'),
                ExecutionPart::Output => out.push(b'o'),
                ExecutionPart::Journal(position) => {
                    out.push(b'j');
                    out.extend_from_slice(&position.to_be_bytes());
                }
            }
            out
        }
        ExecutionKey::Timer {
            namespace,
            id,
            due_ms,
            kind,
            index,
            generation,
        } => {
            let routing = match id {
                PendingId::Known(id) => id.routing,
                PendingId::Versionstamped(routing) => *routing,
            };
            let mut out = vec![EXECUTION_ROOT];
            out.extend_from_slice(&namespace.0.to_be_bytes());
            out.extend_from_slice(&[b't', routing.shard().0]);
            out.extend_from_slice(&due_ms.to_be_bytes());
            out.extend_from_slice(&pending_bytes(*id));
            out.push(*kind);
            out.extend_from_slice(&index.to_be_bytes());
            out.extend_from_slice(&generation.to_be_bytes());
            out
        }
        ExecutionKey::Ready(namespace, shard, stamp) => [
            &[EXECUTION_ROOT][..],
            &namespace.0.to_be_bytes(),
            &[b'r', shard.0],
            &stamp.unwrap_or([255; 12]),
        ]
        .concat(),
        ExecutionKey::Inbound(namespace, id, stamp) => {
            let mut out = invocation_prefix(*namespace, PendingId::Known(*id));
            out.push(b'b');
            out.extend_from_slice(&stamp.unwrap_or([255; 12]));
            out
        }
        ExecutionKey::Subscriber(address, caller, index) => {
            let mut out = subscriber_prefix(address);
            out.extend_from_slice(&caller.to_bytes());
            out.extend_from_slice(&index.to_be_bytes());
            out
        }
        ExecutionKey::Heartbeat(node) => [
            b"\x7fe/h".as_slice(),
            &node.map_or([255; 10], |node| node.0),
            &[0, 0],
        ]
        .concat(),
        ExecutionKey::ShardLease(shard) => [b"\x7fe/l".as_slice(), &[shard.0]].concat(),
        ExecutionKey::WorkHint(namespace, shard) => [
            b"\x7fe/k".as_slice(),
            &[shard.0],
            &namespace.0.to_be_bytes(),
        ]
        .concat(),
        ExecutionKey::State(address, name) => {
            let mut out = object_state_prefix(address)?;
            frame(&mut out, name)?;
            out
        }
        ExecutionKey::PromiseFanoutCount(address) => {
            let mut out = object_prefix(address)?;
            out.push(b'F');
            out
        }
        ExecutionKey::Promise(address, name) => promise_prefix(address, name)?,
        ExecutionKey::PromiseWaiter(address, name, caller, index) => {
            let mut out = promise_waiter_prefix(address, name)?;
            out.extend_from_slice(&caller.to_bytes());
            out.extend_from_slice(&index.to_be_bytes());
            out
        }
        ExecutionKey::Limiter(limit) => {
            let mut out = limit_prefix(limit)?;
            out.push(b'h');
            out
        }
        ExecutionKey::Waiting(limit, stamp) => {
            let mut out = waiting_prefix(limit)?;
            out.extend_from_slice(&stamp.unwrap_or([255; 12]));
            out
        }
        ExecutionKey::NamespaceDeletion(due, ns) => [
            b"\x7fe/d".as_slice(),
            &due.to_be_bytes(),
            &ns.0.to_be_bytes(),
        ]
        .concat(),
        ExecutionKey::Allocator => b"\x7fe/a".to_vec(),
        ExecutionKey::NamespaceLookup(name) => {
            let mut out = b"\x7fe/m".to_vec();
            frame(&mut out, name.as_str().as_bytes())?;
            out
        }
        ExecutionKey::Namespace(id) => [b"\x7fe/n".as_slice(), &id.0.to_be_bytes()].concat(),
        ExecutionKey::Endpoint(namespace, id) => {
            let mut out = catalog_prefix(*namespace, b'e');
            out.extend_from_slice(&id.0);
            out
        }
        ExecutionKey::Address(namespace, address) => {
            let mut out = catalog_prefix(*namespace, b'u');
            frame(&mut out, address.as_bytes())?;
            out
        }
        ExecutionKey::Rule(namespace, pattern) => {
            let mut out = catalog_prefix(*namespace, 7);
            frame(&mut out, pattern.as_bytes())?;
            out
        }
        ExecutionKey::Service(namespace, service) => {
            let mut out = catalog_prefix(*namespace, b's');
            frame(&mut out, service.as_str().as_bytes())?;
            out
        }
    };
    Ok(out)
}

fn frame(out: &mut Vec<u8>, value: &[u8]) -> StorageResult<()> {
    let length = u16::try_from(value.len())
        .map_err(|_| StorageError::internal("execution key component exceeds physical limit"))?;
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(value);
    Ok(())
}

/// The record is a single, unchunked point. Its ordinary write conflict
/// interval ends just before this suffix. No data is stored here.
pub(crate) fn delivery_key(record: &[u8]) -> Vec<u8> {
    let mut key = record.to_vec();
    key.push(0);
    key
}

pub(crate) fn invocation_prefix(namespace: NamespaceId, id: PendingId) -> Vec<u8> {
    [
        &[EXECUTION_ROOT][..],
        &namespace.0.to_be_bytes(),
        b"i",
        &pending_bytes(id),
    ]
    .concat()
}
fn pending_bytes(id: PendingId) -> [u8; 24] {
    match id {
        PendingId::Known(id) => id.to_bytes(),
        PendingId::Versionstamped(routing) => {
            execution_provider::execution_id::ExecutionId::versionstamped(routing, [255; 10], 0)
                .to_bytes()
        }
    }
}
pub(crate) fn stamp_offset(key: &ExecutionKey) -> Option<usize> {
    match key {
        ExecutionKey::Heartbeat(None) => Some(4),
        ExecutionKey::Inbound(_, _, None) => Some(31),
        ExecutionKey::Waiting(limit, None) => waiting_prefix(limit).ok().map(|prefix| prefix.len()),
        ExecutionKey::Ready(_, _, None) => Some(7),
        ExecutionKey::Invocation(_, PendingId::Versionstamped(_), _) => Some(14),
        ExecutionKey::Timer {
            id: PendingId::Versionstamped(_),
            ..
        } => Some(23),
        _ => None,
    }
}

pub(crate) fn object_prefix(
    address: &execution_provider::limiter::ObjectAddress,
) -> StorageResult<Vec<u8>> {
    let mut out = vec![EXECUTION_ROOT];
    out.extend_from_slice(&address.namespace.0.to_be_bytes());
    out.push(b'o');
    frame(&mut out, address.scope.as_deref().unwrap_or("").as_bytes())?;
    frame(&mut out, address.service.as_str().as_bytes())?;
    frame(&mut out, address.key.as_bytes())?;
    Ok(out)
}
pub(crate) fn object_state_prefix(
    address: &execution_provider::limiter::ObjectAddress,
) -> StorageResult<Vec<u8>> {
    let mut out = object_prefix(address)?;
    out.push(b'S');
    Ok(out)
}
fn limit_prefix(limit: &execution_provider::limiter::LimitKey) -> StorageResult<Vec<u8>> {
    use execution_provider::limiter::LimitKey;
    let mut out = vec![EXECUTION_ROOT];
    out.extend_from_slice(&limit.namespace().0.to_be_bytes());
    match limit {
        LimitKey::Object(address) => {
            out.push(b'l');
            frame(&mut out, &object_prefix(address)?)?;
        }
        LimitKey::Rule(_, path) => {
            out.push(b'L');
            frame(&mut out, path.as_bytes())?;
        }
    }
    Ok(out)
}
pub(crate) fn waiting_prefix(
    limit: &execution_provider::limiter::LimitKey,
) -> StorageResult<Vec<u8>> {
    let mut out = limit_prefix(limit)?;
    out.push(b'q');
    Ok(out)
}

pub(crate) fn subscriber_prefix(
    address: &execution_provider::execution_address::ExecutionAddress,
) -> Vec<u8> {
    let mut out = invocation_prefix(address.namespace, PendingId::Known(address.id));
    out.push(b't');
    out
}

pub(crate) fn promise_prefix(
    address: &execution_provider::limiter::ObjectAddress,
    name: &str,
) -> StorageResult<Vec<u8>> {
    let mut out = object_prefix(address)?;
    out.push(b'P');
    frame(&mut out, name.as_bytes())?;
    Ok(out)
}
pub(crate) fn promise_waiter_prefix(
    address: &execution_provider::limiter::ObjectAddress,
    name: &str,
) -> StorageResult<Vec<u8>> {
    let mut out = object_waiters_prefix(address)?;
    frame(&mut out, name.as_bytes())?;
    Ok(out)
}
pub(crate) fn object_waiters_prefix(
    address: &execution_provider::limiter::ObjectAddress,
) -> StorageResult<Vec<u8>> {
    let mut out = object_prefix(address)?;
    out.push(b'W');
    Ok(out)
}
