//! Logical item counts and payload sizes at the shared storage boundary.
//! Count wire payloads without decoding them. Delete keys, updates and
//! condition checks have no returned item, so measure the request instead.

use metrics_facade::{CounterMetric, MetricLabel, active_metrics_facade};
use serde::Serialize;
use storage_types::{StorageEnum, StorageResult, TransactWriteItem, WireItem, WriteRequest};

pub const STORAGE_BILLED_ITEM_OPS_TOTAL_METRIC: CounterMetric =
    CounterMetric::StorageBilledItemOpsTotalMetric;
pub const STORAGE_LOGICAL_ITEM_BYTES_TOTAL_METRIC: CounterMetric =
    CounterMetric::StorageLogicalItemBytesTotalMetric;

fn record_item_cost(ddb_op: &str, item_kind: &str, direction: &str, count: usize, bytes: u64) {
    if count == 0 && bytes == 0 {
        return;
    }
    let labels = [
        MetricLabel::new("ddb_op", ddb_op),
        MetricLabel::new("item_kind", item_kind),
        MetricLabel::new("direction", direction),
    ];
    let metrics = active_metrics_facade();
    metrics.increment_counter(STORAGE_BILLED_ITEM_OPS_TOTAL_METRIC, &labels, count as u64);
    metrics.increment_counter(STORAGE_LOGICAL_ITEM_BYTES_TOTAL_METRIC, &labels, bytes);
}

pub fn record_read_cost(ddb_op: &str, item_kind: &str, count: usize, bytes: u64) {
    record_item_cost(ddb_op, item_kind, "read", count, bytes);
}

pub fn record_write_cost(ddb_op: &str, item_kind: &str, count: usize, bytes: u64) {
    record_item_cost(ddb_op, item_kind, "write", count, bytes);
}

pub fn attr_map_payload_bytes<T>(item: &T) -> u64
where T: Serialize + ?Sized {
    serialized_payload_bytes(item)
}

pub fn serializable_payload_bytes<T>(value: &T) -> u64
where T: Serialize + ?Sized {
    serialized_payload_bytes(value)
}

/// Measure the encoded size used by storage payload metrics.
///
/// Small values are counted while writing JSON to avoid an intermediate byte
/// buffer. Large values use the canonical storage encoder so its compression
/// decision remains part of the measured format. Serialization failures are
/// propagated to the write caller.
pub fn storage_payload_bytes<T>(value: &T) -> StorageResult<usize>
where T: Serialize {
    let json_bytes =
        storage_types::storage_serde::json_encoded_len(value).map_err(StorageEnum::from)?;
    if json_bytes <= storage_types::STORAGE_SERDE_RAW_JSON_LIMIT_BYTES as u64 {
        let json_bytes = usize::try_from(json_bytes).unwrap_or(usize::MAX);
        return Ok(json_bytes.saturating_add(storage_types::STORAGE_SERDE_ENCODED_PREFIX_LEN));
    }
    Ok(storage_types::storage_serde::to_bytes(value)?.len())
}

fn serialized_payload_bytes<T>(value: &T) -> u64
where T: Serialize + ?Sized {
    storage_types::storage_serde::json_encoded_len(value).unwrap_or(0)
}

pub fn wire_items_payload_bytes(items: &[WireItem]) -> u64 {
    items.iter().map(|item| item.payload_len() as u64).sum()
}

#[derive(Debug, Default)]
pub struct WriteCostTally {
    pub put_ops: usize,
    pub put_bytes: u64,
    pub delete_ops: usize,
    pub delete_bytes: u64,
    pub update_ops: usize,
    pub update_bytes: u64,
    pub condition_check_ops: usize,
    pub condition_check_bytes: u64,
}

impl WriteCostTally {
    pub fn batch<'a>(requests: impl Iterator<Item = &'a WriteRequest>) -> Self {
        let mut cost = Self::default();
        for request in requests {
            cost.record_write_request(request);
        }
        cost
    }

    pub fn transaction(items: &[TransactWriteItem]) -> Self {
        let mut cost = Self::default();
        for item in items {
            cost.record_transact_item(item);
        }
        cost
    }

    pub fn record_write_request(&mut self, request: &WriteRequest) {
        if let Some(put_request) = request.put_request.as_ref() {
            self.put_ops = self.put_ops.saturating_add(1);
            self.put_bytes = self
                .put_bytes
                .saturating_add(put_request.item.payload_len() as u64);
        }
        if let Some(delete_request) = request.delete_request.as_ref() {
            self.delete_ops = self.delete_ops.saturating_add(1);
            self.delete_bytes = self
                .delete_bytes
                .saturating_add(attr_map_payload_bytes(&delete_request.key));
        }
    }

    pub fn record_transact_item(&mut self, item: &TransactWriteItem) {
        if let Some(put_request) = item.put.as_ref() {
            self.put_ops = self.put_ops.saturating_add(1);
            self.put_bytes = self
                .put_bytes
                .saturating_add(put_request.item.payload_len() as u64);
        }
        if let Some(delete_request) = item.delete.as_ref() {
            self.delete_ops = self.delete_ops.saturating_add(1);
            self.delete_bytes = self
                .delete_bytes
                .saturating_add(attr_map_payload_bytes(&delete_request.key));
        }
        if let Some(update_request) = item.update.as_ref() {
            self.update_ops = self.update_ops.saturating_add(1);
            self.update_bytes = self
                .update_bytes
                .saturating_add(serializable_payload_bytes(update_request));
        }
        if let Some(condition_check) = item.condition_check.as_ref() {
            self.condition_check_ops = self.condition_check_ops.saturating_add(1);
            self.condition_check_bytes = self
                .condition_check_bytes
                .saturating_add(serializable_payload_bytes(condition_check));
        }
    }

    #[must_use]
    pub fn subtract(&self, other: &Self) -> Self {
        Self {
            put_ops: self.put_ops.saturating_sub(other.put_ops),
            put_bytes: self.put_bytes.saturating_sub(other.put_bytes),
            delete_ops: self.delete_ops.saturating_sub(other.delete_ops),
            delete_bytes: self.delete_bytes.saturating_sub(other.delete_bytes),
            update_ops: self.update_ops.saturating_sub(other.update_ops),
            update_bytes: self.update_bytes.saturating_sub(other.update_bytes),
            condition_check_ops: self
                .condition_check_ops
                .saturating_sub(other.condition_check_ops),
            condition_check_bytes: self
                .condition_check_bytes
                .saturating_sub(other.condition_check_bytes),
        }
    }

    pub fn emit(&self, ddb_op: &str) {
        record_write_cost(ddb_op, "put", self.put_ops, self.put_bytes);
        record_write_cost(ddb_op, "delete", self.delete_ops, self.delete_bytes);
        record_write_cost(ddb_op, "update", self.update_ops, self.update_bytes);
        record_write_cost(
            ddb_op,
            "condition_check",
            self.condition_check_ops,
            self.condition_check_bytes,
        );
    }
}
