//! A mapped range lends its children to the existing Get path for one snapshot.
use std::{collections::BTreeMap, sync::Mutex};

use foundationdb::{RangeOption, mapped_key_values::MappedKeyValues};
use foundationdb_tuple::{Bytes, pack};
use storage_provider::MappedQueryGet;
use storage_types::{StorageError, StorageResult};

use super::{FoundationDbAttempt, error::map_operation_error, input_limits::NativeInputLimits};
use crate::{
    KvRange, KvValueAllowance,
    catalog::table_id_from_history,
    foundationdb::value_tuple,
    range::KvRangeBuffer,
    table_key_layout::{TABLE_KEY_PREFIX_BYTES, TableSubFamily, table_prefix},
};

pub(super) struct Mapping {
    source: [u8; TABLE_KEY_PREFIX_BYTES],
    target: [u8; TABLE_KEY_PREFIX_BYTES],
    mapper: Vec<u8>,
    sibling: Option<Vec<u8>>,
    children: Mutex<BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
}

impl Mapping {
    pub(super) fn new(namespace: &[u8], plan: MappedQueryGet) -> StorageResult<Option<Self>> {
        // The mapper interprets brace expressions in byte strings as
        // instructions.
        if namespace.iter().any(|b| matches!(b, b'{' | b'}'))
            || plan.sort.as_ref().is_some_and(|s| s.contains(['{', '}']))
        {
            return Ok(None);
        }
        let family = if plan.index_name.is_some() {
            TableSubFamily::GsiEntry
        } else {
            TableSubFamily::Item
        };
        let source = table_prefix(table_id_from_history(plan.source_history_id)?, family);
        let target = table_prefix(
            table_id_from_history(plan.target_history_id)?,
            TableSubFamily::Item,
        );
        let mut mapper = namespace.to_vec();
        mapper.extend_from_slice(&target);
        mapper.extend(pack(&(format!("{{V[{}]}}", plan.indexer),)));
        let sibling = plan
            .sibling_sort
            .as_deref()
            .filter(|sort| !sort.contains(['{', '}']))
            .map(|sort| Self::exact_mapper(mapper.clone(), Some(sort)));
        let mapper = Self::exact_mapper(mapper, plan.sort.as_deref());
        Ok(Some(Self {
            source,
            target,
            mapper,
            sibling,
            children: Mutex::default(),
        }))
    }

    fn exact_mapper(mut mapper: Vec<u8>, sort: Option<&str>) -> Vec<u8> {
        if let Some(sort) = sort {
            mapper.extend(pack(&(Bytes::from(sort.as_bytes()),)));
        }
        // Exclude neighboring sorts ending in a zero byte.
        mapper.extend(pack(&(0_i64, "{...}")));
        mapper
    }

    pub(super) fn matches(&self, logical_begin: &[u8]) -> bool {
        logical_begin.starts_with(&self.source)
    }

    pub(super) fn take_children(
        &self,
        keys: &[Vec<u8>],
        allowance: &mut KvValueAllowance,
    ) -> StorageResult<Option<Vec<Option<Vec<u8>>>>> {
        let mut children = self
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !keys.iter().all(|key| children.contains_key(key)) {
            return Ok(None);
        }
        let mut values = storage_types::try_vec_with_capacity(keys.len())?;
        for key in keys {
            let Some(value) = children.remove(key) else {
                return Ok(None);
            };
            if let Some(head) = &value {
                allowance.require_value_bytes(head.len())?;
            }
            values.push(value);
        }
        Ok(Some(values))
    }
}

impl FoundationDbAttempt {
    pub(super) async fn mapped_page(
        &self,
        mapping: &Mapping,
        option: &RangeOption<'_>,
        range: &KvRange,
        buffer: &mut KvRangeBuffer,
    ) -> StorageResult<(bool, bool, Option<Vec<u8>>)> {
        let read = |mapper: &[u8]| self.transaction.get_mapped_range(option, mapper, 1, false);
        let rows = if let Some(sibling) = &mapping.sibling {
            self.settlement.charge_calls(1)?;
            let (primary, secondary) =
                futures::future::join(read(&mapping.mapper), read(sibling)).await;
            let primary = primary.map_err(map_operation_error)?;
            let secondary = secondary.map_err(map_operation_error)?;
            // Both calls read the identical ordered source at one version.
            // Advance only through the common prefix. A byte-limited child
            // range must not turn the entire remaining batch into points.
            let (short, long) = if secondary.len() < primary.len() {
                (secondary, primary)
            } else {
                (primary, secondary)
            };
            if (short.len() < long.len() && !short.more())
                || short
                    .iter()
                    .zip(long.iter())
                    .any(|(left, right)| left.parent_key() != right.parent_key())
            {
                return Err(StorageError::internal("inconsistent mapped source ranges"));
            }
            self.collect_mapped(mapping, &long, range, None)?;
            short
        } else {
            read(&mapping.mapper).await.map_err(map_operation_error)?
        };
        let limited = self.collect_mapped(mapping, &rows, range, Some(buffer))?;
        Ok((
            rows.more(),
            limited,
            rows.last()
                .filter(|_| rows.more())
                .map(|row| row.parent_key().to_vec()),
        ))
    }

    fn collect_mapped(
        &self,
        mapping: &Mapping,
        rows: &MappedKeyValues,
        range: &KvRange,
        mut root: Option<&mut KvRangeBuffer>,
    ) -> StorageResult<bool> {
        let mut limited = false;
        let mut children = mapping
            .children
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut count = 0;
        let mut bytes = 0;
        let mut tuple_bytes = 0;
        for row in rows {
            NativeInputLimits::row(
                row.parent_key(),
                row.parent_value(),
                &range.begin,
                &range.end,
            )?;
            let size = row.parent_key().len() + row.parent_value().len();
            bytes += size;
            if let Some(buffer) = root.as_deref_mut() {
                let key = self.input_limits.logical_key(row.parent_key())?;
                let head = value_tuple::decode_head(key, row.parent_value())?;
                tuple_bytes += row.parent_value().len() - head.len();
                if !limited && !buffer.append(range, key, head)? {
                    limited = true;
                }
            } else {
                self.settlement.charge_data(size)?;
            }
            let target = self.input_limits.logical_key(row.begin_range())?;
            if !target.starts_with(&mapping.target) {
                return Err(StorageError::internal(
                    "FoundationDB mapped child outside target table",
                ));
            }
            let value = match row.key_values() {
                [] => None,
                [child] if child.key() == row.begin_range() => {
                    NativeInputLimits::row(
                        child.key(),
                        child.value(),
                        row.begin_range(),
                        row.end_range(),
                    )?;
                    let size = child.key().len() + child.value().len();
                    self.settlement.charge_data(size)?;
                    count += 1;
                    bytes += size;
                    let head = value_tuple::decode_head(target, child.value())?;
                    tuple_bytes += child.value().len() - head.len();
                    Some(head.into_owned())
                }
                _ => {
                    return Err(StorageError::internal(
                        "Unexpected mapped primary key range",
                    ));
                }
            };
            children.insert(target.to_vec(), value);
        }
        if let Some(probe) = self.fault_probe.as_deref() {
            let mut parent_key_bytes = 0;
            let mut parent_value_bytes = 0;
            let mut child_key_bytes = 0;
            let mut child_value_bytes = 0;
            for row in rows {
                parent_key_bytes += row.parent_key().len();
                parent_value_bytes += row.parent_value().len();
                if root.is_none() {
                    let key = self.input_limits.logical_key(row.parent_key())?;
                    tuple_bytes += row.parent_value().len()
                        - value_tuple::decode_head(key, row.parent_value())?.len();
                }
                for child in row.key_values() {
                    child_key_bytes += child.key().len();
                    child_value_bytes += child.value().len();
                }
            }
            probe.observe(crate::KvNativeEvent::MappedRangeRead {
                children: count,
                parent_key_bytes,
                parent_value_bytes,
                child_key_bytes,
                child_value_bytes,
                tuple_bytes,
            });
            probe.observe(crate::KvNativeEvent::ReturnedData {
                rows: rows.len() + count,
                bytes,
            });
        }
        Ok(limited)
    }
}
