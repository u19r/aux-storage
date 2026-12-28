use storage_types::{AttributeValue, ItemKey, StorageError, StorageResult, TableKey};

#[cfg(test)]
pub(super) fn primary_key(key: &TableKey) -> StorageResult<Vec<u8>> {
    let mut bytes = Vec::new();
    append_primary_key(&mut bytes, key)?;
    Ok(bytes)
}

fn append_primary_key(bytes: &mut Vec<u8>, key: &TableKey) -> StorageResult<()> {
    append_component(bytes, &key.hash_key, false)?;
    if let Some(value) = &key.range_key {
        append_component(bytes, value, false)?;
    }
    Ok(())
}

pub(crate) fn index_key(key: &ItemKey) -> StorageResult<Vec<u8>> {
    let ItemKey::Index(key) = key else {
        return Err(StorageError::internal(
            "ordered secondary entry has no complete index key",
        ));
    };
    let mut bytes = Vec::new();
    for value in key.values.partition().iter().chain(key.values.sort()) {
        append_component(&mut bytes, value, false)?;
    }
    append_primary_key(&mut bytes, &key.table_key)?;
    Ok(bytes)
}

pub(super) fn append_component(
    bytes: &mut Vec<u8>,
    value: &AttributeValue,
    is_prefix: bool,
) -> StorageResult<()> {
    ItemKey::append_framed_ordered_value(bytes, value, is_prefix)?;
    Ok(())
}

pub(crate) fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.last_mut() {
        if *last != 255 {
            *last += 1;
            return Some(upper);
        }
        upper.pop();
    }
    None
}
