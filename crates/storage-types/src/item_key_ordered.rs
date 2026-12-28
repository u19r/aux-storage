//! Canonical ordered primary and projection identities shared by all providers.

use std::borrow::Cow;

use crate::{
    AttributeValue, AttributeValueLookup, IndexKey, IndexKeyPrefix, ItemKey, KeySchemaElement,
    StorageResult, TableKey,
    item_key::{ItemKeyEnum, ItemKeyError, keys_for_schema},
};

impl ItemKey {
    /// Append one independently terminated value whose bytes preserve scalar
    /// order. A final prefix value omits padding so all scalar continuations
    /// match.
    pub fn append_framed_ordered_value(
        output: &mut Vec<u8>,
        value: &AttributeValue,
        is_prefix: bool,
    ) -> Result<(), ItemKeyError> {
        append_grouped_component(output, &serialize_attribute_value(value)?, is_prefix);
        Ok(())
    }

    /// Encode a complete string using the same framing as a grouped
    /// projection component, including its final padding marker.
    #[must_use]
    pub fn framed_ordered_string(value: &str) -> Vec<u8> {
        let mut output = Vec::with_capacity((value.len() / 8 + 1) * 9);
        append_grouped_component(&mut output, value.as_bytes(), false);
        output
    }

    /// Borrow the two parts of a single string partition's ordered identity.
    pub fn ordered_string_partition(value: &str) -> Result<([u8; 2], &[u8]), ItemKeyError> {
        Ok((ordered_attribute_length(value.len())?, value.as_bytes()))
    }

    /// Append one scalar index sort component, including its terminator.
    /// Each input byte starts with one so zero sorts before all extensions.
    pub fn append_scalar_index_sort(output: &mut Vec<u8>, bytes: &[u8]) {
        output.reserve(bytes.len() * 2 + 1);
        for &byte in bytes {
            output.push(1);
            output.push(byte);
        }
        output.push(0);
    }

    pub fn sorted_storage_suffix(&self) -> Result<Vec<u8>, ItemKeyError> {
        match self {
            ItemKey::Table(key) => key.sorted_storage_suffix(),
            ItemKey::Index(key) => key.sorted_storage_suffix(),
            ItemKey::IndexPrefix(key) => key.sorted_storage_suffix(),
        }
    }

    pub fn sorted_storage_prefix(&self) -> Result<Vec<u8>, ItemKeyError> {
        match self {
            ItemKey::IndexPrefix(key) if !key.values.sort().is_empty() => {
                key.sorted_storage_range_prefix()
            }
            _ => self.sorted_storage_suffix(),
        }
    }
}

impl TableKey {
    /// Pass the ordered partition length, partition bytes and optional sort
    /// bytes directly to a physical encoder. Strings already have their final
    /// byte representation and need no intermediate key or suffix buffer.
    pub fn encode_ordered_parts<T>(
        schema: &[KeySchemaElement],
        item: &impl AttributeValueLookup,
        encode: impl FnOnce([u8; 2], &[u8], &[u8]) -> StorageResult<T>,
    ) -> StorageResult<T> {
        let (hash, range) = keys_for_schema(schema, item)?;
        let partition = ordered_scalar_bytes(hash)?;
        let length = ordered_attribute_length(partition.len())?;
        let sort = range.map(ordered_scalar_bytes).transpose()?;
        encode(length, &partition, sort.as_deref().unwrap_or_default())
    }

    pub fn sorted_storage_suffix(&self) -> Result<Vec<u8>, ItemKeyError> {
        serialize_key_part_values(&self.hash_key, self.range_key.as_ref())
    }
}

impl IndexKeyPrefix {
    pub fn sorted_storage_suffix(&self) -> Result<Vec<u8>, ItemKeyError> {
        serialize_index_key_values(&self.values, self.sort_key_count > 1)
    }

    fn sorted_storage_range_prefix(&self) -> Result<Vec<u8>, ItemKeyError> {
        if self.sort_key_count > 1 {
            let mut bytes = Vec::new();
            for value in self.values.partition() {
                append_length_prefixed_attribute_value(&mut bytes, value)?;
            }
            for (position, value) in self.values.sort().iter().enumerate() {
                append_grouped_component(
                    &mut bytes,
                    &serialize_attribute_value(value)?,
                    position + 1 == self.values.sort().len(),
                );
            }
            Ok(bytes)
        } else {
            let mut bytes = self.sorted_storage_suffix()?;
            // The zero terminates a complete scalar GSI sort value. A prefix
            // scan includes every continuation of the encoded value.
            let terminator = bytes.pop();
            debug_assert_eq!(terminator, Some(0));
            Ok(bytes)
        }
    }
}

impl IndexKey {
    pub fn sorted_storage_suffix(&self) -> Result<Vec<u8>, ItemKeyError> {
        let mut key_parts = serialize_index_key_values(&self.values, self.values.sort().len() > 1)?;
        let table_key_bytes = self.table_key.sorted_storage_suffix()?;
        ItemKey::append_length_prefixed_key(&mut key_parts, &table_key_bytes)?;
        Ok(key_parts)
    }
}

pub(super) fn serialize_key_part_values(
    hash_key: &AttributeValue,
    range_key: Option<&AttributeValue>,
) -> Result<Vec<u8>, ItemKeyError> {
    let mut parts = Vec::new();

    append_length_prefixed_attribute_value(&mut parts, hash_key)?;

    if let Some(range_key) = range_key {
        append_attribute_value(&mut parts, range_key)?;
    }

    Ok(parts)
}

fn serialize_index_key_values(
    values: &crate::IndexKeyValues,
    is_grouped_sort: bool,
) -> Result<Vec<u8>, ItemKeyError> {
    let mut parts = Vec::new();
    for value in values.partition() {
        append_length_prefixed_attribute_value(&mut parts, value)?;
    }
    for value in values.sort() {
        let encoded = ordered_scalar_bytes(value)?;
        if is_grouped_sort {
            append_grouped_component(&mut parts, &encoded, false);
        } else {
            ItemKey::append_scalar_index_sort(&mut parts, &encoded);
        }
    }
    Ok(parts)
}

impl ItemKey {
    /// Complete partition tuple, without sort values or the base-key tie.
    pub fn sorted_partition_suffix(&self) -> Result<Vec<u8>, ItemKeyError> {
        let mut bytes = Vec::new();
        match self {
            Self::Table(key) => append_length_prefixed_attribute_value(&mut bytes, &key.hash_key)?,
            Self::Index(key) => {
                for value in key.values.partition() {
                    append_length_prefixed_attribute_value(&mut bytes, value)?;
                }
            }
            Self::IndexPrefix(key) => {
                for value in key.values.partition() {
                    append_length_prefixed_attribute_value(&mut bytes, value)?;
                }
            }
        }
        Ok(bytes)
    }
}

fn append_length_prefixed_attribute_value(
    parts: &mut Vec<u8>,
    attribute_value: &AttributeValue,
) -> Result<(), ItemKeyError> {
    let prefix_start = parts.len();
    parts.extend_from_slice(&[0; 2]);
    let value_start = parts.len();
    append_attribute_value(parts, attribute_value)?;
    let length = ordered_attribute_length(parts.len() - value_start)?;
    parts[prefix_start..value_start].copy_from_slice(&length);
    Ok(())
}

fn ordered_attribute_length(bytes: usize) -> Result<[u8; 2], ItemKeyError> {
    u16::try_from(bytes).map(u16::to_be_bytes).map_err(|_| {
        ItemKeyEnum::Validation("Key attribute exceeds the ordered key format".into()).into()
    })
}

impl ItemKey {
    pub(crate) fn append_length_prefixed_key(
        parts: &mut Vec<u8>,
        data: &[u8],
    ) -> Result<(), ItemKeyError> {
        let length = u16::try_from(data.len()).map_err(|_| {
            ItemKeyEnum::Validation("Composite key exceeds the ordered key format".into())
        })?;
        parts.extend(length.to_be_bytes());
        parts.extend(data);
        Ok(())
    }
}

fn ordered_scalar_bytes(value: &AttributeValue) -> Result<Cow<'_, [u8]>, ItemKeyError> {
    match value {
        AttributeValue::S(text) => Ok(Cow::Borrowed(text.as_bytes())),
        _ => serialize_attribute_value(value).map(Cow::Owned),
    }
}

fn decode_binary_key(encoded: &str) -> Result<Vec<u8>, ItemKeyError> {
    crate::dynamodb_binary::decode_base64_string(encoded)
        .map_err(|error| ItemKeyEnum::Deserialization(error.to_string()).into())
}

pub(super) fn serialize_attribute_value(
    attribute_value: &AttributeValue,
) -> Result<Vec<u8>, ItemKeyError> {
    if let AttributeValue::B(encoded) = attribute_value {
        return decode_binary_key(encoded);
    }
    let mut bytes = Vec::new();
    append_attribute_value(&mut bytes, attribute_value)?;
    Ok(bytes)
}

fn append_attribute_value(
    bytes: &mut Vec<u8>,
    attribute_value: &AttributeValue,
) -> Result<(), ItemKeyError> {
    match attribute_value {
        AttributeValue::S(s) => {
            bytes.extend_from_slice(s.as_bytes());
            Ok(())
        }
        AttributeValue::B(encoded) => {
            bytes.extend_from_slice(&decode_binary_key(encoded)?);
            Ok(())
        }
        AttributeValue::N(n) => crate::dynamodb_number::append_dynamodb_number_key_bytes(n, bytes)
            .map_err(|message| ItemKeyEnum::Deserialization(message).into()),
        _ => Err(ItemKeyEnum::Validation(
            "Only S, N, and B types are supported for keys".to_string(),
        )
        .into()),
    }
}

/// Eight data bytes followed by a padding marker retain byte ordering with
/// bounded expansion. Multi-sort indexes use this framing so maximum legal
/// tuples fit FoundationDB's native key limit; scalar indexes keep their bytes.
fn append_grouped_component(output: &mut Vec<u8>, bytes: &[u8], is_prefix: bool) {
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        output.extend_from_slice(chunk);
        output.push(255);
    }
    output.extend_from_slice(tail);
    if !is_prefix {
        let padding = 8 - tail.len();
        output.resize(output.len() + padding, 0);
        output.push(255 - padding as u8);
    }
}

pub(super) fn decode_grouped_component(bytes: &mut &[u8]) -> crate::StorageResult<Vec<u8>> {
    let mut value = Vec::new();
    loop {
        let group = bytes
            .get(..9)
            .ok_or_else(|| crate::StorageError::internal("native tuple component is truncated"))?;
        let padding = usize::from(255 - group[8]);
        if padding > 8 || group[8 - padding..8].iter().any(|byte| *byte != 0) {
            return Err(crate::StorageError::internal(
                "native tuple component padding is invalid",
            ));
        }
        value.extend_from_slice(&group[..8 - padding]);
        *bytes = &bytes[9..];
        if padding != 0 {
            return Ok(value);
        }
    }
}
