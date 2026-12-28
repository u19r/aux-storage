//! A current item owns its complete immutable native value, with no body
//! locator.

use crate::{
    AttemptFailure, IndexerDeclaration, MaxIndexers, PageByteBudget, StorageError, StorageResult,
    StoredWireItem, TableHistoryId, WireItem,
    constants::{MATERIALIZED_ITEM_FORMAT, MATERIALIZED_ITEM_HEADER_BYTES},
};

/// Room for the payload's three separators and the tag byte a native encoder
/// may append.
const RECORD_SPARE_BYTES: usize = 4;

pub struct MaterializedItemRecord<'a> {
    payload: &'a [u8],
}

impl<'a> MaterializedItemRecord<'a> {
    /// Escaped image bytes and declaration framing are independent of the
    /// logical DynamoDB page budget. One legal row must always make progress.
    pub const fn encoded_length_bound() -> usize {
        crate::LogicalItemSize::maximum_json_projection_bytes()
            + 9 * crate::MAX_INDEXER_DECLARATION_BYTES
            + 5
            + MATERIALIZED_ITEM_HEADER_BYTES
    }

    pub fn encode(
        history: TableHistoryId,
        item: &WireItem,
        declaration: &IndexerDeclaration,
    ) -> StorageResult<Vec<u8>> {
        Self::encode_with_prefix(history, item, declaration, &[])
    }

    /// Write the native prefix and the record into one allocation. The length
    /// in the header covers only the payload, excluding the native framing.
    pub fn encode_with_prefix(
        history: TableHistoryId,
        item: &WireItem,
        declaration: &IndexerDeclaration,
        prefix: &[u8],
    ) -> StorageResult<Vec<u8>> {
        // The payload is the JSON pair `[declaration, item]`. The item is
        // already JSON, so it is copied once, straight into the record.
        let WireItem::DynamoJson { data } = item;
        let image = data.trim_ascii();
        if !(image.starts_with(b"{") && image.ends_with(b"}")) {
            return Err(invalid_record());
        }
        let names = declaration.names();
        let names_bytes = names.iter().map(|name| name.len() + 3).sum::<usize>() + 2;
        let size = (MATERIALIZED_ITEM_HEADER_BYTES + RECORD_SPARE_BYTES + names_bytes)
            .checked_add(image.len())
            .and_then(|size| size.checked_add(prefix.len()))
            .ok_or_else(invalid_record)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(size)
            .map_err(|_| crate::AttemptFailure::CAPACITY)?;
        bytes.extend_from_slice(prefix);
        bytes.push(MATERIALIZED_ITEM_FORMAT);
        bytes.extend_from_slice(history.as_ref());
        bytes.extend_from_slice(&[0; size_of::<u32>()]);
        bytes.push(b'[');
        serde_json::to_writer(&mut bytes, names)?;
        // Escaped names can exceed the initial estimate. Retain room for
        // the comma, closing bracket and the native tag in that case too.
        bytes
            .try_reserve_exact(image.len() + 3)
            .map_err(|_| AttemptFailure::CAPACITY)?;
        bytes.push(b',');
        bytes.extend_from_slice(image);
        bytes.push(b']');
        let header_end = prefix.len() + MATERIALIZED_ITEM_HEADER_BYTES;
        let length = u32::try_from(bytes.len() - header_end).map_err(|_| invalid_record())?;
        bytes[header_end - size_of::<u32>()..header_end].copy_from_slice(&length.to_be_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: &'a [u8], history: TableHistoryId, maximum: usize) -> StorageResult<Self> {
        if bytes.len() > maximum
            || bytes.len() < MATERIALIZED_ITEM_HEADER_BYTES
            || bytes[0] != MATERIALIZED_ITEM_FORMAT
            || &bytes[1..17] != history.as_ref()
        {
            return Err(invalid_record());
        }
        let length =
            u32::from_be_bytes(bytes[17..21].try_into().map_err(|_| invalid_record())?) as usize;
        let payload = &bytes[MATERIALIZED_ITEM_HEADER_BYTES..];
        if payload.len() != length {
            return Err(invalid_record());
        }
        Ok(Self { payload })
    }

    /// Locally encoded records begin with the ordered declaration. The
    /// common unindexed case needs no JSON decode to prepare mapper slots.
    pub fn has_indexers(&self) -> bool {
        !self.payload.starts_with(b"[[],")
    }

    pub fn decoded_bytes(&self) -> usize {
        self.payload.len()
    }

    /// Decode requested slots in order and charge present images to one budget.
    pub fn decode_batch<C, V, T>(
        reads: impl ExactSizeIterator<Item = (C, Option<V>)>,
        maximum: usize,
        mut decode: impl FnMut(C, V, &mut PageByteBudget) -> StorageResult<T>,
    ) -> StorageResult<Vec<Option<T>>> {
        Self::decode_ordered_batch(reads, maximum, |(context, value), budget| {
            value
                .map(|value| decode(context, value, budget))
                .transpose()
        })
    }

    /// Decode an ordered batch with one logical image budget.
    pub fn decode_ordered_batch<I, T>(
        reads: impl ExactSizeIterator<Item = I>,
        maximum: usize,
        mut decode: impl FnMut(I, &mut PageByteBudget) -> StorageResult<T>,
    ) -> StorageResult<Vec<T>> {
        if reads.len() == 0 {
            return Ok(Vec::new());
        }
        let mut budget = PageByteBudget::try_new(maximum)?;
        let mut decoded = crate::try_vec_with_capacity(reads.len())?;
        for value in reads {
            decoded.push(decode(value, &mut budget)?);
        }
        Ok(decoded)
    }

    #[inline]
    pub fn into_stored_within(
        self,
        budget: &mut PageByteBudget,
        capacity: MaxIndexers,
    ) -> StorageResult<StoredWireItem> {
        self.charge(budget)?;
        self.into_stored(capacity)
    }

    fn charge(&self, budget: &mut PageByteBudget) -> StorageResult<()> {
        if !budget.admit(self.decoded_bytes()) {
            return Err(AttemptFailure::CAPACITY.into());
        }
        Ok(())
    }

    pub fn into_stored(self, capacity: MaxIndexers) -> StorageResult<StoredWireItem> {
        let (names, image) = self.parts()?;
        checked_item(names, WireItem::dynamo_json(image.to_vec()), capacity)
    }

    fn parts(self) -> StorageResult<(Vec<String>, &'a [u8])> {
        let (names, image): (Vec<String>, crate::dynamo_json::BorrowedItem<'_>) =
            serde_json::from_slice(self.payload)?;
        Ok((names, image.0))
    }

    /// A point read owns one native value. Keep the exact JSON object bytes
    /// and reuse that allocation once the enclosing record has been checked.
    pub fn decode_owned_within(
        mut bytes: Vec<u8>,
        record_start: usize,
        history: TableHistoryId,
        budget: &mut PageByteBudget,
        capacity: MaxIndexers,
    ) -> StorageResult<WireItem> {
        let record = MaterializedItemRecord::decode(
            bytes.get(record_start..).ok_or_else(invalid_record)?,
            history,
            Self::encoded_length_bound(),
        )?;
        record.charge(budget)?;
        let (names, image) = record.parts()?;
        let len = image.len();
        // Don't keep an oversized envelope or indexer declaration alive
        // for a small item. RawValue borrows its span from this exact input.
        let data = if bytes.capacity() > len.saturating_mul(2) {
            image.to_vec()
        } else {
            let start = image.as_ptr().addr() - bytes.as_ptr().addr();
            bytes.copy_within(start..start + len, 0);
            bytes.truncate(len);
            bytes
        };
        Ok(checked_item(names, WireItem::dynamo_json(data), capacity)?.item)
    }
}

fn checked_item(
    names: Vec<String>,
    item: WireItem,
    capacity: MaxIndexers,
) -> StorageResult<StoredWireItem> {
    let declaration = IndexerDeclaration::try_new(names, capacity)?;
    item.logical_size()?;
    declaration.require_values(&item)?;
    Ok(StoredWireItem {
        item,
        indexers: declaration.into_names(),
    })
}

fn invalid_record() -> StorageError {
    StorageError::internal("Invalid materialized current item")
}
