//! KV new-image encoding before the native conflict window opens.

use storage_provider::{BoundPutItem, LiveItemMetadata, PreparedImages, UpsertImage};
use storage_types::{ItemKey, StorageResult};

use crate::{KvMutation, gsi::PreparedGsiWrite, item_codec::encode_primary_item};

#[derive(Default)]
pub struct KvPreparedWrites {
    pub(crate) primary: PreparedImages<PreparedPrimaryWrite>,
    pub(crate) gsi: Vec<PreparedGsiWrite>,
}

impl KvPreparedWrites {
    pub(crate) fn try_new(items: &[&BoundPutItem]) -> StorageResult<Self> {
        let mut prepared = Self {
            primary: PreparedImages::try_with_capacity(items.len())?,
            gsi: Vec::new(),
        };
        let projections = items
            .iter()
            .try_fold(0usize, |count, item| {
                count.checked_add(item.gsi_puts().count())
            })
            .ok_or(storage_types::AttemptFailure::CAPACITY)?;
        prepared
            .gsi
            .try_reserve_exact(projections)
            .map_err(|_| storage_types::AttemptFailure::CAPACITY)?;
        for item in items {
            prepared
                .primary
                .push(item, PreparedPrimaryWrite::try_new((*item).into())?);
            for row in item.gsi_puts() {
                prepared
                    .gsi
                    .push(PreparedGsiWrite::try_new(&item.table, &row.key, Some(row))?);
            }
        }
        Ok(prepared)
    }
}

pub(crate) struct PreparedPrimaryWrite {
    suffix: Vec<u8>,
    image: Vec<u8>,
}

impl PreparedPrimaryWrite {
    pub(crate) fn try_new(item: UpsertImage<'_>) -> StorageResult<Self> {
        let item_key = ItemKey::from_key_schema(
            item.table.table_name.clone(),
            &item.table.key_schema,
            item.key,
        )?;
        let image = item.encode_record()?;
        Ok(Self {
            suffix: item_key.sorted_storage_suffix()?,
            image,
        })
    }

    pub(crate) fn prepare(
        self,
        table_id: u32,
        effects: &LiveItemMetadata<'_>,
    ) -> StorageResult<Vec<KvMutation>> {
        let mut changes = storage_types::try_vec_with_capacity(1)?;
        let key = crate::item_read::item_key_from_suffix(table_id, &self.suffix)?;
        let image = self.image;
        changes.push(KvMutation::Put {
            key,
            value: encode_primary_item(&image, effects)?,
        });
        Ok(changes)
    }
}
