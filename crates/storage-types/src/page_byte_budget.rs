//! Byte pages admit one legal wide record so every continuation can progress.

use crate::{StorageError, StorageResult};

#[derive(Clone, Copy)]
pub struct PageByteBudget {
    remaining: usize,
    has_record: bool,
}

impl PageByteBudget {
    pub fn try_new(maximum: usize) -> StorageResult<Self> {
        if maximum == 0 {
            return Err(StorageError::internal("Page byte budget must be positive"));
        }
        Ok(Self {
            remaining: maximum,
            has_record: false,
        })
    }

    /// Keep the admitted prefix and flag a continuation if any row is excluded.
    pub fn limit_records<T>(
        mut self,
        rows: &mut Vec<T>,
        more: &mut bool,
        mut decoded_bytes: impl FnMut(&T) -> StorageResult<usize>,
    ) -> StorageResult<()> {
        for (index, row) in rows.iter().enumerate() {
            if !self.admit(decoded_bytes(row)?) {
                rows.truncate(index);
                *more = true;
                break;
            }
        }
        Ok(())
    }

    pub fn admit(&mut self, bytes: usize) -> bool {
        if self.has_record && bytes > self.remaining {
            return false;
        }
        self.remaining = self.remaining.saturating_sub(bytes);
        self.has_record = true;
        true
    }
}
