use storage_types::TableHistoryId;

/// Every component is framed, so a complete stored key cannot be a prefix of
/// another key. A radix leaf therefore never also owns descendants.
pub(crate) const RADIX_STRIDE: usize = 1024;
pub(super) const MAX_KEY_BYTES: usize = 18 * RADIX_STRIDE;
pub(super) const MAX_DEPTH: usize = MAX_KEY_BYTES / RADIX_STRIDE;

#[derive(Clone)]
pub(crate) struct OrderedScope {
    pub history: TableHistoryId,
    pub incarnation: Vec<u8>,
}

#[cfg_attr(feature = "test-support", derive(Clone))]
pub(crate) struct OrderedWrite {
    pub scope: OrderedScope,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub evaluated_bytes: u64,
}

pub(crate) struct OrderedRow {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub evaluated_bytes: u64,
}

pub(crate) struct OrderedPage {
    pub rows: Vec<OrderedRow>,
    pub more: bool,
    #[cfg(all(test, feature = "postgres"))]
    pub visits: u64,
}
