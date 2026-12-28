//! Wake slot keys: one never-cleared key per slot; the value is the
//! commit versionstamp of the latest write that staged the slot.

const QUEUE_WAKE_PREFIX: &[u8] = b"\x7fq/w/";

pub(crate) fn wake_key(index: u16) -> Vec<u8> {
    [QUEUE_WAKE_PREFIX, &index.to_be_bytes()].concat()
}
