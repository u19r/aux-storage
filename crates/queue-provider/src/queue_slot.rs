use storage_common::wake::WakeSlot;

/// All URL forms of a queue share the slot of its name.
pub trait QueueSlot {
    fn of_queue(queue_url_or_name: &str) -> Self;
}

impl QueueSlot for WakeSlot {
    fn of_queue(queue_url_or_name: &str) -> Self {
        // FNV-1a must stay identical on every node and build.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in crate::queue_name_of(queue_url_or_name).as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        WakeSlot::queue(hash)
    }
}
