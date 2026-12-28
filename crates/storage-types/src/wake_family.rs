/// Slot counts are part of the persisted wake keys used across nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WakeFamily {
    Queue,
    Execution,
}

impl WakeFamily {
    #[must_use]
    pub const fn slots(self) -> u16 {
        match self {
            Self::Queue => 1024,
            Self::Execution => 4096,
        }
    }
}
