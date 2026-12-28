use storage_types::WakeFamily;

/// The family and index together identify one independently watched key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WakeSlot {
    family: WakeFamily,
    index: u16,
}

impl WakeSlot {
    pub fn queue(hash: u64) -> Self {
        let family = WakeFamily::Queue;
        Self {
            family,
            index: (hash % u64::from(family.slots())) as u16,
        }
    }

    pub fn execution_shard(shard: u8) -> Self {
        Self {
            family: WakeFamily::Execution,
            index: u16::from(shard),
        }
    }

    // A completion must not fire any inbox watch, even for an unrelated
    // execution. Split the non-shard slots evenly between the two audiences.
    const FIRST_OWNER: u16 = 256;
    const OWNER_SLOTS: u16 = (WakeFamily::Execution.slots() - Self::FIRST_OWNER) / 2;

    pub fn execution_owner(hash: u64) -> Self {
        Self {
            family: WakeFamily::Execution,
            index: Self::FIRST_OWNER + (hash % u64::from(Self::OWNER_SLOTS)) as u16,
        }
    }

    pub fn execution_output(hash: u64) -> Self {
        let mut slot = Self::execution_owner(hash);
        slot.index += Self::OWNER_SLOTS;
        slot
    }

    #[must_use]
    pub fn from_index(family: WakeFamily, index: u16) -> Option<Self> {
        (index < family.slots()).then_some(Self { family, index })
    }

    #[must_use]
    pub const fn family(self) -> WakeFamily {
        self.family
    }

    #[must_use]
    pub const fn index(self) -> u16 {
        self.index
    }

    pub fn all(family: WakeFamily) -> impl Iterator<Item = Self> {
        (0..family.slots()).map(move |index| Self { family, index })
    }
}
