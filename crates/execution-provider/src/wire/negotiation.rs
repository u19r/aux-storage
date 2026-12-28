use super::ProtocolFault;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum ProtocolVersion {
    V7 = 7,
    V8 = 8,
    V9 = 9,
}

impl ProtocolVersion {
    pub fn negotiate(min: u32, max: u32) -> Result<Self, ProtocolFault> {
        [Self::V9, Self::V8, Self::V7]
            .into_iter()
            .find(|version| (min..=max).contains(&(*version as u32)))
            .ok_or(ProtocolFault::UnsupportedVersion)
    }

    #[must_use]
    pub fn from_content_type(content_type: &str) -> Option<Self> {
        [Self::V9, Self::V8, Self::V7]
            .into_iter()
            .find(|version| version.content_type() == content_type)
    }

    #[must_use]
    pub const fn content_type(self) -> &'static str {
        match self {
            Self::V7 => "application/vnd.restate.invocation.v7",
            Self::V8 => "application/vnd.restate.invocation.v8",
            Self::V9 => "application/vnd.restate.invocation.v9",
        }
    }
}
