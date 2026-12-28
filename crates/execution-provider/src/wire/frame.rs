use bytes::{Bytes, BytesMut};

use super::{MessageKind, ProtocolFault, ProtocolVersion, WireMessage};
use crate::constants::MAX_ENTRY_BYTES;

pub(super) const HEADER_BYTES: usize = 8;
const REQUEST_ACK: u16 = 0x8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    kind: MessageKind,
    flags: u16,
    length: u32,
}

impl FrameHeader {
    pub fn decode(header: &[u8]) -> Result<Self, ProtocolFault> {
        let &[a, b, c, d, e, f, g, h] = header else {
            return Err(ProtocolFault::TruncatedFrame);
        };
        let kind = MessageKind::try_from(u16::from_be_bytes([a, b]))?;
        let flags = u16::from_be_bytes([c, d]);
        let length = u32::from_be_bytes([e, f, g, h]);
        if flags != 0 && !(flags == REQUEST_ACK && kind.allows_ack()) {
            return Err(ProtocolFault::InvalidFlags);
        }
        if length as usize > MAX_ENTRY_BYTES {
            return Err(ProtocolFault::OversizedFrame);
        }
        Ok(Self {
            kind,
            flags,
            length,
        })
    }

    #[must_use]
    pub fn encode(self) -> [u8; HEADER_BYTES] {
        let [a, b] = (self.kind as u16).to_be_bytes();
        let [c, d] = self.flags.to_be_bytes();
        let [e, f, g, h] = self.length.to_be_bytes();
        [a, b, c, d, e, f, g, h]
    }

    #[must_use]
    pub fn kind(self) -> MessageKind {
        self.kind
    }

    fn frame_bytes(self) -> usize {
        HEADER_BYTES + self.length as usize
    }
}

/// The exact original bytes are also the journal representation.
#[derive(Clone)]
pub struct Frame {
    header: FrameHeader,
    bytes: Bytes,
}

impl Frame {
    #[must_use]
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub fn from_bytes(bytes: Bytes) -> Result<Self, ProtocolFault> {
        let header = FrameHeader::decode(
            bytes
                .get(..HEADER_BYTES)
                .ok_or(ProtocolFault::TruncatedFrame)?,
        )?;
        if bytes.len() != header.frame_bytes() {
            return Err(ProtocolFault::TruncatedFrame);
        }
        Ok(Self { header, bytes })
    }

    pub(super) fn encode_message(
        kind: MessageKind,
        message: &impl prost::Message,
    ) -> Result<Self, ProtocolFault> {
        let length = message.encoded_len();
        if length > MAX_ENTRY_BYTES {
            return Err(ProtocolFault::OversizedFrame);
        }
        let header = FrameHeader {
            kind,
            flags: 0,
            length: length as u32,
        };
        let mut bytes = BytesMut::with_capacity(HEADER_BYTES + length);
        bytes.extend_from_slice(&header.encode());
        message
            .encode(&mut bytes)
            .map_err(|_| ProtocolFault::InvalidMessage)?;
        Ok(Self {
            header,
            bytes: bytes.freeze(),
        })
    }

    #[must_use]
    pub fn header(&self) -> FrameHeader {
        self.header
    }

    #[must_use]
    pub fn requests_ack(&self) -> bool {
        self.header.flags == REQUEST_ACK
    }

    /// The engine replies with a short acknowledgement instead of the value.
    pub fn with_ack_request(self) -> Result<Self, ProtocolFault> {
        if !self.header.kind.allows_ack() {
            return Err(ProtocolFault::InvalidFlags);
        }
        let header = FrameHeader {
            flags: REQUEST_ACK,
            ..self.header
        };
        let mut bytes = BytesMut::from(self.bytes);
        bytes[..HEADER_BYTES].copy_from_slice(&header.encode());
        Ok(Self {
            header,
            bytes: bytes.freeze(),
        })
    }

    #[must_use]
    pub fn payload(&self) -> Bytes {
        self.bytes.slice(HEADER_BYTES..)
    }

    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }

    pub fn decode(&self, version: ProtocolVersion) -> Result<WireMessage, ProtocolFault> {
        let kind = self.header.kind;
        if version < kind.minimum_version() {
            return Err(ProtocolFault::UnsupportedVersion);
        }
        let message = WireMessage::decode(kind, self.payload())?;
        message.check_version(version)?;
        Ok(message)
    }
}

/// Keep the current network chunk and at most one split frame. Whole frames
/// borrow the original chunk. Only frames spanning chunks need assembly.
#[derive(Default)]
pub struct FrameReader {
    chunk: Bytes,
    partial: BytesMut,
    header: Option<FrameHeader>,
}

impl FrameReader {
    /// Supply the next network chunk after take_frame returns None.
    pub fn push(&mut self, chunk: Bytes) {
        assert!(
            self.chunk.is_empty(),
            "drain available frames before reading another chunk"
        );
        self.chunk = chunk;
    }

    pub fn take_frame(&mut self) -> Result<Option<Frame>, ProtocolFault> {
        if self.header.is_none() {
            if self.partial.is_empty() && self.chunk.len() >= HEADER_BYTES {
                let header = FrameHeader::decode(&self.chunk[..HEADER_BYTES])?;
                if self.chunk.len() >= header.frame_bytes() {
                    return Ok(Some(Frame {
                        header,
                        bytes: self.chunk.split_to(header.frame_bytes()),
                    }));
                }
                self.header = Some(header);
            } else {
                self.fill(HEADER_BYTES);
                if self.partial.len() < HEADER_BYTES {
                    return Ok(None);
                }
                self.header = Some(FrameHeader::decode(&self.partial)?);
            }
        }
        let header = self.header.ok_or(ProtocolFault::TruncatedFrame)?;
        self.fill(header.frame_bytes());
        if self.partial.len() < header.frame_bytes() {
            return Ok(None);
        }
        self.header = None;
        Ok(Some(Frame {
            header,
            bytes: self.partial.split().freeze(),
        }))
    }

    fn fill(&mut self, length: usize) {
        let count = self.chunk.len().min(length - self.partial.len());
        self.partial.extend_from_slice(&self.chunk.split_to(count));
    }

    pub fn finish(&self) -> Result<Option<Frame>, ProtocolFault> {
        if self.partial.is_empty() && self.chunk.is_empty() {
            Ok(None)
        } else {
            Err(ProtocolFault::TruncatedFrame)
        }
    }
}
