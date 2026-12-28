use std::{fmt, str::FromStr};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

use super::ProtocolFault;
use crate::execution_id::{CallbackId, EndpointId, ExecutionId, RoutingKey, SignalIndex};
const ALPHABET: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
fn encode(mut number: u128, digits: &mut [u8]) {
    for byte in digits.iter_mut().rev() {
        *byte = ALPHABET[(number % 62) as usize];
        number /= 62;
    }
}
fn decode(text: &str, width: usize) -> Result<u128, ProtocolFault> {
    if text.len() != width {
        return Err(ProtocolFault::InvalidId);
    }
    text.bytes().try_fold(0u128, |value, byte| {
        let digit = ALPHABET
            .iter()
            .position(|candidate| *candidate == byte)
            .ok_or(ProtocolFault::InvalidId)?;
        value
            .checked_mul(62)
            .and_then(|value| value.checked_add(digit as u128))
            .ok_or(ProtocolFault::InvalidId)
    })
}
impl fmt::Display for ExecutionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.write_text(&mut [0; 38]).map_err(|_| fmt::Error)?)
    }
}
impl ExecutionId {
    pub(crate) fn write_text(self, bytes: &mut [u8; 38]) -> Result<&str, ProtocolFault> {
        bytes[..5].copy_from_slice(b"inv_1");
        encode(self.routing.0.swap_bytes().into(), &mut bytes[5..16]);
        encode(u128::from_le_bytes(self.uuid), &mut bytes[16..]);
        str::from_utf8(bytes).map_err(|_| ProtocolFault::InvalidId)
    }
    pub fn to_text(self) -> String {
        self.to_string()
    }
    pub fn parse_text(text: &str) -> Result<Self, ProtocolFault> {
        let suffix = text
            .strip_prefix("inv_1")
            .filter(|s| s.len() == 33 && s.is_ascii())
            .ok_or(ProtocolFault::InvalidId)?;
        let (routing_text, uuid_text) = suffix
            .split_at_checked(11)
            .ok_or(ProtocolFault::InvalidId)?;
        let routing = u64::try_from(decode(routing_text, 11)?)
            .map_err(|_| ProtocolFault::InvalidId)?
            .swap_bytes();
        Ok(Self {
            routing: RoutingKey(routing),
            uuid: decode(uuid_text, 22)?.to_le_bytes(),
        })
    }
}
impl fmt::Display for EndpointId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut bytes = [0; 26];
        bytes[..4].copy_from_slice(b"dp_1");
        encode(u128::from_le_bytes(self.0), &mut bytes[4..]);
        f.write_str(str::from_utf8(&bytes).map_err(|_| fmt::Error)?)
    }
}
impl EndpointId {
    pub fn to_text(self) -> String {
        self.to_string()
    }
    pub fn parse_text(text: &str) -> Result<Self, ProtocolFault> {
        Ok(Self(
            decode(
                text.strip_prefix("dp_1").ok_or(ProtocolFault::InvalidId)?,
                22,
            )?
            .to_le_bytes(),
        ))
    }
}
impl fmt::Display for CallbackId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut bytes = [0; 28];
        bytes[..24].copy_from_slice(&self.execution.to_bytes());
        bytes[24..].copy_from_slice(&self.signal.0.to_be_bytes());
        write!(f, "sign_1{}", URL_SAFE_NO_PAD.encode(bytes))
    }
}
impl CallbackId {
    pub fn to_text(self) -> String {
        self.to_string()
    }
    pub fn parse_text(text: &str) -> Result<Self, ProtocolFault> {
        let suffix = text
            .strip_prefix("sign_1")
            .filter(|s| s.len() == 38)
            .ok_or(ProtocolFault::InvalidId)?;
        let bytes = URL_SAFE_NO_PAD
            .decode(suffix)
            .map_err(|_| ProtocolFault::InvalidId)?;
        let raw: [u8; 28] = bytes.try_into().map_err(|_| ProtocolFault::InvalidId)?;
        let mut execution = [0; 24];
        execution.copy_from_slice(&raw[..24]);
        let mut signal = [0; 4];
        signal.copy_from_slice(&raw[24..]);
        let signal = u32::from_be_bytes(signal);
        Self::try_new(
            ExecutionId::from_bytes(execution),
            SignalIndex::try_new(signal)?,
        )
    }
}

impl FromStr for ExecutionId {
    type Err = ProtocolFault;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse_text(text)
    }
}

impl FromStr for EndpointId {
    type Err = ProtocolFault;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse_text(text)
    }
}

impl FromStr for CallbackId {
    type Err = ProtocolFault;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse_text(text)
    }
}
