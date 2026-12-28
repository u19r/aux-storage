//! Fixed-width numbers are big-endian. Variable fields start with a u64
//! length. Each entity owns its field order and version.
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::errors::CodecError;

pub(crate) trait Record: Sized {
    const VERSION: u8 = 1;
    fn encode_fields(&self, out: &mut BytesMut);
    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError>;

    fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        out.put_u8(Self::VERSION);
        self.encode_fields(&mut out);
        out.freeze()
    }

    fn decode(mut input: &[u8]) -> Result<Self, CodecError> {
        let version = byte(&mut input)?;
        if version != Self::VERSION {
            return Err(CodecError::UnknownVersion(version));
        }
        let value = Self::decode_fields(&mut input)?;
        if !input.is_empty() {
            return Err(CodecError::TrailingBytes);
        }
        Ok(value)
    }
}

pub(crate) fn fixed<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], CodecError> {
    let (head, rest) = input.split_first_chunk::<N>().ok_or(CodecError::Invalid)?;
    *input = rest;
    Ok(*head)
}

pub(crate) fn byte(input: &mut &[u8]) -> Result<u8, CodecError> {
    input.try_get_u8().map_err(|_| CodecError::Invalid)
}

pub(crate) fn number(input: &mut &[u8]) -> Result<u32, CodecError> {
    Ok(u32::from_be_bytes(fixed(input)?))
}

pub(crate) fn flag(input: &mut &[u8]) -> Result<bool, CodecError> {
    match byte(input)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::Invalid),
    }
}

fn length(input: &mut &[u8]) -> Result<usize, CodecError> {
    let length = u64::from_be_bytes(fixed(input)?);
    usize::try_from(length).map_err(|_| CodecError::Invalid)
}

pub(crate) fn put_bytes(out: &mut BytesMut, value: &[u8]) {
    out.put_u64(value.len() as u64);
    out.put_slice(value);
}

pub(crate) fn bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], CodecError> {
    let len = length(input)?;
    let (head, rest) = input.split_at_checked(len).ok_or(CodecError::Invalid)?;
    *input = rest;
    Ok(head)
}

pub(crate) fn text(input: &mut &[u8]) -> Result<String, CodecError> {
    str::from_utf8(bytes(input)?)
        .map(str::to_owned)
        .map_err(|_| CodecError::Invalid)
}

pub(crate) fn put_optional<T>(
    out: &mut BytesMut,
    value: Option<T>,
    write: impl FnOnce(&mut BytesMut, T),
) {
    out.put_u8(u8::from(value.is_some()));
    if let Some(value) = value {
        write(out, value);
    }
}

pub(crate) fn optional<T>(
    input: &mut &[u8],
    read: impl FnOnce(&mut &[u8]) -> Result<T, CodecError>,
) -> Result<Option<T>, CodecError> {
    flag(input)?.then(|| read(input)).transpose()
}

pub(crate) fn put_list<T>(out: &mut BytesMut, values: &[T], write: impl Fn(&mut BytesMut, &T)) {
    out.put_u64(values.len() as u64);
    for item in values {
        write(out, item);
    }
}

pub(crate) fn list<T>(
    input: &mut &[u8],
    read: impl Fn(&mut &[u8]) -> Result<T, CodecError>,
) -> Result<Vec<T>, CodecError> {
    let count = length(input)?;
    if count > input.len() {
        return Err(CodecError::Invalid);
    }
    (0..count).map(|_| read(input)).collect()
}
