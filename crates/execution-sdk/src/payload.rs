use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};

#[derive(Debug, thiserror::Error)]
#[error("invalid payload: {0}")]
pub struct InvalidPayload(pub String);

/// A value that crosses a journal or a call.
///
/// Implement it for host types to use the host's own codec. The host keeps the
/// typed value. The engine only stores the bytes.
pub trait Payload: Sized + Send + 'static {
    /// The content type that HTTP callers see. None leaves it unset.
    const CONTENT_TYPE: Option<&'static str>;

    fn encode(&self) -> Result<Bytes, InvalidPayload>;
    fn decode(bytes: Bytes) -> Result<Self, InvalidPayload>;
}

impl Payload for Bytes {
    const CONTENT_TYPE: Option<&'static str> = None;

    fn encode(&self) -> Result<Bytes, InvalidPayload> {
        Ok(self.clone())
    }

    fn decode(bytes: Bytes) -> Result<Self, InvalidPayload> {
        Ok(bytes)
    }
}

impl Payload for () {
    const CONTENT_TYPE: Option<&'static str> = None;

    fn encode(&self) -> Result<Bytes, InvalidPayload> {
        Ok(Bytes::new())
    }

    fn decode(_: Bytes) -> Result<Self, InvalidPayload> {
        Ok(())
    }
}

/// A JSON value, for services that other SDKs also call.
#[derive(Clone, PartialEq, Eq)]
pub struct Json<T>(pub T);

impl<T: Serialize + DeserializeOwned + Send + 'static> Payload for Json<T> {
    const CONTENT_TYPE: Option<&'static str> = Some("application/json");

    fn encode(&self) -> Result<Bytes, InvalidPayload> {
        serde_json::to_vec(&self.0)
            .map(Bytes::from)
            .map_err(|error| InvalidPayload(error.to_string()))
    }

    fn decode(bytes: Bytes) -> Result<Self, InvalidPayload> {
        serde_json::from_slice(&bytes)
            .map(Self)
            .map_err(|error| InvalidPayload(error.to_string()))
    }
}
