use bytes::{BufMut, BytesMut};
use http::{HeaderName, HeaderValue};
use storage_types::TimestampMillis;

use crate::{
    codec::{self, Record},
    constants::MAX_WAVE_REQUESTS,
    errors::{CodecError, ExecutionError, InvalidName, InvalidRequest},
    execution_id::EndpointId,
    service_definition::{ServiceDefinition, ServiceRecord, check_name},
    wire::{EndpointManifest, ProtocolMode, ProtocolVersion},
};

#[derive(Clone, PartialEq, Eq)]
pub struct EndpointAddress(String);

impl EndpointAddress {
    pub fn parse(value: &str) -> Result<Self, InvalidRequest> {
        let url = url::Url::parse(value).map_err(|_| InvalidRequest::Address)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.as_str().len() > 8192
        {
            return Err(InvalidRequest::Address);
        }
        Ok(Self(url.as_str().trim_end_matches('/').to_owned()))
    }

    /// The address of handlers that run inside an engine process. The hash
    /// gives each set of definitions its own endpoint. Any process that hosts
    /// the name can run it.
    fn hosted(name: &EndpointName, services: &[ServiceDefinition]) -> Self {
        let mut definitions = BytesMut::new();
        codec::put_list(&mut definitions, services, |out, service| {
            service.encode_fields(out)
        });
        let hash = xxhash_rust::xxh3::xxh3_128(&definitions);
        Self(format!("{HOSTED_SCHEME}{}/{hash:032x}", name.as_str()))
    }

    /// An address from a catalog listing. It can also be a hosted one.
    pub fn parse_listed(value: &str) -> Result<Self, InvalidRequest> {
        if value.starts_with(HOSTED_SCHEME) {
            return Ok(Self(value.to_owned()));
        }
        Self::parse(value)
    }

    /// The endpoint name of a hosted address.
    pub fn hosted_name(&self) -> Option<&str> {
        Some(self.hosted_path()?.split_once('/')?.0)
    }

    /// The name and hash of a hosted address, as a path below a base URL.
    pub fn hosted_path(&self) -> Option<&str> {
        self.0.strip_prefix(HOSTED_SCHEME)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

const HOSTED_SCHEME: &str = "local://";

/// Names a set of handlers across builds of the process that hosts them.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct EndpointName(String);

impl EndpointName {
    pub fn parse(value: String) -> Result<Self, InvalidName> {
        check_name(&value)?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Http1,
    Http2,
    Http3,
    /// The engine process calls the handlers directly.
    Local,
}

#[derive(Clone, PartialEq)]
pub struct EndpointConnection {
    pub address: EndpointAddress,
    pub transport: TransportKind,
    pub headers: Vec<(HeaderName, HeaderValue)>,
}

pub struct EndpointDefinition {
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    pub sdk_version: Option<String>,
    pub connection: EndpointConnection,
    pub version: ProtocolVersion,
    pub mode: ProtocolMode,
    pub services: Vec<ServiceDefinition>,
}

impl EndpointDefinition {
    pub fn try_from_manifest(
        manifest: EndpointManifest,
        connection: EndpointConnection,
    ) -> Result<Self, ExecutionError> {
        check_service_count(manifest.services.len())?;
        let mode = manifest
            .protocol_mode
            .unwrap_or(ProtocolMode::RequestResponse);
        let (min_protocol_version, max_protocol_version) =
            (manifest.min_protocol_version, manifest.max_protocol_version);
        let sdk_version = manifest.sdk_version.clone();
        let (version, services) = manifest.into_catalog()?;
        Ok(Self {
            connection,
            version,
            mode,
            services,
            min_protocol_version,
            max_protocol_version,
            sdk_version,
        })
    }

    pub fn hosted(
        name: &EndpointName,
        services: Vec<ServiceDefinition>,
    ) -> Result<Self, ExecutionError> {
        check_service_count(services.len())?;
        Ok(Self {
            connection: EndpointConnection {
                address: EndpointAddress::hosted(name, &services),
                transport: TransportKind::Local,
                headers: Vec::new(),
            },
            version: ProtocolVersion::V9,
            mode: ProtocolMode::BidiStream,
            min_protocol_version: ProtocolVersion::V7 as u32,
            max_protocol_version: ProtocolVersion::V9 as u32,
            sdk_version: None,
            services,
        })
    }
}

fn check_service_count(count: usize) -> Result<(), ExecutionError> {
    // Two other reads protect the namespace and the address binding.
    if count > MAX_WAVE_REQUESTS - 2 {
        return Err(InvalidRequest::CatalogLimit.into());
    }
    Ok(())
}

#[derive(Clone, PartialEq)]
pub struct EndpointRecord {
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    pub sdk_version: Option<String>,
    pub id: EndpointId,
    pub connection: EndpointConnection,
    pub version: ProtocolVersion,
    pub mode: ProtocolMode,
    pub services: Vec<ServiceRecord>,
    pub retired: bool,
    pub created_at: TimestampMillis,
}

impl Record for EndpointRecord {
    fn encode_fields(&self, out: &mut BytesMut) {
        out.put_slice(&self.id.0);
        out.put_u32(self.min_protocol_version);
        out.put_u32(self.max_protocol_version);
        codec::put_optional(out, self.sdk_version.as_deref(), |out, sdk| {
            codec::put_bytes(out, sdk.as_bytes())
        });
        codec::put_bytes(out, self.connection.address.as_str().as_bytes());
        out.put_u8(match self.connection.transport {
            TransportKind::Http1 => 1,
            TransportKind::Http2 => 2,
            TransportKind::Http3 => 3,
            TransportKind::Local => 4,
        });
        codec::put_list(out, &self.connection.headers, |out, (name, value)| {
            codec::put_bytes(out, name.as_str().as_bytes());
            codec::put_bytes(out, value.as_bytes());
        });
        out.put_u8(self.version as u8);
        out.put_u8(u8::from(self.mode == ProtocolMode::BidiStream));
        codec::put_list(out, &self.services, |out, service| {
            service.encode_fields(out)
        });
        out.put_u8(u8::from(self.retired));
        out.put_i64(self.created_at.timestamp_millis());
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        let id = EndpointId(codec::fixed(input)?);
        let min_protocol_version = codec::number(input)?;
        let max_protocol_version = codec::number(input)?;
        let sdk_version = codec::optional(input, codec::text)?;
        let address = EndpointAddress(codec::text(input)?);
        let transport = match codec::byte(input)? {
            1 => TransportKind::Http1,
            2 => TransportKind::Http2,
            3 => TransportKind::Http3,
            4 => TransportKind::Local,
            _ => return Err(CodecError::Invalid),
        };
        let headers = codec::list(input, |input| {
            Ok((
                HeaderName::from_bytes(codec::bytes(input)?).map_err(|_| CodecError::Invalid)?,
                HeaderValue::from_bytes(codec::bytes(input)?).map_err(|_| CodecError::Invalid)?,
            ))
        })?;
        let version = u32::from(codec::byte(input)?);
        Ok(Self {
            id,
            min_protocol_version,
            max_protocol_version,
            sdk_version,
            connection: EndpointConnection {
                address,
                transport,
                headers,
            },
            version: ProtocolVersion::negotiate(version, version)
                .map_err(|_| CodecError::Invalid)?,
            mode: if codec::flag(input)? {
                ProtocolMode::BidiStream
            } else {
                ProtocolMode::RequestResponse
            },
            services: codec::list(input, ServiceRecord::decode_fields)?,
            retired: codec::flag(input)?,
            created_at: TimestampMillis::from_timestamp(i64::from_be_bytes(codec::fixed(input)?)),
        })
    }
}

pub(crate) struct RegistrationReceipt {
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    pub sdk_version: Option<String>,
    pub operation: EndpointId,
    pub id: EndpointId,
    pub services: Vec<ServiceRecord>,
}

impl Record for RegistrationReceipt {
    fn encode_fields(&self, out: &mut BytesMut) {
        out.put_slice(&self.operation.0);
        out.put_slice(&self.id.0);
        out.put_u32(self.min_protocol_version);
        out.put_u32(self.max_protocol_version);
        codec::put_optional(out, self.sdk_version.as_deref(), |out, sdk| {
            codec::put_bytes(out, sdk.as_bytes())
        });
        codec::put_list(out, &self.services, |out, service| {
            service.encode_fields(out)
        });
    }

    fn decode_fields(input: &mut &[u8]) -> Result<Self, CodecError> {
        Ok(Self {
            operation: EndpointId(codec::fixed(input)?),
            id: EndpointId(codec::fixed(input)?),
            min_protocol_version: codec::number(input)?,
            max_protocol_version: codec::number(input)?,
            sdk_version: codec::optional(input, codec::text)?,
            services: codec::list(input, ServiceRecord::decode_fields)?,
        })
    }
}
