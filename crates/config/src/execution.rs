use std::{net::SocketAddr, num::NonZeroU32};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::ConfigError;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutionConfig {
    pub enabled: bool,
    pub disable_eager_state: bool,
    pub ingress: RouteMount,
    pub admin: RouteMount,
    pub default_namespace: Option<String>,
    pub default_retry_initial_interval_ms: Option<u64>,
    pub default_retry_max_interval_ms: Option<u64>,
    pub default_retry_factor: Option<f64>,
    pub default_retry_max_attempts: Option<NonZeroU32>,
    pub default_retry_on_max_attempts: Option<RetryLimitAction>,
    pub default_inactivity_timeout_ms: Option<u64>,
    pub invoker_permits: NonZeroU32,
    pub endpoint_in_flight: NonZeroU32,
    /// Independent HTTP/2 connections per endpoint for servers that distribute
    /// connections across workers. All connections share endpoint_in_flight.
    pub endpoint_http2_connections: std::num::NonZeroU8,
    pub request_identity_key_file: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RetryLimitAction {
    Pause,
    Kill,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            disable_eager_state: false,
            ingress: RouteMount::Path {
                path: "/execution".into(),
            },
            admin: RouteMount::Path {
                path: "/execution-admin".into(),
            },
            default_namespace: None,
            default_retry_initial_interval_ms: None,
            default_retry_max_interval_ms: None,
            default_retry_factor: None,
            default_retry_max_attempts: None,
            default_retry_on_max_attempts: None,
            default_inactivity_timeout_ms: None,
            invoker_permits: NonZeroU32::new(10_000).unwrap_or(NonZeroU32::MIN),
            endpoint_in_flight: NonZeroU32::new(1_000).unwrap_or(NonZeroU32::MIN),
            endpoint_http2_connections: std::num::NonZeroU8::MIN,
            request_identity_key_file: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteMount {
    Path {
        path: String,
    },
    Listener {
        bind_addr: String,
        transport: ListenerTransport,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ListenerTransport {
    Tcp,
    Quic {
        certificate_file: String,
        private_key_file: String,
    },
}

impl ExecutionConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self
            .default_retry_factor
            .is_some_and(|factor| !factor.is_finite() || factor < 1.0)
        {
            return Err(ConfigError::validation(
                "execution retry factor must be finite and at least one",
            ));
        }
        self.ingress.validate()?;
        self.admin.validate()?;
        match (&self.ingress, &self.admin) {
            (RouteMount::Path { path: left }, RouteMount::Path { path: right })
                if left == right =>
            {
                return Err(ConfigError::validation("execution mounts must be distinct"));
            }
            (
                RouteMount::Listener {
                    bind_addr: left,
                    transport: left_transport,
                },
                RouteMount::Listener {
                    bind_addr: right,
                    transport: right_transport,
                },
            ) if left.parse::<SocketAddr>().ok() == right.parse::<SocketAddr>().ok()
                && matches!(
                    (left_transport, right_transport),
                    (ListenerTransport::Tcp, ListenerTransport::Tcp)
                        | (
                            ListenerTransport::Quic { .. },
                            ListenerTransport::Quic { .. }
                        )
                ) =>
            {
                return Err(ConfigError::validation(
                    "execution listeners must be distinct",
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

impl RouteMount {
    fn validate(&self) -> Result<(), ConfigError> {
        match self {
            Self::Path { path } => {
                if !path.starts_with('/')
                    || path == "/"
                    || path.ends_with('/')
                    || path.contains(['?', '#', '{', '}'])
                {
                    return Err(ConfigError::validation(
                        "execution mount path must be an absolute non-root path without a \
                         trailing slash, query, fragment, or parameters",
                    ));
                }
            }
            Self::Listener {
                bind_addr,
                transport,
            } => {
                bind_addr.parse::<SocketAddr>().map_err(|_| {
                    ConfigError::validation("execution listener bind_addr must be a socket address")
                })?;
                if let ListenerTransport::Quic {
                    certificate_file,
                    private_key_file,
                } = transport
                    && (certificate_file.is_empty() || private_key_file.is_empty())
                {
                    return Err(ConfigError::validation(
                        "execution QUIC listener requires certificate_file and private_key_file",
                    ));
                }
            }
        }
        Ok(())
    }
}
