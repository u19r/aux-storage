//! Fixed canonical request fingerprints for transaction token receipts.

use std::io::{self, Write};

use sha2::{Digest, Sha256};
use storage_types::{
    ReturnConsumedCapacity, StorageError, StorageResult, TransactWriteItemsRequest,
};

const REQUEST_IDENTITY_VERSION: u8 = 1;
const PUBLIC_REQUEST_IDENTITY_BYTES: usize = 33;
pub(crate) const REQUEST_IDENTITY_BYTES: usize = 65;

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct TransactRequestIdentity {
    digest: [u8; 32],
    execution: Option<[u8; 32]>,
}

/// The token identity of a transaction as its caller sent it. A wrapper that
/// rewrites the request before the provider sees it, such as with a
/// wall-clock write time, computes this first so a retry still replays.
#[derive(Clone)]
pub struct CallerRequestIdentity(pub(crate) TransactRequestIdentity);

impl CallerRequestIdentity {
    /// `None`, without hashing anything, when the request has no token.
    pub fn try_for_token(request: &TransactWriteItemsRequest) -> StorageResult<Option<Self>> {
        request
            .client_request_token
            .is_some()
            .then(|| TransactRequestIdentity::try_from_request(request).map(Self))
            .transpose()
    }
}

pub(crate) enum StoredRequestIdentity {
    Request([u8; PUBLIC_REQUEST_IDENTITY_BYTES]),
    Job([u8; REQUEST_IDENTITY_BYTES]),
}

impl StoredRequestIdentity {
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Request(bytes) => bytes,
            Self::Job(bytes) => bytes,
        }
    }
}

#[derive(serde::Serialize)]
#[serde(rename_all = "PascalCase")]
struct IdentityRequest<'a> {
    transact_items: &'a [storage_types::TransactWriteItem],
    #[serde(skip_serializing_if = "Option::is_none")]
    return_consumed_capacity: Option<ReturnConsumedCapacity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    return_item_collection_metrics: Option<&'a str>,
}

impl TransactRequestIdentity {
    pub(crate) fn try_from_request(request: &TransactWriteItemsRequest) -> StorageResult<Self> {
        let identity = IdentityRequest {
            transact_items: &request.transact_items,
            return_consumed_capacity: request.return_consumed_capacity,
            return_item_collection_metrics: request.return_item_collection_metrics.as_deref(),
        };
        Self::from_value(serde_json::to_value(identity)?)
    }

    pub(crate) fn from_stored(bytes: &[u8]) -> StorageResult<Self> {
        match bytes.first() {
            Some(&REQUEST_IDENTITY_VERSION) if bytes.len() == PUBLIC_REQUEST_IDENTITY_BYTES => {
                Ok(Self {
                    digest: bytes[1..].try_into().map_err(|_| invalid_fingerprint())?,
                    execution: None,
                })
            }
            Some(&REQUEST_IDENTITY_VERSION) if bytes.len() == REQUEST_IDENTITY_BYTES => Ok(Self {
                digest: bytes[1..PUBLIC_REQUEST_IDENTITY_BYTES]
                    .try_into()
                    .map_err(|_| invalid_fingerprint())?,
                execution: Some(
                    bytes[PUBLIC_REQUEST_IDENTITY_BYTES..]
                        .try_into()
                        .map_err(|_| invalid_fingerprint())?,
                ),
            }),
            _ => Err(invalid_fingerprint()),
        }
    }

    pub(crate) fn stored_bytes(&self) -> StoredRequestIdentity {
        if let Some(execution) = self.execution {
            let mut bytes = [0; REQUEST_IDENTITY_BYTES];
            bytes[0] = REQUEST_IDENTITY_VERSION;
            bytes[1..PUBLIC_REQUEST_IDENTITY_BYTES].copy_from_slice(&self.digest);
            bytes[PUBLIC_REQUEST_IDENTITY_BYTES..].copy_from_slice(&execution);
            StoredRequestIdentity::Job(bytes)
        } else {
            let mut bytes = [0; PUBLIC_REQUEST_IDENTITY_BYTES];
            bytes[0] = REQUEST_IDENTITY_VERSION;
            bytes[1..].copy_from_slice(&self.digest);
            StoredRequestIdentity::Request(bytes)
        }
    }

    pub(crate) fn execution(&self) -> Option<[u8; 32]> {
        self.execution
    }

    pub(crate) fn bind_execution(&mut self, execution: [u8; 32]) {
        let mut digest = Sha256::new();
        digest.update(b"aux-storage/job-effect-request/v1");
        digest.update(execution);
        digest.update(self.digest);
        self.digest = digest.finalize().into();
        self.execution = Some(execution);
    }

    fn from_value(mut value: serde_json::Value) -> StorageResult<Self> {
        value.sort_all_objects();
        let mut writer = IdentityHasher(Sha256::new());
        serde_json::to_writer(&mut writer, &value)?;
        Ok(Self {
            digest: writer.0.finalize().into(),
            execution: None,
        })
    }
}

struct IdentityHasher(Sha256);

impl Write for IdentityHasher {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn invalid_fingerprint() -> StorageError {
    StorageError::internal("invalid transaction request fingerprint")
}
