use std::sync::Arc;

pub type LocalWake = Arc<
    dyn Fn(crate::execution_address::ExecutionAddress, Option<storage_types::ReadVersion>)
        + Send
        + Sync,
>;

pub struct ExecutionStore<P> {
    pub(super) local_wake: Option<LocalWake>,
    pub(super) port: Arc<P>,
}

impl<P> ExecutionStore<P> {
    pub fn new(port: Arc<P>) -> Self {
        Self {
            port,
            local_wake: None,
        }
    }
}

use crate::{execution_id::EndpointId, service_definition::ServiceRecord};

#[derive(Clone, Copy, Default)]
pub struct RegisterFlags {
    pub force: bool,
    pub breaking: bool,
    pub dry_run: bool,
}

pub struct Registered {
    pub min_protocol_version: u32,
    pub max_protocol_version: u32,
    pub sdk_version: Option<String>,
    pub id: EndpointId,
    pub services: Vec<ServiceRecord>,
    pub created: bool,
}
